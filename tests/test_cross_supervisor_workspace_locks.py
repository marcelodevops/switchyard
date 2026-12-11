"""Real multi-process integration tests for P2.2a cross-supervisor workspace ownership."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time

from unittest.mock import patch

import pytest

from switchyard.job_store import JobStore
from switchyard.reconcile_cli import reconcile_job, recover_workspace_ownership
from switchyard.supervisor import (
    ProtocolError,
    Supervisor,
    SupervisorClient,
    SupervisorUnavailable,
    load_config,
)
from switchyard.workspace_lock import (
    WorkspaceLockError,
    WorkspaceLockStore,
    lock_domain_for,
    workspace_identity,
)


def _make_state_dir() -> Path:
    return Path(tempfile.mkdtemp(prefix="sy-ws-", dir="/tmp")).resolve()


def _make_worker_script(path: Path, body: str) -> Path:
    path.write_text(f"#!{sys.executable}\n{body}\n", encoding="utf-8")
    os.chmod(path, 0o755)
    return path


def _write_workers_toml(path: Path, worker_bin: Path) -> Path:
    path.write_text(
        "[[workers]]\n"
        'name = "fake-agy"\n'
        'kind = "agy"\n'
        'bin_path = "' + str(worker_bin).replace("\\", "\\\\") + '"\n'
        'capabilities = ["code"]\n'
        "timeout = 10\n",
        encoding="utf-8",
    )
    return path


def _write_supervisor_toml(
    state_dir: Path,
    workspaces: dict[str, Path],
    workers_cfg: Path,
) -> Path:
    cfg = state_dir / "supervisor.toml"
    ws_lines = "\n".join(
        f'{alias} = "{str(path).replace(chr(92), chr(92) * 2)}"'
        for alias, path in workspaces.items()
    )
    cfg.write_text(
        "[supervisor]\n"
        f'state_dir = "{state_dir}"\n'
        f'state_db = "{state_dir / "dispatch.sqlite3"}"\n'
        f'socket = "{state_dir / "supervisor.sock"}"\n'
        f'workers_config = "{workers_cfg}"\n'
        "heartbeat_interval = 0.05\n"
        "max_jobs = 16\n"
        "\n"
        "[workspaces]\n"
        f"{ws_lines}\n",
        encoding="utf-8",
    )
    return cfg


def _start_supervisor_proc(
    cfg_path: Path, state_dir: Path, *, env: dict[str, str] | None = None
) -> tuple[subprocess.Popen, SupervisorClient]:
    proc = subprocess.Popen(
        [sys.executable, "-m", "switchyard.supervisor.server", "run", "--config", str(cfg_path)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    cfg = load_config(cfg_path)
    client = SupervisorClient(cfg.socket_path, state_dir)
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            out, err = proc.communicate(timeout=2)
            raise RuntimeError(f"supervisor exited early ({proc.returncode}): {out}\n{err}")
        try:
            client.ping()
            return proc, client
        except SupervisorUnavailable:
            time.sleep(0.02)
    proc.kill()
    proc.wait(timeout=5)
    raise RuntimeError("supervisor did not become ready")


def _stop_proc(proc: subprocess.Popen, client: SupervisorClient) -> None:
    if proc.poll() is None:
        try:
            client.stop()
        except (SupervisorUnavailable, ProtocolError):
            pass
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def test_two_supervisors_exclude_same_worktree_and_release_after_completion(
    tmp_path: Path,
) -> None:
    """Two supervisors with different state dirs and envs cannot overlap on one worktree."""
    state_a = _make_state_dir()
    state_b = _make_state_dir()
    worktree = tmp_path / "wt1"
    worktree.mkdir()
    (worktree / ".git").mkdir()

    env_a = {
        **os.environ,
        "HOME": str(tmp_path / "home_a"),
        "XDG_STATE_HOME": str(tmp_path / "xdg_a"),
        "SWITCHYARD_WORKSPACE_LOCK_DIR": str(tmp_path / "env_locks_a"),
    }
    env_b = {
        **os.environ,
        "HOME": str(tmp_path / "home_b"),
        "XDG_STATE_HOME": str(tmp_path / "xdg_b"),
        "SWITCHYARD_WORKSPACE_LOCK_DIR": str(tmp_path / "env_locks_b"),
    }

    gate = tmp_path / "release.gate"
    worker_bin = _make_worker_script(
        tmp_path / "worker.py",
        "import pathlib, sys, time\n"
        "sys.stdout.write('started\\n')\n"
        "sys.stdout.flush()\n"
        f"while not pathlib.Path({str(gate)!r}).exists():\n"
        "    time.sleep(0.02)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_a = _write_supervisor_toml(state_a, {"w1": worktree}, workers_cfg)
    cfg_b = _write_supervisor_toml(state_b, {"w1": worktree}, workers_cfg)

    try:
        proc_a, client_a = _start_supervisor_proc(cfg_a, state_a, env=env_a)
        proc_b, client_b = _start_supervisor_proc(cfg_b, state_b, env=env_b)
        try:
            sub_a = client_a.submit("fake-agy", "w1", "job-a")
            with pytest.raises(ProtocolError) as exc_b:
                client_b.submit("fake-agy", "w1", "job-b")
            assert exc_b.value.code == "workspace_busy"

            gate.write_text("go")
            res_a = client_a.wait(sub_a["job_id"], timeout_seconds=5.0)
            assert res_a["state"] == "succeeded"

            sub_b = client_b.submit("fake-agy", "w1", "job-b-after")
            res_b = client_b.wait(sub_b["job_id"], timeout_seconds=5.0)
            assert res_b["state"] == "succeeded"
        finally:
            _stop_proc(proc_b, client_b)
            _stop_proc(proc_a, client_a)
    finally:
        shutil.rmtree(state_a, ignore_errors=True)
        shutil.rmtree(state_b, ignore_errors=True)


def test_concurrent_cross_supervisor_submissions_allow_only_one(
    tmp_path: Path,
) -> None:
    """Concurrent submissions from two supervisors allow at most one owner."""
    state_a = _make_state_dir()
    state_b = _make_state_dir()
    worktree = tmp_path / "wt_race"
    worktree.mkdir()
    (worktree / ".git").mkdir()

    run_count = tmp_path / "runs.txt"
    worker_bin = _make_worker_script(
        tmp_path / "worker_race.py",
        "import pathlib, time\n"
        f"with open({str(run_count)!r}, 'a') as f:\n"
        "    f.write('1\\n')\n"
        "time.sleep(0.25)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_a = _write_supervisor_toml(state_a, {"w1": worktree}, workers_cfg)
    cfg_b = _write_supervisor_toml(state_b, {"w1": worktree}, workers_cfg)

    try:
        proc_a, client_a = _start_supervisor_proc(cfg_a, state_a)
        proc_b, client_b = _start_supervisor_proc(cfg_b, state_b)
        try:
            barrier = threading.Barrier(2)

            def _submit(client: SupervisorClient, prompt: str):
                barrier.wait(timeout=5.0)
                return client.submit("fake-agy", "w1", prompt)

            with ThreadPoolExecutor(max_workers=2) as pool:
                fut_a = pool.submit(_submit, client_a, "race-a")
                fut_b = pool.submit(_submit, client_b, "race-b")
                outcomes = []
                for client, fut in ((client_a, fut_a), (client_b, fut_b)):
                    try:
                        outcomes.append(("ok", client, fut.result()))
                    except ProtocolError as exc:
                        outcomes.append(("err", client, exc.code))

            ok_items = [o for o in outcomes if o[0] == "ok"]
            err_items = [o for o in outcomes if o[0] == "err"]
            assert len(ok_items) == 1
            assert len(err_items) == 1
            assert err_items[0][2] == "workspace_busy"

            _, winner_client, winner_sub = ok_items[0]
            res = winner_client.wait(winner_sub["job_id"], timeout_seconds=5.0)
            assert res["state"] == "succeeded"
            assert run_count.read_text(encoding="utf-8").splitlines() == ["1"]
        finally:
            _stop_proc(proc_b, client_b)
            _stop_proc(proc_a, client_a)
    finally:
        shutil.rmtree(state_a, ignore_errors=True)
        shutil.rmtree(state_b, ignore_errors=True)


def test_aliases_and_symlinks_cannot_bypass_workspace_lock(
    tmp_path: Path,
) -> None:
    """Different workspace aliases and symlinks pointing to the same worktree share one lock."""
    state_a = _make_state_dir()
    state_b = _make_state_dir()
    real_wt = tmp_path / "real_wt"
    real_wt.mkdir()
    (real_wt / ".git").mkdir()
    symlink_wt = tmp_path / "alias_symlink_wt"
    symlink_wt.symlink_to(real_wt)

    gate = tmp_path / "sym.gate"
    worker_bin = _make_worker_script(
        tmp_path / "worker_sym.py",
        "import pathlib, time\n"
        f"while not pathlib.Path({str(gate)!r}).exists():\n"
        "    time.sleep(0.02)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_a = _write_supervisor_toml(state_a, {"alpha": real_wt}, workers_cfg)
    cfg_b = _write_supervisor_toml(state_b, {"beta": symlink_wt}, workers_cfg)

    try:
        proc_a, client_a = _start_supervisor_proc(cfg_a, state_a)
        proc_b, client_b = _start_supervisor_proc(cfg_b, state_b)
        try:
            sub_a = client_a.submit("fake-agy", "alpha", "via real")
            with pytest.raises(ProtocolError) as exc_b:
                client_b.submit("fake-agy", "beta", "via symlink")
            assert exc_b.value.code == "workspace_busy"
            gate.write_text("done")
            assert client_a.wait(sub_a["job_id"], timeout_seconds=5.0)["state"] == "succeeded"
        finally:
            _stop_proc(proc_b, client_b)
            _stop_proc(proc_a, client_a)
    finally:
        shutil.rmtree(state_a, ignore_errors=True)
        shutil.rmtree(state_b, ignore_errors=True)


def test_independent_git_worktrees_execute_concurrently(
    tmp_path: Path,
) -> None:
    """Two supervisors targeting distinct Git worktrees execute concurrently without blocking."""
    state_a = _make_state_dir()
    state_b = _make_state_dir()
    wt1 = tmp_path / "wt1"
    wt2 = tmp_path / "wt2"
    wt1.mkdir()
    wt2.mkdir()
    (wt1 / ".git" / "worktrees" / "wt2").mkdir(parents=True)
    # Simulate git worktree where .git is a file pointing to gitdir.
    (wt2 / ".git").write_text("gitdir: ../wt1/.git/worktrees/wt2\n", encoding="utf-8")

    started_1 = tmp_path / "s1"
    started_2 = tmp_path / "s2"
    worker_bin = _make_worker_script(
        tmp_path / "worker_parallel.py",
        "import os, pathlib, sys, time\n"
        "cwd = pathlib.Path.cwd().name\n"
        f"base = pathlib.Path({str(tmp_path)!r})\n"
        "if cwd == 'wt1':\n"
        f"    pathlib.Path({str(started_1)!r}).write_text('1')\n"
        f"    deadline = time.monotonic() + 3.0\n"
        f"    while not pathlib.Path({str(started_2)!r}).exists() and time.monotonic() < deadline:\n"
        "        time.sleep(0.01)\n"
        f"    assert pathlib.Path({str(started_2)!r}).exists()\n"
        "else:\n"
        f"    pathlib.Path({str(started_2)!r}).write_text('1')\n"
        f"    deadline = time.monotonic() + 3.0\n"
        f"    while not pathlib.Path({str(started_1)!r}).exists() and time.monotonic() < deadline:\n"
        "        time.sleep(0.01)\n"
        f"    assert pathlib.Path({str(started_1)!r}).exists()\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_a = _write_supervisor_toml(state_a, {"w1": wt1}, workers_cfg)
    cfg_b = _write_supervisor_toml(state_b, {"w2": wt2}, workers_cfg)

    try:
        proc_a, client_a = _start_supervisor_proc(cfg_a, state_a)
        proc_b, client_b = _start_supervisor_proc(cfg_b, state_b)
        try:
            sub_a = client_a.submit("fake-agy", "w1", "p1")
            sub_b = client_b.submit("fake-agy", "w2", "p2")
            res_a = client_a.wait(sub_a["job_id"], timeout_seconds=5.0)
            res_b = client_b.wait(sub_b["job_id"], timeout_seconds=5.0)
            assert res_a["state"] == "succeeded"
            assert res_b["state"] == "succeeded"
        finally:
            _stop_proc(proc_b, client_b)
            _stop_proc(proc_a, client_a)
    finally:
        shutil.rmtree(state_a, ignore_errors=True)
        shutil.rmtree(state_b, ignore_errors=True)


def test_sigkill_preserves_quarantine_across_supervisors_until_operator_reconcile(
    tmp_path: Path,
) -> None:
    """Supervisor SIGKILL leaves durable workspace ownership intact until operator reconciliation."""
    state_a = _make_state_dir()
    state_b = _make_state_dir()
    worktree = tmp_path / "wt_crash"
    worktree.mkdir()
    (worktree / ".git").mkdir()

    pid_file = tmp_path / "worker.pid"
    worker_bin = _make_worker_script(
        tmp_path / "worker_crash.py",
        "import os, pathlib, time\n"
        f"pathlib.Path({str(pid_file)!r}).write_text(str(os.getpid()))\n"
        "time.sleep(1.5)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_a = _write_supervisor_toml(state_a, {"w1": worktree}, workers_cfg)
    cfg_b = _write_supervisor_toml(state_b, {"w1": worktree}, workers_cfg)

    lock_store = WorkspaceLockStore()
    try:
        proc_a, client_a = _start_supervisor_proc(cfg_a, state_a)
        proc_b, client_b = _start_supervisor_proc(cfg_b, state_b)
        try:
            sub_a = client_a.submit("fake-agy", "w1", "crash job")
            job_id = sub_a["job_id"]
            deadline = time.monotonic() + 5.0
            while not pid_file.exists() and time.monotonic() < deadline:
                time.sleep(0.02)
            assert pid_file.exists()
            worker_pid = int(pid_file.read_text(encoding="utf-8").strip())

            # SIGKILL Supervisor A while worker is still active.
            os.kill(proc_a.pid, signal.SIGKILL)
            proc_a.wait(timeout=5)

            # Even though Supervisor A's process lock expired, durable owner remains.
            owner = lock_store.owner(worktree)
            assert owner is not None
            assert owner["job_id"] == job_id

            # Supervisor B must still reject conflicting work.
            with pytest.raises(ProtocolError) as exc_b:
                client_b.submit("fake-agy", "w1", "while quarantined")
            assert exc_b.value.code == "workspace_busy"

            # Wait for orphan worker to exit, then restart Supervisor A: quarantine persists.
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                try:
                    os.kill(worker_pid, 0)
                    time.sleep(0.03)
                except ProcessLookupError:
                    break

            proc_a2, client_a2 = _start_supervisor_proc(cfg_a, state_a)
            try:
                res_a2 = client_a2.result(job_id)
                assert res_a2["state"] == "unknown"
                assert res_a2["quarantined"] is True
                with pytest.raises(ProtocolError) as exc_b2:
                    client_b.submit("fake-agy", "w1", "still quarantined after restart")
                assert exc_b2.value.code == "workspace_busy"
            finally:
                _stop_proc(proc_a2, client_a2)

            # Operator reconciles job_id on state_db_a -> releases cross-supervisor lock.
            rec = reconcile_job(
                state_a / "dispatch.sqlite3",
                job_id,
                "abandoned",
                f"confirmed worker pid {worker_pid} exited",
                "post-crash operator reconciliation",
                confirm_worker_stopped=True,
            )
            assert rec["state"] == "reconciled"
            assert lock_store.owner(worktree) is None

            # Now Supervisor B can dispatch to the worktree cleanly.
            sub_b = client_b.submit("fake-agy", "w1", "after reconcile")
            assert client_b.wait(sub_b["job_id"], timeout_seconds=5.0)["state"] == "succeeded"
        finally:
            _stop_proc(proc_b, client_b)
            if proc_a.poll() is None:
                proc_a.kill()
                proc_a.wait(timeout=5)
    finally:
        shutil.rmtree(state_a, ignore_errors=True)
        shutil.rmtree(state_b, ignore_errors=True)


def test_corrupt_or_symlink_workspace_lock_fails_closed(tmp_path: Path) -> None:
    """Corrupt owner records or symlinked lock dirs fail closed rather than allowing dispatch."""
    wt = tmp_path / "wt"
    wt.mkdir()
    (wt / ".git").mkdir()

    store = WorkspaceLockStore()
    domain = lock_domain_for(wt.resolve())
    ws_id, _dev, _ino = workspace_identity(wt.resolve())
    corrupt = domain / f"{ws_id}.owner.json"
    corrupt.write_text("{corrupt json", encoding="utf-8")
    os.chmod(corrupt, 0o600)

    with pytest.raises(WorkspaceLockError):
        store.owner(wt)
    with pytest.raises(WorkspaceLockError):
        store.acquire(
            wt,
            "j-new",
            state_dir=tmp_path / "s",
            state_db=tmp_path / "s" / "dispatch.sqlite3",
            supervisor_generation="g1",
        )

    # Symlinked per-workspace lock dir -> fails closed.
    wt_sym = tmp_path / "wt_sym"
    wt_sym.mkdir()
    (wt_sym / ".git").mkdir()
    sym_target = tmp_path / "external_dir"
    sym_target.mkdir(mode=0o700)
    (wt_sym / ".git" / "switchyard").symlink_to(sym_target)
    with pytest.raises(WorkspaceLockError):
        store.acquire(
            wt_sym,
            "j-sym",
            state_dir=tmp_path / "s",
            state_db=tmp_path / "s" / "dispatch.sqlite3",
            supervisor_generation="g1",
        )


def test_authoritative_lock_domain_cannot_be_overridden_by_config_and_handles_case(
    tmp_path: Path,
) -> None:
    """Supervisor config cannot override lock domain; inode identity handles case-insensitive paths."""
    state_dir = _make_state_dir()
    wt = tmp_path / "CaseWorktree"
    wt.mkdir()
    (wt / ".git").mkdir()
    worker_bin = _make_worker_script(tmp_path / "w.py", "pass\n")
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)

    # Attempting to configure workspace_lock_dir in supervisor TOML must fail.
    bad_cfg = state_dir / "bad.toml"
    bad_cfg.write_text(
        "[supervisor]\n"
        f'state_dir = "{state_dir}"\n'
        f'workers_config = "{workers_cfg}"\n'
        f'workspace_lock_dir = "{tmp_path / "rogue-locks"}"\n'
        "[workspaces]\n"
        f'w1 = "{wt}"\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="workspace_lock_dir is not configurable"):
        load_config(bad_cfg)

    # On case-insensitive filesystems (e.g. APFS), differing case points to the same (dev, ino) & domain.
    alt_case = tmp_path / "caseworktree"
    if alt_case.exists() and os.path.samefile(wt, alt_case):
        id1, dev1, ino1 = workspace_identity(wt)
        id2, dev2, ino2 = workspace_identity(alt_case)
        assert (id1, dev1, ino1) == (id2, dev2, ino2)
        assert os.path.samefile(lock_domain_for(wt.resolve()), lock_domain_for(alt_case.resolve()))
        store = WorkspaceLockStore()
        store.acquire(
            wt, "job-case", state_dir=state_dir, state_db=state_dir / "d.sqlite3", supervisor_generation="g1"
        )
        with pytest.raises(Exception):
            store.acquire(
                alt_case, "job-case-2", state_dir=tmp_path / "s2", state_db=tmp_path / "s2" / "d.sqlite3", supervisor_generation="g2"
            )
        store.release(alt_case, "job-case", state_db=state_dir / "d.sqlite3")

    shutil.rmtree(state_dir, ignore_errors=True)


def test_interrupted_reconciliation_retry_and_crash_windows_recover_safely(
    tmp_path: Path,
) -> None:
    """Interrupted reconciliation, audit ordering, resume without duplicate, and replacement safety."""
    lock_store = WorkspaceLockStore()

    wt1 = tmp_path / "wt1"
    wt2 = tmp_path / "wt2"
    wt3 = tmp_path / "wt3"
    for wt in (wt1, wt2, wt3):
        wt.mkdir()
        (wt / ".git").mkdir()

    # Window 1: Reconciliation committed before ownership release; retry is idempotent.
    db1 = tmp_path / "s1" / "dispatch.sqlite3"
    db1.parent.mkdir(mode=0o700)
    s1 = JobStore(db1)
    own1 = lock_store.acquire(wt1, "job-rec", state_dir=db1.parent, state_db=db1, supervisor_generation="g1")
    s1.create(
        "job-rec", "agy", "w1", wt1, "p",
        workspace_id=own1.workspace_id,
        workspace_lock_domain=own1.lock_domain,
    )
    s1.transition("job-rec", "unknown", "", False, "crashed")
    s1.close()

    with patch.object(WorkspaceLockStore, "release", side_effect=WorkspaceLockError("disk hiccup")):
        with pytest.raises(WorkspaceLockError):
            reconcile_job(
                db1, "job-rec", "abandoned", "pid dead", "first try", confirm_worker_stopped=True
            )
    assert lock_store.owner(wt1) is not None

    # Audit persistence failure during reconciliation retry must NOT release ownership.
    with patch.object(JobStore, "record_ownership_recovery", side_effect=sqlite3.OperationalError("audit fail")):
        with pytest.raises(sqlite3.OperationalError):
            reconcile_job(
                db1, "job-rec", "confirmed_stopped", "retry ev", "retry rsn", confirm_worker_stopped=True
            )
    assert lock_store.owner(wt1) is not None

    # Retry completes ownership release without duplicating or overwriting reconciliation evidence.
    retry_res = reconcile_job(
        db1, "job-rec", "confirmed_stopped", "retry evidence", "retry release", confirm_worker_stopped=True
    )
    assert retry_res["already_reconciled"] is True
    assert retry_res["ownership_released"] is True
    assert retry_res["decision"] == "abandoned"  # original reconciliation preserved!
    assert lock_store.owner(wt1) is None

    # Once released, retrying reconciliation again is rejected normally.
    with pytest.raises(ValueError, match="already reconciled"):
        reconcile_job(
            db1, "job-rec", "abandoned", "third", "third", confirm_worker_stopped=True
        )

    # Window 2: Ownership acquired before JobStore creation; requires workspace path.
    db2 = tmp_path / "s2" / "dispatch.sqlite3"
    db2.parent.mkdir(mode=0o700)
    s2 = JobStore(db2)
    s2.close()
    lock_store.acquire(wt2, "job-pre-db", state_dir=db2.parent, state_db=db2, supervisor_generation="g2")
    assert lock_store.owner(wt2) is not None
    rec2 = recover_workspace_ownership(
        db2,
        "job-pre-db",
        "confirmed no process launched",
        "crash before db create",
        confirm_worker_stopped=True,
        workspace=wt2,
    )
    assert rec2["released"] is True
    assert rec2["prior_state"] is None
    assert lock_store.owner(wt2) is None

    # Window 3: Audit failure before release, then crash after audit commit before release, then safe resume.
    db3 = tmp_path / "s3" / "dispatch.sqlite3"
    db3.parent.mkdir(mode=0o700)
    s3 = JobStore(db3)
    own3 = lock_store.acquire(wt3, "job-term", state_dir=db3.parent, state_db=db3, supervisor_generation="g3")
    s3.create(
        "job-term", "agy", "w1", wt3, "p",
        workspace_id=own3.workspace_id,
        workspace_lock_domain=own3.lock_domain,
    )
    s3.transition("job-term", "succeeded", "", False, "done")
    s3.close()

    # 3a. Audit persistence fails -> ownership MUST NOT be released.
    with patch.object(JobStore, "record_ownership_recovery", side_effect=sqlite3.OperationalError("audit write failed")):
        with pytest.raises(sqlite3.OperationalError):
            recover_workspace_ownership(
                db3, "job-term", "job already succeeded", "crash before release", confirm_worker_stopped=True
            )
    assert lock_store.owner(wt3) is not None
    # 3b. Audit commits, then release fails -> ownership still held, audit persisted once.
    with patch.object(WorkspaceLockStore, "release", side_effect=WorkspaceLockError("release failed")):
        with pytest.raises(WorkspaceLockError):
            recover_workspace_ownership(
                db3, "job-term", "job already succeeded", "crash before release", confirm_worker_stopped=True
            )
    assert lock_store.owner(wt3) is not None
    # 3c. Resuming recovery releases ownership WITHOUT creating a duplicate audit record.
    rec3 = recover_workspace_ownership(
        db3, "job-term", "retry evidence", "retry release", confirm_worker_stopped=True
    )
    assert rec3["released"] is True
    assert rec3["prior_state"] == "succeeded"
    assert lock_store.owner(wt3) is None
    s3_check = JobStore(db3)
    try:
        assert len(s3_check.ownership_recoveries("job-term")) == 1
    finally:
        s3_check.close()

    # Ownership replacement by another job: retrying recovery for job-term never releases job-other!
    lock_store.acquire(wt3, "job-other", state_dir=db3.parent, state_db=db3, supervisor_generation="g3")
    with pytest.raises(ValueError, match="no matching workspace ownership"):
        recover_workspace_ownership(
            db3, "job-term", "late retry", "must not touch job-other", confirm_worker_stopped=True
        )
    assert lock_store.owner(wt3)["job_id"] == "job-other"
    lock_store.release(wt3, "job-other", state_db=db3)

    # Unresolved job cannot be released via recover_workspace_ownership without reconciling first.
    s3b = JobStore(db3)
    own_unk = lock_store.acquire(wt3, "job-unk", state_dir=db3.parent, state_db=db3, supervisor_generation="g3")
    s3b.create(
        "job-unk", "agy", "w1", wt3, "p",
        workspace_id=own_unk.workspace_id,
        workspace_lock_domain=own_unk.lock_domain,
    )
    s3b.transition("job-unk", "unknown", "", False, "still unknown")
    s3b.close()
    with pytest.raises(ValueError, match="must be reconciled"):
        recover_workspace_ownership(
            db3, "job-unk", "ev", "rsn", confirm_worker_stopped=True
        )
    assert lock_store.owner(wt3) is not None
