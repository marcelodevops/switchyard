"""Regression tests for online guardian recovery after supervisor restart."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time

import pytest

from switchyard.reconcile_cli import main as reconcile_cli_main
from switchyard.supervisor import ProtocolError, Supervisor, SupervisorClient, load_config
from switchyard.supervisor import collector, execution_evidence, identity, recovery
from switchyard.workspace_lock import WorkspaceLockStore


def _make_state_dir() -> Path:
    path = Path(tempfile.mkdtemp(prefix="sy-gorec-", dir="/tmp")).resolve()
    os.chmod(path, 0o700)
    return path


def _make_worker_script(path: Path, body: str) -> Path:
    path.write_text(f"#!{sys.executable}\n{body}\n", encoding="utf-8")
    os.chmod(path, 0o755)
    return path


def _write_workers_toml(path: Path, worker_bin: Path, *, kind: str = "agy") -> Path:
    path.write_text(
        "[[workers]]\n"
        'name = "fake-worker"\n'
        f'kind = "{kind}"\n'
        f'bin_path = "{str(worker_bin).replace(chr(92), chr(92) * 2)}"\n'
        'capabilities = ["code"]\n'
        "timeout = 30\n",
        encoding="utf-8",
    )
    return path


def _write_supervisor_toml(
    state_dir: Path,
    workspace: Path,
    workers_cfg: Path,
    *,
    guardian_enabled: bool,
    guardian_recovery_timeout: float = 3600.0,
) -> Path:
    cfg = state_dir / "supervisor.toml"
    cfg.write_text(
        "[supervisor]\n"
        f'state_dir = "{state_dir}"\n'
        f'state_db = "{state_dir / "dispatch.sqlite3"}"\n'
        f'socket = "{state_dir / "supervisor.sock"}"\n'
        f'workers_config = "{workers_cfg}"\n'
        "heartbeat_interval = 0.05\n"
        "max_jobs = 16\n"
        f"guardian_enabled = {'true' if guardian_enabled else 'false'}\n"
        f"guardian_recovery_timeout = {guardian_recovery_timeout}\n"
        "\n"
        "[workspaces]\n"
        f'w1 = "{workspace}"\n',
        encoding="utf-8",
    )
    return cfg


def _start_supervisor_proc(cfg_path: Path, state_dir: Path) -> tuple[subprocess.Popen, SupervisorClient]:
    proc = subprocess.Popen(
        [sys.executable, "-m", "switchyard.supervisor.server", "run", "--config", str(cfg_path)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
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
        except Exception:
            time.sleep(0.02)
    proc.kill()
    proc.wait(timeout=5)
    raise RuntimeError("supervisor did not become ready")


def _stop_proc(proc: subprocess.Popen, client: SupervisorClient) -> None:
    if proc.poll() is None:
        try:
            client.stop(timeout=2.0)
            proc.wait(timeout=5)
        except Exception:
            proc.kill()
            proc.wait(timeout=5)


def test_online_pending_to_terminal_recovery_without_second_restart(tmp_path: Path) -> None:
    """Pending guardian job recovers to terminal outcome and releases workspace while online."""
    state_dir = _make_state_dir()
    workspace = (tmp_path / "ws").resolve()
    workspace.mkdir()
    (workspace / ".git").mkdir()

    gate = tmp_path / "worker.gate"
    runs = tmp_path / "runs.txt"
    worker_bin = _make_worker_script(
        tmp_path / "gated_worker.py",
        "import pathlib, sys, time\n"
        f"runs = pathlib.Path({repr(str(runs))})\n"
        f"gate = pathlib.Path({repr(str(gate))})\n"
        "with runs.open('a', encoding='utf-8') as f:\n"
        "    f.write('1\\n')\n"
        "print('before-kill', flush=True)\n"
        "while not gate.exists():\n"
        "    time.sleep(0.02)\n"
        "print('after-restart-online', flush=True)\n"
        "sys.exit(7)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin, kind="agy")
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg, guardian_enabled=True)

    guardian_pid: int | None = None
    try:
        proc1, client1 = _start_supervisor_proc(cfg_path, state_dir)
        sub = client1.submit("fake-worker", "w1", "online recovery")
        job_id = sub["job_id"]
        guardian_pid = sub["guardian_pid"]

        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            ev = execution_evidence.inspect(state_dir, job_id)
            if runs.exists() and ev.records["launch"].state == "ok":
                break
            time.sleep(0.02)
        assert runs.exists()
        assert execution_evidence.inspect(state_dir, job_id).records["launch"].state == "ok"

        proc1.kill()
        proc1.wait(timeout=5)

        # Restart supervisor with guardian_enabled = false while worker is still running.
        _write_supervisor_toml(state_dir, workspace, workers_cfg, guardian_enabled=False)
        proc2, client2 = _start_supervisor_proc(cfg_path, state_dir)
        try:
            res_pending = client2.result(job_id)
            assert res_pending["state"] == "unknown"
            assert res_pending["quarantined"] is True
            assert res_pending["verified"] is False
            assert WorkspaceLockStore().owner(workspace) is not None
            with pytest.raises(ProtocolError) as exc_busy:
                client2.submit("fake-worker", "w1", "blocked while pending")
            assert exc_busy.value.code == "workspace_busy"
            pending_hist_len = len(res_pending["history"])

            # Let several periodic recheck ticks run while still pending: no duplicate transitions.
            time.sleep(0.25)
            res_still_pending = client2.result(job_id)
            assert res_still_pending["state"] == "unknown"
            assert len(res_still_pending["history"]) == pending_hist_len

            # Release worker gate while supervisor2 stays online (no second restart).
            gate.write_text("exit-now", encoding="utf-8")

            deadline = time.monotonic() + 10.0
            res_done = None
            last_cur: dict = {}
            while time.monotonic() < deadline:
                last_cur = client2.result(job_id)
                if last_cur["state"] == "failed" and not last_cur["quarantined"]:
                    res_done = last_cur
                    break
                time.sleep(0.05)

            last_reason = (last_cur.get("history") or [{}])[-1].get("reason")
            collector_status = (last_cur.get("collector") or {}).get("state")
            assert res_done is not None, (
                f"online recovery timed out with state={last_cur.get('state')!r}, "
                f"quarantined={last_cur.get('quarantined')!r}, "
                f"collector_status={collector_status!r}, "
                f"journal_reason={last_reason!r}: {last_cur}"
            )
            assert res_done["state"] == "failed"
            assert res_done["execution_evidence"]["exit_code"] == 7
            assert res_done["verified"] is False
            assert res_done["quarantined"] is False
            assert res_done["finalized"] is True
            assert "before-kill" in res_done["output"]
            assert "after-restart-online" in res_done["output"]
            assert WorkspaceLockStore().owner(workspace) is None
            assert [h["state"] for h in res_done["history"][-2:]] == [
                "unknown",
                "failed",
            ]
            assert len(res_done["history"]) == pending_hist_len + 1
            assert runs.read_text(encoding="utf-8").splitlines() == ["1"]

            listed = client2.list()
            assert listed["jobs"][0]["job_id"] == job_id
            assert listed["jobs"][0]["state"] == "failed"

            # Workspace ownership was released, so a new submission can proceed.
            sub2 = client2.submit("fake-worker", "w1", "post-recovery")
            res2 = client2.wait(sub2["job_id"], timeout_seconds=10.0)
            assert res2["state"] == "failed"
            assert res2["execution_evidence"]["exit_code"] == 7
        finally:
            _stop_proc(proc2, client2)
    finally:
        if guardian_pid is not None:
            try:
                os.killpg(guardian_pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        shutil.rmtree(state_dir, ignore_errors=True)


def test_online_ambiguous_evidence_stays_quarantined_without_duplicate_transitions(
    tmp_path: Path,
) -> None:
    """Ambiguous guardian death stops periodic rechecks and keeps quarantine intact."""
    state_dir = _make_state_dir()
    workspace = (tmp_path / "ws").resolve()
    workspace.mkdir()
    (workspace / ".git").mkdir()

    gate = tmp_path / "worker.gate"
    runs = tmp_path / "runs.txt"
    worker_bin = _make_worker_script(
        tmp_path / "gated_worker.py",
        "import pathlib, time\n"
        f"runs = pathlib.Path({repr(str(runs))})\n"
        f"gate = pathlib.Path({repr(str(gate))})\n"
        "with runs.open('a', encoding='utf-8') as f:\n"
        "    f.write('1\\n')\n"
        "while not gate.exists():\n"
        "    time.sleep(0.02)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin, kind="agy")
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg, guardian_enabled=True)

    guardian_pid: int | None = None
    try:
        proc1, client1 = _start_supervisor_proc(cfg_path, state_dir)
        sub = client1.submit("fake-worker", "w1", "ambiguous death")
        job_id = sub["job_id"]
        guardian_pid = sub["guardian_pid"]

        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            ev = execution_evidence.inspect(state_dir, job_id)
            if runs.exists() and ev.records["launch"].state == "ok":
                break
            time.sleep(0.02)

        proc1.kill()
        proc1.wait(timeout=5)

        proc2, client2 = _start_supervisor_proc(cfg_path, state_dir)
        try:
            res_pending = client2.result(job_id)
            assert res_pending["state"] == "unknown"
            hist_len = len(res_pending["history"])

            # Kill the guardian process group so exit evidence will never be written.
            os.killpg(guardian_pid, signal.SIGKILL)
            time.sleep(0.25)

            res_after = client2.result(job_id)
            assert res_after["state"] == "unknown"
            assert res_after["quarantined"] is True
            assert len(res_after["history"]) == hist_len
            assert WorkspaceLockStore().owner(workspace) is not None
            assert runs.read_text(encoding="utf-8").splitlines() == ["1"]
        finally:
            _stop_proc(proc2, client2)
    finally:
        if guardian_pid is not None:
            try:
                os.killpg(guardian_pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        shutil.rmtree(state_dir, ignore_errors=True)


def test_online_recheck_bounded_timeout_and_preserves_operator_reconciliation(
    tmp_path: Path,
) -> None:
    """Repeated rechecks respect timeout bounds and never overwrite operator reconciliation."""
    state_dir = _make_state_dir()
    workspace = (tmp_path / "ws").resolve()
    workspace.mkdir()
    (workspace / ".git").mkdir()

    worker_bin = _make_worker_script(tmp_path / "ok.py", "print('ok')")
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin, kind="agy")
    cfg_path = _write_supervisor_toml(
        state_dir,
        workspace,
        workers_cfg,
        guardian_enabled=True,
        guardian_recovery_timeout=0.05,
    )

    def _write_live_launch(job_id: str, launch_tag: str, launch_generation: str, argv: list[str], pid: int) -> None:
        payload = execution_evidence.envelope(
            job_id=job_id,
            launch_tag=launch_tag,
            launch_generation=launch_generation,
            kind=execution_evidence.LAUNCH,
        )
        payload["worker_argv_sha256"] = execution_evidence.argv_digest(argv)
        payload["guardian"] = {"pid": pid, "start_token": identity.start_token(pid)}
        payload["worker_log"] = None
        execution_evidence.write_record(
            execution_evidence.record_path(state_dir, job_id, execution_evidence.LAUNCH),
            payload,
        )

    sleeper = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(10)"])
    try:
        sup1 = Supervisor(load_config(cfg_path))
        job1 = "job-timeout-bound"
        prep1 = sup1.prepare_launch(job1, "fake-worker", "w1", workspace, "p1", exclusive=True)
        # Valid expectation + live guardian launch -> rec.pending == True.
        execution_evidence.write_expectation(
            state_dir,
            job_id=job1,
            launch_tag=prep1["launch_tag"],
            launch_generation=prep1["launch_generation"],
            worker_argv=["echo", "p1"],
        )
        _write_live_launch(job1, prep1["launch_tag"], prep1["launch_generation"], ["echo", "p1"], sleeper.pid)
        sup1.close()

        sup2 = Supervisor(load_config(cfg_path))
        try:
            assert job1 in sup2._pending_guardian_jobs
            assert sup2._recheck_guardian_jobs_once() == 1
            time.sleep(0.08)
            # Timeout elapsed -> bounded recheck drops job1 while keeping it quarantined.
            assert sup2._recheck_guardian_jobs_once() == 0
            res1 = sup2._result({"job_id": job1})
            assert res1["state"] == "unknown"
            assert res1["quarantined"] is True
            assert job1 in sup2._holders(workspace)
        finally:
            sup2.close()

        # Reconcile job1, then verify a fresh pending job reconciled while tracked is preserved.
        assert reconcile_cli_main(
            [
                "--state-db",
                str(state_dir / "dispatch.sqlite3"),
                "reconcile",
                "--job-id",
                job1,
                "--decision",
                "abandoned",
                "--evidence",
                "operator cleared timed-out pending job",
                "--reason",
                "operator decision",
                "--confirm-worker-stopped",
            ]
        ) == 0

        cfg_long = _write_supervisor_toml(
            state_dir,
            workspace,
            workers_cfg,
            guardian_enabled=True,
            guardian_recovery_timeout=60.0,
        )
        sup3 = Supervisor(load_config(cfg_long))
        job2 = "job-operator-reconcile"
        prep2 = sup3.prepare_launch(job2, "fake-worker", "w1", workspace, "p2", exclusive=True)
        execution_evidence.write_expectation(
            state_dir,
            job_id=job2,
            launch_tag=prep2["launch_tag"],
            launch_generation=prep2["launch_generation"],
            worker_argv=["echo", "p2"],
        )
        _write_live_launch(job2, prep2["launch_tag"], prep2["launch_generation"], ["echo", "p2"], sleeper.pid)
        sup3.close()

        sup4 = Supervisor(load_config(cfg_long))
        try:
            assert job2 in sup4._pending_guardian_jobs
            sup4.store.reconcile(
                job2,
                "abandoned",
                "operator reconciled while supervisor online",
                "operator override",
                confirm_worker_stopped=True,
            )
            assert sup4._recheck_guardian_jobs_once() == 0
            res2 = sup4._result({"job_id": job2})
            assert res2["state"] == "reconciled"
            assert res2["quarantined"] is True  # store-only reconcile leaves workspace until CLI/release
        finally:
            sup4.close()
    finally:
        if sleeper.poll() is None:
            sleeper.kill()
            sleeper.wait(timeout=5)
        shutil.rmtree(state_dir, ignore_errors=True)


def test_online_recheck_survives_unconfirmed_exit_publication_window(tmp_path: Path) -> None:
    """Pause exit publication across one poll (unconfirmed -> unknown), then complete it."""
    state_dir = _make_state_dir()
    workspace = (tmp_path / "ws").resolve()
    workspace.mkdir()
    (workspace / ".git").mkdir()

    worker_bin = _make_worker_script(tmp_path / "ok.py", "print('ok')")
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin, kind="agy")
    cfg_path = _write_supervisor_toml(
        state_dir,
        workspace,
        workers_cfg,
        guardian_enabled=True,
        guardian_recovery_timeout=60.0,
    )

    # Use a short-lived exited process so recovery.classify sees guardian_liveness != LIVE
    # and therefore returns verdict='unknown' (pending=False) when exit is unconfirmed.
    exited_guardian = subprocess.Popen([sys.executable, "-c", "pass"])
    exited_guardian.wait(timeout=5)
    exited_worker = subprocess.Popen([sys.executable, "-c", "pass"])
    exited_worker.wait(timeout=5)
    g_ident = {"pid": exited_guardian.pid, "start_token": "dead-guardian-token"}
    w_ident = {"pid": exited_worker.pid, "start_token": "dead-worker-token"}

    try:
        sup1 = Supervisor(load_config(cfg_path))
        job_id = "job-unconfirmed-exit"
        prep = sup1.prepare_launch(job_id, "fake-worker", "w1", workspace, "p", exclusive=True)
        argv = ["echo", "p"]
        execution_evidence.write_expectation(
            state_dir,
            job_id=job_id,
            launch_tag=prep["launch_tag"],
            launch_generation=prep["launch_generation"],
            worker_argv=argv,
        )
        launch_payload = execution_evidence.envelope(
            job_id=job_id,
            launch_tag=prep["launch_tag"],
            launch_generation=prep["launch_generation"],
            kind=execution_evidence.LAUNCH,
        )
        launch_payload["worker_argv_sha256"] = execution_evidence.argv_digest(argv)
        launch_payload["guardian"] = g_ident
        launch_payload["worker_log"] = None
        execution_evidence.write_record(
            execution_evidence.record_path(state_dir, job_id, execution_evidence.LAUNCH),
            launch_payload,
        )
        exec_payload = execution_evidence.envelope(
            job_id=job_id,
            launch_tag=prep["launch_tag"],
            launch_generation=prep["launch_generation"],
            kind=execution_evidence.EXEC,
        )
        exec_payload["guardian"] = g_ident
        exec_payload["worker"] = w_ident
        exec_payload["execve"] = execution_evidence.EXECVE_CONFIRMED
        exec_payload["basis"] = "child_normal_exit"
        execution_evidence.write_record(
            execution_evidence.record_path(state_dir, job_id, execution_evidence.EXEC),
            exec_payload,
        )

        # Write exit payload WITHOUT its .commit file to pause publication in UNCONFIRMED state.
        exit_payload = execution_evidence.envelope(
            job_id=job_id,
            launch_tag=prep["launch_tag"],
            launch_generation=prep["launch_generation"],
            kind=execution_evidence.EXIT,
        )
        exit_payload["guardian"] = g_ident
        exit_payload["worker"] = w_ident
        exit_payload["termination"] = {"outcome": "exited", "exit_code": 0}
        exit_path = execution_evidence.record_path(state_dir, job_id, execution_evidence.EXIT)
        exit_bytes = json.dumps(exit_payload, sort_keys=True).encode("utf-8")
        exit_path.write_bytes(exit_bytes)

        sup1.output_store.append(job_id, b"published-after-pause\n")
        sup1.output_store.finalize(job_id)
        collector._write_collector_record(
            sup1.output_store.output_dir,
            job_id,
            {"job_id": job_id, "status": "exited_ok"},
        )
        sup1.close()

        # Verify classifier returns verdict='unknown' (not 'pending') during paused publication.
        rec_mid = recovery.classify(state_dir, job_id)
        assert rec_mid.verdict == execution_evidence.UNKNOWN
        assert rec_mid.pending is False
        assert rec_mid.evidence.record(execution_evidence.EXIT).state == execution_evidence.UNCONFIRMED

        sup2 = Supervisor(load_config(cfg_path))
        try:
            # First poll sees unconfirmed exit: must stay unknown, quarantined, and still tracked.
            assert job_id in sup2._pending_guardian_jobs
            assert sup2._recheck_guardian_jobs_once() == 1
            assert job_id in sup2._pending_guardian_jobs
            res_mid = sup2._result({"job_id": job_id})
            assert res_mid["state"] == "unknown"
            assert res_mid["quarantined"] is True
            assert job_id in sup2._holders(workspace)

            # Complete exit publication (write .commit digest) and run a later poll.
            commit_path = execution_evidence.commit_path(exit_path)
            commit_path.write_text(hashlib.sha256(exit_bytes).hexdigest() + "\n", encoding="utf-8")

            assert sup2._recheck_guardian_jobs_once() == 0
            assert job_id not in sup2._pending_guardian_jobs
            res_done = sup2._result({"job_id": job_id})
            assert res_done["state"] == "succeeded"
            assert res_done["execution_evidence"]["exit_code"] == 0
            assert res_done["verified"] is False
            assert res_done["quarantined"] is False
            assert "published-after-pause" in res_done["output"]
            assert WorkspaceLockStore().owner(workspace) is None
        finally:
            sup2.close()
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_online_recheck_keeps_polling_while_collector_is_ready_then_finalizes(
    tmp_path: Path,
) -> None:
    """Collector at 'ready' with resolved guardian exit keeps polling & quarantine until finalized."""
    state_dir = _make_state_dir()
    workspace = (tmp_path / "ws").resolve()
    workspace.mkdir()
    (workspace / ".git").mkdir()

    worker_bin = _make_worker_script(tmp_path / "ok.py", "print('ok')")
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin, kind="agy")
    cfg_path = _write_supervisor_toml(
        state_dir,
        workspace,
        workers_cfg,
        guardian_enabled=True,
        guardian_recovery_timeout=60.0,
    )

    exited_guardian = subprocess.Popen([sys.executable, "-c", "pass"])
    exited_guardian.wait(timeout=5)
    exited_worker = subprocess.Popen([sys.executable, "-c", "pass"])
    exited_worker.wait(timeout=5)
    g_ident = {"pid": exited_guardian.pid, "start_token": "dead-guardian-token"}
    w_ident = {"pid": exited_worker.pid, "start_token": "dead-worker-token"}

    try:
        sup1 = Supervisor(load_config(cfg_path))
        job_id = "job-collector-ready"
        prep = sup1.prepare_launch(job_id, "fake-worker", "w1", workspace, "p", exclusive=True)
        argv = ["echo", "p"]
        execution_evidence.write_expectation(
            state_dir,
            job_id=job_id,
            launch_tag=prep["launch_tag"],
            launch_generation=prep["launch_generation"],
            worker_argv=argv,
        )
        launch_payload = execution_evidence.envelope(
            job_id=job_id,
            launch_tag=prep["launch_tag"],
            launch_generation=prep["launch_generation"],
            kind=execution_evidence.LAUNCH,
        )
        launch_payload["worker_argv_sha256"] = execution_evidence.argv_digest(argv)
        launch_payload["guardian"] = g_ident
        launch_payload["worker_log"] = None
        execution_evidence.write_record(
            execution_evidence.record_path(state_dir, job_id, execution_evidence.LAUNCH),
            launch_payload,
        )
        exec_payload = execution_evidence.envelope(
            job_id=job_id,
            launch_tag=prep["launch_tag"],
            launch_generation=prep["launch_generation"],
            kind=execution_evidence.EXEC,
        )
        exec_payload["guardian"] = g_ident
        exec_payload["worker"] = w_ident
        exec_payload["execve"] = execution_evidence.EXECVE_CONFIRMED
        exec_payload["basis"] = "child_normal_exit"
        execution_evidence.write_record(
            execution_evidence.record_path(state_dir, job_id, execution_evidence.EXEC),
            exec_payload,
        )
        exit_payload = execution_evidence.envelope(
            job_id=job_id,
            launch_tag=prep["launch_tag"],
            launch_generation=prep["launch_generation"],
            kind=execution_evidence.EXIT,
        )
        exit_payload["guardian"] = g_ident
        exit_payload["worker"] = w_ident
        exit_payload["termination"] = {"outcome": "exited", "exit_code": 0}
        execution_evidence.write_record(
            execution_evidence.record_path(state_dir, job_id, execution_evidence.EXIT),
            exit_payload,
        )

        # Hold collector at 'ready' with unfinalized output.
        sup1.output_store.append(job_id, b"collector-ready-output\n")
        collector._write_collector_record(
            sup1.output_store.output_dir,
            job_id,
            {"job_id": job_id, "status": "ready"},
        )
        sup1.close()

        sup2 = Supervisor(load_config(cfg_path))
        try:
            # Startup & first poll see collector at 'ready': must stay unknown, quarantined, and tracked.
            assert job_id in sup2._pending_guardian_jobs
            assert sup2._recheck_guardian_jobs_once() == 1
            assert job_id in sup2._pending_guardian_jobs
            res_mid = sup2._result({"job_id": job_id})
            assert res_mid["state"] == "unknown"
            assert res_mid["quarantined"] is True
            assert res_mid["collector"]["state"] == "ready"
            assert job_id in sup2._holders(workspace)

            # Now let collector finalize output and transition to 'exited_ok'.
            sup2.output_store.finalize(job_id)
            collector._write_collector_record(
                sup2.output_store.output_dir,
                job_id,
                {"job_id": job_id, "status": "exited_ok"},
            )

            assert sup2._recheck_guardian_jobs_once() == 0
            assert job_id not in sup2._pending_guardian_jobs
            res_done = sup2._result({"job_id": job_id})
            assert res_done["state"] == "succeeded"
            assert res_done["execution_evidence"]["exit_code"] == 0
            assert res_done["verified"] is False
            assert res_done["quarantined"] is False
            assert res_done["finalized"] is True
            assert "collector-ready-output" in res_done["output"]
            assert WorkspaceLockStore().owner(workspace) is None
        finally:
            sup2.close()
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)
