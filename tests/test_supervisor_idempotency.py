"""Real subprocess integration tests for P2.1b supervisor dispatch idempotency."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch

import pytest

from switchyard.supervisor import (
    ProtocolError,
    Supervisor,
    SupervisorClient,
    load_config,
)
from switchyard.supervisor.protocol import PROTOCOL_VERSION


def _make_state_dir() -> Path:
    return Path(tempfile.mkdtemp(prefix="sy-sup-idem-", dir="/tmp")).resolve()


def _make_worker_script(path: Path, body: str) -> Path:
    path.write_text(f"#!{sys.executable}\n{body}\n", encoding="utf-8")
    os.chmod(path, 0o755)
    return path


def _write_workers_toml(path: Path, bin_path: Path, name: str = "fake-agy") -> Path:
    path.write_text(
        "\n".join([
            "[[workers]]",
            f"name = {json.dumps(name)}",
            'kind = "agy"',
            'capabilities = ["code"]',
            f"bin_path = {json.dumps(str(bin_path))}",
            "timeout = 30",
        ]) + "\n",
        encoding="utf-8",
    )
    return path


def _write_supervisor_toml(
    state_dir: Path,
    workspace: Path,
    workers_cfg: Path,
    *,
    max_jobs: int | None = None,
) -> Path:
    lines = [
        "[supervisor]",
        f"state_dir = {json.dumps(str(state_dir))}",
        f"workers_config = {json.dumps(str(workers_cfg))}",
        "heartbeat_interval = 0.05",
    ]
    if max_jobs is not None:
        lines.append(f"max_jobs = {max_jobs}")
    lines.extend([
        "[workspaces]",
        f"w1 = {json.dumps(str(workspace))}",
    ])
    cfg = state_dir / "supervisor.toml"
    cfg.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return cfg


def _start_supervisor_proc(cfg_path: Path, state_dir: Path) -> tuple[subprocess.Popen, SupervisorClient]:
    repo_src = str(Path(__file__).resolve().parents[1] / "src")
    env = {**os.environ, "PYTHONPATH": repo_src}
    log_path = state_dir / "supervisor-test.log"
    log_file = log_path.open("ab")
    proc = subprocess.Popen(
        [sys.executable, "-m", "switchyard.supervisor.server", "run", "--config", str(cfg_path)],
        stdout=log_file,
        stderr=log_file,
        stdin=subprocess.DEVNULL,
        start_new_session=True,
        env=env,
    )
    log_file.close()
    client = SupervisorClient(state_dir / "supervisor.sock", state_dir)
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise AssertionError(f"supervisor exited early ({proc.returncode}): {log_path.read_text()}")
        try:
            client.ping(timeout=1.0)
            return proc, client
        except Exception:
            time.sleep(0.05)
    proc.kill()
    proc.wait(timeout=5)
    raise AssertionError("supervisor did not become ready")


def _stop_proc(proc: subprocess.Popen, client: SupervisorClient) -> None:
    if proc.poll() is None:
        try:
            client.stop(timeout=2.0)
            proc.wait(timeout=5)
        except Exception:
            proc.kill()
            proc.wait(timeout=5)


def test_sequential_and_concurrent_duplicate_submissions_spawn_once(tmp_path: Path) -> None:
    """Sequential and concurrent duplicates with the same idempotency_key spawn at most once."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    counter_file = tmp_path / "launches.txt"
    gate_file = tmp_path / "release.gate"
    worker_bin = _make_worker_script(
        tmp_path / "worker_gate.py",
        "import pathlib, sys, time\n"
        f"with pathlib.Path({str(counter_file)!r}).open('a') as f:\n"
        "    f.write('1\\n')\n"
        f"gate = pathlib.Path({str(gate_file)!r})\n"
        "deadline = time.monotonic() + 10.0\n"
        "while not gate.exists() and time.monotonic() < deadline:\n"
        "    time.sleep(0.02)\n"
        "print('done', flush=True)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            # 1. Sequential duplicate while job is active (workspace busy).
            first = client.submit("fake-agy", "w1", "task 1", idempotency_key="seq-1")
            assert first["created"] is True
            assert first["replayed"] is False
            assert first["state"] == "running"

            dup_active = client.submit("fake-agy", "w1", "task 1", idempotency_key="seq-1")
            assert dup_active["created"] is False
            assert dup_active["replayed"] is True
            assert dup_active["job_id"] == first["job_id"]

            gate_file.write_text("go", encoding="utf-8")
            done = client.wait(first["job_id"], timeout_seconds=10.0)
            assert done["state"] == "succeeded"

            dup_done = client.submit("fake-agy", "w1", "task 1", idempotency_key="seq-1")
            assert dup_done["created"] is False
            assert dup_done["replayed"] is True
            assert dup_done["job_id"] == first["job_id"]
            assert len(counter_file.read_text().splitlines()) == 1

            # 2. Concurrent duplicate submissions (8 threads).
            counter_file.unlink()
            with ThreadPoolExecutor(max_workers=8) as pool:
                results = list(
                    pool.map(
                        lambda _: client.submit("fake-agy", "w1", "task 2", idempotency_key="conc-1"),
                        range(8),
                    )
                )
            assert sum(1 for r in results if r["created"]) == 1
            assert sum(1 for r in results if r["replayed"]) == 7
            job_ids = {r["job_id"] for r in results}
            assert len(job_ids) == 1
            client.wait(next(iter(job_ids)), timeout_seconds=10.0)
            assert len(counter_file.read_text().splitlines()) == 1
        finally:
            _stop_proc(proc, client)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_lost_client_response_resubmission_returns_original_job(tmp_path: Path) -> None:
    """If a client disconnects before reading the submit response, retrying returns the original job."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    counter_file = tmp_path / "launches.txt"
    worker_bin = _make_worker_script(
        tmp_path / "worker_once.py",
        "import pathlib, time\n"
        f"with pathlib.Path({str(counter_file)!r}).open('a') as f:\n"
        "    f.write('1\\n')\n"
        "time.sleep(0.2)\n"
        "print('ok', flush=True)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            token = (state_dir / "token").read_text(encoding="utf-8").strip()
            frame = (
                json.dumps({
                    "v": PROTOCOL_VERSION,
                    "op": "submit",
                    "args": {
                        "worker": "fake-agy",
                        "workspace": "w1",
                        "prompt": "lost response",
                        "idempotency_key": "lost-resp-1",
                    },
                    "token": token,
                }) + "\n"
            ).encode("utf-8")
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
                sock.connect(str(state_dir / "supervisor.sock"))
                sock.sendall(frame)
            # Disconnect immediately without reading response; wait for supervisor to persist job.
            deadline = time.monotonic() + 5.0
            jobs = []
            while time.monotonic() < deadline:
                jobs = client.list()["jobs"]
                if jobs:
                    break
                time.sleep(0.02)
            assert len(jobs) == 1
            orig_id = jobs[0]["job_id"]

            retry = client.submit("fake-agy", "w1", "lost response", idempotency_key="lost-resp-1")
            assert retry["created"] is False
            assert retry["replayed"] is True
            assert retry["job_id"] == orig_id
            client.wait(orig_id, timeout_seconds=10.0)
            assert len(counter_file.read_text().splitlines()) == 1
        finally:
            _stop_proc(proc, client)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_conflicting_request_fingerprint_returns_idempotency_conflict(tmp_path: Path) -> None:
    """Reusing an idempotency_key with a different request returns idempotency_conflict."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    worker_bin = _make_worker_script(
        tmp_path / "worker_simple.py",
        "print('ok', flush=True)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            sub = client.submit("fake-agy", "w1", "prompt A", idempotency_key="conflict-1")
            with pytest.raises(ProtocolError) as exc_info:
                client.submit("fake-agy", "w1", "prompt B", idempotency_key="conflict-1")
            assert exc_info.value.code == "idempotency_conflict"
            client.wait(sub["job_id"], timeout_seconds=10.0)
        finally:
            _stop_proc(proc, client)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_restart_recovery_unresolved_forgotten_and_capacity_bypass(tmp_path: Path) -> None:
    """Duplicates resolve before capacity/workspace checks, survive restarts, and preserve unresolved/forgotten semantics."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    counter_file = tmp_path / "launches.txt"
    worker_bin = _make_worker_script(
        tmp_path / "worker_crash_or_ok.py",
        "import pathlib, sys, time\n"
        f"with pathlib.Path({str(counter_file)!r}).open('a') as f:\n"
        "    f.write('1\\n')\n"
        "if 'hold' in ' '.join(sys.argv):\n"
        "    print('holding', flush=True)\n"
        "    time.sleep(30)\n"
        "print('finished', flush=True)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    # max_jobs = 1 so capacity is immediately full after 1 job.
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg, max_jobs=1)

    worker_pid = None
    try:
        # Part A: Forgotten job + max_jobs=1 capacity still replays idempotently.
        proc1, client1 = _start_supervisor_proc(cfg_path, state_dir)
        try:
            s1 = client1.submit("fake-agy", "w1", "fast", idempotency_key="done-key")
            assert s1["created"] is True
            client1.wait(s1["job_id"], timeout_seconds=10.0)

            # Even at max_jobs=1, duplicate resolves before capacity check.
            replay_full = client1.submit("fake-agy", "w1", "fast", idempotency_key="done-key")
            assert replay_full["created"] is False
            assert replay_full["replayed"] is True
            assert replay_full["job_id"] == s1["job_id"]

            # Forget job, then resubmit same key -> returns original forgotten job without re-executing.
            client1.result(s1["job_id"], forget=True)
            with pytest.raises(ProtocolError) as err_res:
                client1.result(s1["job_id"])
            assert err_res.value.code == "unknown_job"

            replay_forgotten = client1.submit("fake-agy", "w1", "fast", idempotency_key="done-key")
            assert replay_forgotten["created"] is False
            assert replay_forgotten["replayed"] is True
            assert replay_forgotten["forgotten"] is True
            assert replay_forgotten["job_id"] == s1["job_id"]
            assert len(counter_file.read_text().splitlines()) == 1
        finally:
            _stop_proc(proc1, client1)

        # Part B: Crash recovery -> unknown/quarantined job still replays without re-execution.
        proc2, client2 = _start_supervisor_proc(cfg_path, state_dir)
        s2 = client2.submit("fake-agy", "w1", "hold please", idempotency_key="crash-key")
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if "holding" in client2.result(s2["job_id"])["output"]:
                break
            time.sleep(0.02)
        proc2.kill()
        proc2.wait(timeout=5)

        proc3, client3 = _start_supervisor_proc(cfg_path, state_dir)
        try:
            replay_unknown = client3.submit("fake-agy", "w1", "hold please", idempotency_key="crash-key")
            assert replay_unknown["created"] is False
            assert replay_unknown["replayed"] is True
            assert replay_unknown["job_id"] == s2["job_id"]
            assert replay_unknown["state"] == "unknown"
            assert len(counter_file.read_text().splitlines()) == 2

            with sqlite3.connect(state_dir / "dispatch.sqlite3") as db:
                row = db.execute("SELECT worker_pid FROM jobs WHERE job_id=?", (s2["job_id"],)).fetchone()
                worker_pid = row[0] if row else None
        finally:
            _stop_proc(proc3, client3)
    finally:
        if worker_pid:
            try:
                os.killpg(worker_pid, signal.SIGKILL)
            except OSError:
                pass
        shutil.rmtree(state_dir, ignore_errors=True)


def test_journal_failure_fails_closed_and_no_key_backward_compatible(tmp_path: Path) -> None:
    """Journal failure fails closed without spawning; requests without idempotency_key remain backward compatible."""
    import asyncio

    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    counter_file = tmp_path / "launches.txt"
    worker_bin = _make_worker_script(
        tmp_path / "worker_nokey.py",
        "import pathlib\n"
        f"with pathlib.Path({str(counter_file)!r}).open('a') as f:\n"
        "    f.write('1\\n')\n"
        "print('ok', flush=True)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            a = client.submit("fake-agy", "w1", "no key")
            assert a["created"] is True and a["replayed"] is False
            client.wait(a["job_id"], timeout_seconds=10.0)

            b = client.submit("fake-agy", "w1", "no key")
            assert b["created"] is True and b["replayed"] is False
            assert b["job_id"] != a["job_id"]
            client.wait(b["job_id"], timeout_seconds=10.0)
            assert len(counter_file.read_text().splitlines()) == 2
        finally:
            _stop_proc(proc, client)

        sup = Supervisor(load_config(cfg_path))
        try:
            with patch.object(sup.store, "create", side_effect=sqlite3.OperationalError("io error")):
                with pytest.raises(ProtocolError) as exc_info:
                    asyncio.run(
                        sup._submit({
                            "worker": "fake-agy",
                            "workspace": "w1",
                            "prompt": "fail",
                            "idempotency_key": "fail-key",
                        })
                    )
                assert exc_info.value.code == "journal_unavailable"
            assert sup.journal_healthy is False
            assert len(counter_file.read_text().splitlines()) == 2
        finally:
            sup.close()
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_replay_after_workspace_removal_worker_removal_and_remapping(tmp_path: Path) -> None:
    """Historical jobs replay even if .git/workspace/worker is removed, and conflict if workspace is remapped."""
    state_dir = _make_state_dir()
    workspace1 = tmp_path / "ws1"
    workspace1.mkdir()
    (workspace1 / ".git").mkdir()
    workspace2 = tmp_path / "ws2"
    workspace2.mkdir()
    (workspace2 / ".git").mkdir()

    worker_bin = _make_worker_script(
        tmp_path / "worker_hist.py",
        "print('historical ok', flush=True)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace1, workers_cfg)

    try:
        # 1. Run job to completion, then remove workspace1/.git -> replay still succeeds.
        proc1, client1 = _start_supervisor_proc(cfg_path, state_dir)
        try:
            sub = client1.submit("fake-agy", "w1", "historical task", idempotency_key="hist-1")
            job_id = sub["job_id"]
            done = client1.wait(job_id, timeout_seconds=10.0)
            assert done["state"] == "succeeded"

            shutil.rmtree(workspace1 / ".git")
            replay_no_git = client1.submit("fake-agy", "w1", "historical task", idempotency_key="hist-1")
            assert replay_no_git["created"] is False
            assert replay_no_git["replayed"] is True
            assert replay_no_git["job_id"] == job_id

            # Conflict detection still works even when workspace .git is gone.
            with pytest.raises(ProtocolError) as conflict_err:
                client1.submit("fake-agy", "w1", "different prompt", idempotency_key="hist-1")
            assert conflict_err.value.code == "idempotency_conflict"
        finally:
            _stop_proc(proc1, client1)

        # 2. Restart supervisor with worker disabled/removed and workspace1 replaced by workspace2 for "w2".
        workers_disabled = tmp_path / "workers_disabled.toml"
        workers_disabled.write_text(
            "\n".join([
                "[[workers]]",
                'name = "other-worker"',
                'kind = "agy"',
                'capabilities = ["code"]',
                f"bin_path = {json.dumps(str(worker_bin))}",
                "available = false",
            ]) + "\n",
            encoding="utf-8",
        )
        cfg_removed_ws = _write_supervisor_toml(state_dir, workspace2, workers_disabled)
        # Re-map "w2" only (so "w1" is no longer in config.workspaces)
        cfg_removed_ws.write_text(
            "\n".join([
                "[supervisor]",
                f"state_dir = {json.dumps(str(state_dir))}",
                f"workers_config = {json.dumps(str(workers_disabled))}",
                "heartbeat_interval = 0.05",
                "[workspaces]",
                f"w2 = {json.dumps(str(workspace2))}",
            ]) + "\n",
            encoding="utf-8",
        )
        proc2, client2 = _start_supervisor_proc(cfg_removed_ws, state_dir)
        try:
            replay_after_restart = client2.submit(
                "fake-agy", "w1", "historical task", idempotency_key="hist-1"
            )
            assert replay_after_restart["created"] is False
            assert replay_after_restart["replayed"] is True
            assert replay_after_restart["job_id"] == job_id
        finally:
            _stop_proc(proc2, client2)

        # 3. Remap workspace alias "w1" to workspace2 -> must raise idempotency_conflict and never start new work.
        cfg_remapped = _write_supervisor_toml(state_dir, workspace2, workers_cfg)
        proc3, client3 = _start_supervisor_proc(cfg_remapped, state_dir)
        try:
            with pytest.raises(ProtocolError) as remap_err:
                client3.submit("fake-agy", "w1", "historical task", idempotency_key="hist-1")
            assert remap_err.value.code == "idempotency_conflict"
            assert len(client3.list()["jobs"]) == 1
        finally:
            _stop_proc(proc3, client3)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_wait_uses_effective_job_state_for_unpersisted_jobs(tmp_path: Path) -> None:
    """_wait must return promptly with effective state=unknown when job is in unpersisted_jobs."""
    import asyncio

    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    worker_bin = _make_worker_script(tmp_path / "w.py", "print('ok')\n")
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        sup = Supervisor(load_config(cfg_path))
        try:
            sup.store.create("unpersisted-1", "fake-agy", "w1", workspace, "task")
            sup.unpersisted_jobs.add("unpersisted-1")
            t0 = time.monotonic()
            res = asyncio.run(sup._wait({"job_id": "unpersisted-1", "timeout_seconds": 5.0}))
            elapsed = time.monotonic() - t0
            assert elapsed < 1.0
            assert res["state"] == "unknown"
            assert res["state_persisted"] is False
            assert res["last_durable_state"] == "queued"
        finally:
            sup.close()
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)
