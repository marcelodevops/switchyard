"""Real subprocess integration tests for P1.6b production worker execution."""
from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch

import pytest

from switchyard.supervisor import (
    ProtocolError, Supervisor, SupervisorClient, load_config, receipt,
)


def _make_state_dir() -> Path:
    return Path(tempfile.mkdtemp(prefix="sy-exec-", dir="/tmp")).resolve()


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
    max_output_bytes: int | None = None,
    default_read_bytes: int | None = None,
) -> Path:
    lines = [
        "[supervisor]",
        f"state_dir = {json.dumps(str(state_dir))}",
        f"workers_config = {json.dumps(str(workers_cfg))}",
        "heartbeat_interval = 0.05",
    ]
    if max_output_bytes is not None:
        lines.append(f"max_output_bytes = {max_output_bytes}")
    if default_read_bytes is not None:
        lines.append(f"default_read_bytes = {default_read_bytes}")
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


def _make_worker_script(path: Path, body: str) -> Path:
    path.write_text(f"#!{sys.executable}\n{body}\n", encoding="utf-8")
    os.chmod(path, 0o755)
    return path


def test_successful_worker_execution_lifecycle(tmp_path: Path) -> None:
    """Real worker runs in its own session, confirms receipt, captures output, and releases workspace."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    worker_bin = _make_worker_script(
        tmp_path / "worker_ok.py",
        "import os, sys\n"
        "assert os.getsid(0) == os.getpid(), 'worker must run in its own session'\n"
        "print('hello stdout', flush=True)\n"
        "print('hello stderr', file=sys.stderr, flush=True)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            sub = client.submit("fake-agy", "w1", "say hello")
            assert sub["state"] == "running"
            job_id = sub["job_id"]

            res = client.wait(job_id, timeout_seconds=10.0)
            assert res["state"] == "succeeded"
            assert res["verified"] is False
            assert res["quarantined"] is False
            assert res["finalized"] is True
            assert "hello stdout" in res["output"]
            assert "hello stderr" in res["output"]
            assert res["launch_receipt"]["state"] == receipt.OK
            assert res["launch_receipt"]["durable"] is True
            assert res["launch_receipt"]["proves_identity"] is True
            assert res["launch_receipt"]["proves_execve"] is False
            assert res["execution_evidence"] == {"exit_code": 0, "pre_exec_refusal": False}

            # Workspace is released after terminal completion; second dispatch succeeds.
            sub2 = client.submit("fake-agy", "w1", "second task")
            res2 = client.wait(sub2["job_id"], timeout_seconds=10.0)
            assert res2["state"] == "succeeded"
            assert res2["quarantined"] is False
        finally:
            _stop_proc(proc, client)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_worker_failure_captures_output_and_releases_workspace(tmp_path: Path) -> None:
    """Non-zero worker exit records failed state, preserves output, and releases workspace."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    worker_bin = _make_worker_script(
        tmp_path / "worker_fail.py",
        "import sys\n"
        "print('diagnostic failure line', file=sys.stderr, flush=True)\n"
        "sys.exit(2)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            sub = client.submit("fake-agy", "w1", "fail please")
            res = client.wait(sub["job_id"], timeout_seconds=10.0)
            assert res["state"] == "failed"
            assert res["verified"] is False
            assert res["quarantined"] is False
            assert res["finalized"] is True
            assert "diagnostic failure line" in res["output"]
            assert res["execution_evidence"] == {"exit_code": 2, "pre_exec_refusal": False}
        finally:
            _stop_proc(proc, client)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_incremental_output_and_bounded_truncation_without_blocking(tmp_path: Path) -> None:
    """Incremental reads work while running, and OutputStore cap truncates without blocking worker."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    gate_file = tmp_path / "continue.gate"
    worker_bin = _make_worker_script(
        tmp_path / "worker_stream.py",
        "import pathlib, sys, time\n"
        "sys.stdout.write('chunk-1\\n')\n"
        "sys.stdout.flush()\n"
        f"gate = pathlib.Path({str(gate_file)!r})\n"
        "deadline = time.monotonic() + 10.0\n"
        "while not gate.exists() and time.monotonic() < deadline:\n"
        "    time.sleep(0.02)\n"
        "sys.stdout.write('X' * 200)\n"
        "sys.stdout.flush()\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(
        state_dir, workspace, workers_cfg, max_output_bytes=64, default_read_bytes=32
    )

    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            sub = client.submit("fake-agy", "w1", "stream")
            job_id = sub["job_id"]

            deadline = time.monotonic() + 5.0
            first = None
            while time.monotonic() < deadline:
                cur = client.result(job_id, offset=0)
                if "chunk-1\n" in cur["output_chunk"]:
                    first = cur
                    break
                time.sleep(0.02)
            assert first is not None
            assert first["finalized"] is False
            assert first["state"] == "running"

            gate_file.write_text("go", encoding="utf-8")
            res = client.wait(job_id, timeout_seconds=10.0)
            assert res["state"] == "succeeded"
            assert res["finalized"] is True
            assert res["truncated"] is True
            assert res["dropped_bytes"] > 0
            assert res["total_bytes"] == 64
        finally:
            _stop_proc(proc, client)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_conflicting_workspace_reservation_and_crash_recovery_no_replay(tmp_path: Path) -> None:
    """Active and quarantined workspaces reject conflicting submits; supervisor crash recovers to unknown without replay."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    counter_file = tmp_path / "launch_count.txt"
    worker_bin = _make_worker_script(
        tmp_path / "worker_long.py",
        "import pathlib, time\n"
        f"p = pathlib.Path({str(counter_file)!r})\n"
        "with p.open('a') as f:\n"
        "    f.write('1\\n')\n"
        "print('before crash', flush=True)\n"
        "time.sleep(30)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    worker_pid = None
    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        sub = client.submit("fake-agy", "w1", "hold workspace")
        job_id = sub["job_id"]

        # Conflicting submit while running must be rejected.
        with pytest.raises(ProtocolError) as exc_info:
            client.submit("fake-agy", "w1", "second conflicting job")
        assert exc_info.value.code == "workspace_busy"

        # Wait for output to land in OutputStore before crashing supervisor.
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            cur = client.result(job_id)
            if "before crash" in cur["output"]:
                break
            time.sleep(0.02)

        # SIGKILL supervisor (simulating crash window while worker is still running).
        proc.kill()
        proc.wait(timeout=5)

        proc2, client2 = _start_supervisor_proc(cfg_path, state_dir)
        try:
            res = client2.result(job_id)
            assert res["state"] == "unknown"
            assert res["quarantined"] is True
            assert res["worker_alive"] is True
            assert res["identity_verified"] is True
            assert res["finalized"] is False
            assert "before crash" in res["output"]
            assert len(counter_file.read_text().splitlines()) == 1

            # Quarantined workspace still rejects new dispatches.
            with pytest.raises(ProtocolError) as exc2:
                client2.submit("fake-agy", "w1", "should still be quarantined")
            assert exc2.value.code == "workspace_busy"

            # Read worker pid from DB to clean up child after test.
            with sqlite3.connect(state_dir / "dispatch.sqlite3") as db:
                row = db.execute("SELECT worker_pid FROM jobs WHERE job_id=?", (job_id,)).fetchone()
                worker_pid = row[0] if row else None
        finally:
            _stop_proc(proc2, client2)
    finally:
        if worker_pid:
            try:
                os.killpg(worker_pid, signal.SIGKILL)
            except OSError:
                pass
        shutil.rmtree(state_dir, ignore_errors=True)


def test_orphaned_descendant_keeps_quarantine_and_unfinalized_output(tmp_path: Path) -> None:
    """When worker exits while a descendant remains in its process group, state is orphaned and output unfinalized."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    desc_pid_file = tmp_path / "desc.pid"
    worker_bin = _make_worker_script(
        tmp_path / "worker_orphan.py",
        "import pathlib, subprocess, sys\n"
        "p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\n"
        f"pathlib.Path({str(desc_pid_file)!r}).write_text(str(p.pid))\n"
        "print('leader done', flush=True)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    desc_pid = None
    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            sub = client.submit("fake-agy", "w1", "spawn orphan")
            res = client.wait(sub["job_id"], timeout_seconds=10.0)
            assert res["state"] == "orphaned"
            assert res["quarantined"] is True
            assert res["finalized"] is False
            assert "leader done" in res["output"]
            desc_pid = int(desc_pid_file.read_text())

            with pytest.raises(ProtocolError) as exc_info:
                client.submit("fake-agy", "w1", "blocked by orphan")
            assert exc_info.value.code == "workspace_busy"
        finally:
            _stop_proc(proc, client)
    finally:
        if desc_pid:
            try:
                os.kill(desc_pid, signal.SIGKILL)
            except OSError:
                pass
        shutil.rmtree(state_dir, ignore_errors=True)


def test_missing_binary_and_unhealthy_journal_fail_closed(tmp_path: Path) -> None:
    """Missing worker binary fails closed without replay; unhealthy journal refuses submit."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    missing_bin = tmp_path / "does-not-exist-worker"
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", missing_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            sub = client.submit("fake-agy", "w1", "missing bin")
            res = client.wait(sub["job_id"], timeout_seconds=10.0)
            assert res["state"] == "failed"
            assert res["execution_evidence"] == {"exit_code": 78, "pre_exec_refusal": False}
            assert "worker could not be executed" in res["output"]
            assert res["quarantined"] is False
        finally:
            _stop_proc(proc, client)

        # Direct Supervisor check for unhealthy journal fail-closed.
        sup = Supervisor(load_config(cfg_path))
        try:
            with patch.object(sup.store, "create", side_effect=sqlite3.OperationalError("io error")):
                import asyncio
                with pytest.raises(ProtocolError) as exc2:
                    asyncio.run(sup._submit({"worker": "fake-agy", "workspace": "w1", "prompt": "hi"}))
                assert exc2.value.code == "journal_unavailable"
            assert sup.journal_healthy is False

            with pytest.raises(ProtocolError) as exc3:
                asyncio.run(sup._submit({"worker": "fake-agy", "workspace": "w1", "prompt": "hi2"}))
            assert exc3.value.code == "journal_unavailable"
        finally:
            sup.close()
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)
