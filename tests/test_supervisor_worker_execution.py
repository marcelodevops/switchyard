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
    OutputStorageError, ProtocolError, Supervisor, SupervisorClient, identity, load_config, receipt,
)
from switchyard.supervisor import server as server_module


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


def test_short_lived_worker_descendant_drain_is_not_orphaned(tmp_path: Path) -> None:
    """A helper child that exits within the drain grace does not make a clean worker orphaned."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    worker_bin = _make_worker_script(
        tmp_path / "worker_short_child.py",
        "import os, subprocess, sys\n"
        "assert os.environ.get('PWD') == os.getcwd(), (os.environ.get('PWD'), os.getcwd())\n"
        "subprocess.Popen(\n"
        "    [sys.executable, '-c', 'import time; time.sleep(0.3)'],\n"
        "    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,\n"
        ")\n"
        "print('leader done', flush=True)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            sub = client.submit("fake-agy", "w1", "short-lived helper")
            res = client.wait(sub["job_id"], timeout_seconds=10.0)
            assert res["state"] == "succeeded"
            assert res["quarantined"] is False
            assert res["finalized"] is True
            assert "leader done" in res["output"]
            assert res["execution_evidence"] == {"exit_code": 0, "pre_exec_refusal": False}
        finally:
            _stop_proc(proc, client)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_drain_check_is_nonblocking_and_deadline_bounded(monkeypatch) -> None:
    """Online drain checks record a deadline and return immediately for the periodic loop."""
    sup = Supervisor.__new__(Supervisor)
    sup._drain_deadlines = {}
    monkeypatch.setattr(server_module, "_group_exists", lambda pgid: True)
    monkeypatch.setattr(server_module, "ORPHAN_DRAIN_SECONDS", 0.05)

    started = time.monotonic()
    assert sup._drain_state("job-drain", "worker", 12345) == "pending"
    assert time.monotonic() - started < 0.05
    assert sup._drain_state("job-drain", "worker", 12345) == "pending"

    time.sleep(0.07)
    assert sup._drain_state("job-drain", "worker", 12345) == "expired"
    assert ("job-drain", "worker") not in sup._drain_deadlines

    monkeypatch.setattr(server_module, "_group_exists", lambda pgid: False)
    assert sup._drain_state("job-drain", "worker", 12345) == "drained"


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


def test_emoji_first_unicode_output_succeeds_cleanly(tmp_path: Path) -> None:
    """Output starting with a multi-byte UTF-8 character must not fail metadata inspection."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    worker_bin = _make_worker_script(
        tmp_path / "worker_emoji.py",
        "print('🚀 unicode-first-line', flush=True)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            sub = client.submit("fake-agy", "w1", "emoji")
            res = client.wait(sub["job_id"], timeout_seconds=10.0)
            assert res["state"] == "succeeded"
            assert res["finalized"] is True
            assert res["quarantined"] is False
            assert "🚀 unicode-first-line" in res["output"]
        finally:
            _stop_proc(proc, client)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_output_storage_error_during_launch_preserves_unknown_and_quarantine(tmp_path: Path) -> None:
    """OutputStorageError before receipt acceptance must not be overwritten by running transition."""
    import asyncio

    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    worker_bin = _make_worker_script(
        tmp_path / "worker_early_out.py",
        "import sys, time\n"
        "sys.stdout.write('early output\\n')\n"
        "sys.stdout.flush()\n"
        "time.sleep(2.0)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        sup = Supervisor(load_config(cfg_path))
        try:
            fixed_id = "11111111111111111111111111111111"
            (sup.output_store.output_dir / f"{fixed_id}.log").mkdir(parents=True)

            async def _run_case() -> str:
                from switchyard.supervisor import collector
                import uuid

                orig_await = sup._await_receipt

                async def _delayed_await(*args, **kwargs):
                    deadline = time.monotonic() + 2.0
                    while time.monotonic() < deadline:
                        rec = collector.read_collector_record(sup.output_store.output_dir, fixed_id)
                        if rec is not None and rec.get("status") == "storage_failed":
                            break
                        await asyncio.sleep(0.02)
                    return await orig_await(*args, **kwargs)

                with (
                    patch("switchyard.supervisor.server.uuid.uuid4", return_value=uuid.UUID(hex=fixed_id)),
                    patch.object(sup, "_await_receipt", side_effect=_delayed_await),
                ):
                    with pytest.raises(ProtocolError) as exc_info:
                        await sup._submit({"worker": "fake-agy", "workspace": "w1", "prompt": "hi"})
                    assert exc_info.value.code == "storage_unavailable"
                rows = sup.store.visible()
                assert len(rows) == 1
                return rows[0]["job_id"]

            job_id = asyncio.run(_run_case())
            res = sup._result({"job_id": job_id})
            assert res["state"] == "unknown"
            assert res["quarantined"] is True
            assert res["output_healthy"] is False
            assert res["output_incomplete"] is True
            assert res["degraded"] is True
            states = [h["state"] for h in res["history"]]
            assert "running" not in states
        finally:
            sup.close()
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_reader_timeout_without_eof_never_finalizes_output(tmp_path: Path) -> None:
    """If reader times out without confirmed EOF (e.g. escaped setsid writer), never finalize output."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    escaped_pid_file = tmp_path / "escaped.pid"
    worker_bin = _make_worker_script(
        tmp_path / "worker_setsid_writer.py",
        "import os, pathlib, subprocess, sys\n"
        "p = subprocess.Popen(\n"
        "    [sys.executable, '-c', 'import time; time.sleep(30)'],\n"
        "    start_new_session=True,\n"
        ")\n"
        f"pathlib.Path({str(escaped_pid_file)!r}).write_text(str(p.pid))\n"
        "print('leader exiting', flush=True)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    escaped_pid = None
    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            sub = client.submit("fake-agy", "w1", "escaped writer")
            res = client.wait(sub["job_id"], timeout_seconds=10.0)
            escaped_pid = int(escaped_pid_file.read_text())
            assert res["state"] == "unknown"
            assert res["finalized"] is False
            assert res["quarantined"] is True
            assert "leader exiting" in res["output"]
        finally:
            _stop_proc(proc, client)
    finally:
        if escaped_pid:
            try:
                os.kill(escaped_pid, signal.SIGKILL)
            except OSError:
                pass
        shutil.rmtree(state_dir, ignore_errors=True)


def test_large_stdin_and_output_do_not_block_event_loop(tmp_path: Path) -> None:
    """Large stdin delivery and large stdout output must keep supervisor ping responsive."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    worker_bin = _make_worker_script(
        tmp_path / "worker_stdio.py",
        "import sys, time\n"
        "time.sleep(0.2)\n"
        "data = sys.stdin.read()\n"
        "sys.stdout.write('ACK:' + str(len(data)) + '\\n')\n"
        "sys.stdout.write('Y' * (128 * 1024))\n"
        "sys.stdout.flush()\n",
    )
    workers_cfg = tmp_path / "workers.toml"
    workers_cfg.write_text(
        "\n".join([
            "[[workers]]",
            'name = "fake-codex"',
            'kind = "codex"',
            'capabilities = ["code"]',
            f"bin_path = {json.dumps(str(worker_bin))}",
            "timeout = 30",
        ]) + "\n",
        encoding="utf-8",
    )
    cfg_path = _write_supervisor_toml(
        state_dir, workspace, workers_cfg, max_output_bytes=256 * 1024, default_read_bytes=64 * 1024
    )

    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            large_prompt = "P" * (24 * 1024)
            sub = client.submit("fake-codex", "w1", large_prompt)
            t0 = time.monotonic()
            pong = client.ping(timeout=1.0)
            assert (time.monotonic() - t0) < 0.8
            assert pong["supervisor_generation"]

            res = client.wait(sub["job_id"], timeout_seconds=10.0)
            assert res["state"] == "succeeded"
            assert res["finalized"] is True
            assert f"ACK:{len(large_prompt)}" in res["output"]
        finally:
            _stop_proc(proc, client)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_unverified_environment_tag_blocks_running_transition(tmp_path: Path) -> None:
    """If observed environment tag cannot be verified, submit must reject and stay unknown/quarantined."""
    import asyncio

    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    worker_bin = _make_worker_script(
        tmp_path / "worker_tag.py",
        "import time\ntime.sleep(5)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        sup = Supervisor(load_config(cfg_path))
        try:
            with patch.object(identity, "environment_tag", return_value=None):
                with pytest.raises(ProtocolError) as exc_info:
                    asyncio.run(sup._submit({"worker": "fake-agy", "workspace": "w1", "prompt": "hi"}))
                assert exc_info.value.code == "identity_unverified"
            rows = sup.store.visible()
            assert len(rows) == 1
            res = sup._result({"job_id": rows[0]["job_id"]})
            assert res["state"] == "unknown"
            assert res["quarantined"] is True
            assert "running" not in [h["state"] for h in res["history"]]
        finally:
            sup.close()
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_supervisor_crash_preserves_collector_and_worker_output_capture(tmp_path: Path) -> None:
    """Collector and worker survive supervisor SIGKILL without EPIPE, capturing post-crash output."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    post_crash_gate = tmp_path / "post_crash.gate"
    done_marker = tmp_path / "worker.done"
    worker_bin = _make_worker_script(
        tmp_path / "worker_pipe_crash.py",
        "import pathlib, sys, time\n"
        "sys.stdout.write('pre-crash\\n')\n"
        "sys.stdout.flush()\n"
        f"gate = pathlib.Path({str(post_crash_gate)!r})\n"
        "deadline = time.monotonic() + 10.0\n"
        "while not gate.exists() and time.monotonic() < deadline:\n"
        "    time.sleep(0.02)\n"
        "sys.stdout.write('post-crash-captured\\n')\n"
        "sys.stdout.flush()\n"
        f"pathlib.Path({str(done_marker)!r}).write_text('done')\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        sub = client.submit("fake-agy", "w1", "crash-independent")
        job_id = sub["job_id"]

        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if "pre-crash" in client.result(job_id)["output"]:
                break
            time.sleep(0.02)

        # SIGKILL supervisor while worker and collector are running.
        proc.kill()
        proc.wait(timeout=5)

        # Signal worker to write post-crash output and exit cleanly.
        post_crash_gate.write_text("go", encoding="utf-8")
        deadline = time.monotonic() + 5.0
        while (not done_marker.exists() or done_marker.read_text() != "done") and time.monotonic() < deadline:
            time.sleep(0.02)
        assert done_marker.read_text() == "done"

        proc2, client2 = _start_supervisor_proc(cfg_path, state_dir)
        try:
            deadline = time.monotonic() + 5.0
            res = client2.result(job_id)
            while not res["finalized"] and time.monotonic() < deadline:
                time.sleep(0.02)
                res = client2.result(job_id)
            assert res["state"] == "unknown"
            assert res["quarantined"] is True
            assert res["finalized"] is True
            assert "pre-crash" in res["output"]
            assert "post-crash-captured" in res["output"]
        finally:
            _stop_proc(proc2, client2)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_combined_output_and_journal_failure_reports_effective_unknown_across_read_paths(tmp_path: Path) -> None:
    """Combined collector storage failure + SQLite failure must report state=unknown, state_persisted=False, last_durable_state=queued."""
    import asyncio
    import uuid
    from switchyard.supervisor import collector

    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    worker_bin = _make_worker_script(
        tmp_path / "worker_combo.py",
        "import sys, time\n"
        "sys.stdout.write('combo output\\n')\n"
        "sys.stdout.flush()\n"
        "time.sleep(2.0)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        sup = Supervisor(load_config(cfg_path))
        try:
            fixed_id = "22222222222222222222222222222222"
            (sup.output_store.output_dir / f"{fixed_id}.log").mkdir(parents=True)

            async def _run_case() -> str:
                orig_await = sup._await_receipt
                orig_transition = sup.store.transition

                async def _delayed_await(*args, **kwargs):
                    deadline = time.monotonic() + 2.0
                    while time.monotonic() < deadline:
                        rec = collector.read_collector_record(sup.output_store.output_dir, fixed_id)
                        if rec is not None and rec.get("status") == "storage_failed":
                            break
                        await asyncio.sleep(0.02)
                    return await orig_await(*args, **kwargs)

                def _fail_post_launch_transition(jid, state, *args, **kwargs):
                    if state != "queued":
                        raise sqlite3.OperationalError("journal io error")
                    return orig_transition(jid, state, *args, **kwargs)

                with (
                    patch("switchyard.supervisor.server.uuid.uuid4", return_value=uuid.UUID(hex=fixed_id)),
                    patch.object(sup.store, "transition", side_effect=_fail_post_launch_transition),
                    patch.object(sup, "_await_receipt", side_effect=_delayed_await),
                ):
                    with pytest.raises(ProtocolError) as exc_info:
                        await sup._submit({"worker": "fake-agy", "workspace": "w1", "prompt": "hi"})
                    assert exc_info.value.code == "journal_unavailable"

                rows = sup.store.visible()
                assert len(rows) == 1
                job_id = rows[0]["job_id"]

                res = sup._result({"job_id": job_id})
                listed = sup._list()
                waited = await sup._wait({"job_id": job_id, "timeout_seconds": 0.05})

                for view in (res, waited, listed["jobs"][0]):
                    assert view["state"] == "unknown"
                    assert view["state_persisted"] is False
                    assert view["last_durable_state"] == "queued"
                    assert view["quarantined"] is True

                assert res["journal_healthy"] is False
                assert res["output_healthy"] is False
                assert res["output_incomplete"] is True
                assert res["degraded"] is True
                assert listed["journal_healthy"] is False
                return job_id

            asyncio.run(_run_case())
        finally:
            sup.close()
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)
