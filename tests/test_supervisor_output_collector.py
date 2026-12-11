"""Real subprocess integration tests for P1.6c.2 production output collector."""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch
import uuid

import pytest

from switchyard.supervisor import (
    ProtocolError,
    Supervisor,
    SupervisorClient,
    collector,
    load_config,
)


def _make_state_dir() -> Path:
    return Path(tempfile.mkdtemp(prefix="sy-coll-", dir="/tmp")).resolve()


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
    max_output_bytes: int | None = None,
) -> Path:
    lines = [
        "[supervisor]",
        f"state_dir = {json.dumps(str(state_dir))}",
        f"workers_config = {json.dumps(str(workers_cfg))}",
        "heartbeat_interval = 0.05",
    ]
    if max_output_bytes is not None:
        lines.append(f"max_output_bytes = {max_output_bytes}")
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


def test_collector_survives_supervisor_sigkill_and_preserves_idempotency(tmp_path: Path) -> None:
    """Collector and worker survive supervisor SIGKILL, capture downtime output, and preserve idempotency."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    gate_file = tmp_path / "resume.gate"
    done_file = tmp_path / "worker.done"
    launch_count = tmp_path / "launches.txt"
    worker_bin = _make_worker_script(
        tmp_path / "worker_downtime.py",
        "import pathlib, sys, time\n"
        f"with pathlib.Path({str(launch_count)!r}).open('a') as f:\n"
        "    f.write('1\\n')\n"
        "sys.stdout.write('before-kill\\n')\n"
        "sys.stdout.flush()\n"
        f"gate = pathlib.Path({str(gate_file)!r})\n"
        "deadline = time.monotonic() + 10.0\n"
        "while not gate.exists() and time.monotonic() < deadline:\n"
        "    time.sleep(0.02)\n"
        "sys.stdout.write('during-downtime\\n')\n"
        "sys.stdout.flush()\n"
        "sys.stderr.write('after-downtime-stderr\\n')\n"
        "sys.stderr.flush()\n"
        f"pathlib.Path({str(done_file)!r}).write_text('done')\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        proc1, client1 = _start_supervisor_proc(cfg_path, state_dir)
        sub = client1.submit("fake-agy", "w1", "downtime capture", idempotency_key="crash-cap-1")
        job_id = sub["job_id"]
        assert sub["collector_pid"] > 0

        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            cur = client1.result(job_id)
            if "before-kill" in cur["output"]:
                assert cur["collector"]["pid"] == sub["collector_pid"]
                assert cur["collector"]["start_token"]
                assert cur["collector"]["state"] == "ready"
                break
            time.sleep(0.02)

        # SIGKILL supervisor while worker & collector are running.
        proc1.kill()
        proc1.wait(timeout=5)

        # Let worker emit output while supervisor is completely dead.
        gate_file.write_text("go", encoding="utf-8")
        deadline = time.monotonic() + 5.0
        while (not done_file.exists() or done_file.read_text() != "done") and time.monotonic() < deadline:
            time.sleep(0.02)
        assert done_file.read_text() == "done"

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
            assert "before-kill" in res["output"]
            assert "during-downtime" in res["output"]
            assert "after-downtime-stderr" in res["output"]

            # Duplicate submission after restart returns original job without replaying.
            replay = client2.submit("fake-agy", "w1", "downtime capture", idempotency_key="crash-cap-1")
            assert replay["created"] is False
            assert replay["replayed"] is True
            assert replay["job_id"] == job_id
            assert len(launch_count.read_text().splitlines()) == 1
        finally:
            _stop_proc(proc2, client2)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_collector_exceeding_cap_drains_cleanly_and_reports_truncation(tmp_path: Path) -> None:
    """Collector continues draining 512 KiB past a 64-byte cap so worker never blocks."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    worker_bin = _make_worker_script(
        tmp_path / "worker_big.py",
        "import sys\n"
        "sys.stdout.write('A' * (512 * 1024))\n"
        "sys.stdout.flush()\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg, max_output_bytes=64)

    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            sub = client.submit("fake-agy", "w1", "big output")
            res = client.wait(sub["job_id"], timeout_seconds=15.0)
            assert res["state"] == "succeeded"
            assert res["finalized"] is True
            assert res["truncated"] is True
            assert res["total_bytes"] == 64
            assert res["dropped_bytes"] == (512 * 1024) - 64
            assert res["quarantined"] is False
        finally:
            _stop_proc(proc, client)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_collector_startup_failure_never_launches_worker(tmp_path: Path) -> None:
    """If collector fails readiness handshake, worker is never launched and quarantine is preserved."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    worker_marker = tmp_path / "worker.ran"
    worker_bin = _make_worker_script(
        tmp_path / "worker_never.py",
        f"import pathlib; pathlib.Path({str(worker_marker)!r}).write_text('ran')\n",
    )
    failing_collector = _make_worker_script(
        tmp_path / "bad_collector.py",
        "import sys; sys.exit(3)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        sup = Supervisor(load_config(cfg_path))
        try:
            with patch.object(collector, "collector_argv", return_value=[str(failing_collector)]):
                with pytest.raises(ProtocolError) as exc_info:
                    asyncio.run(sup._submit({"worker": "fake-agy", "workspace": "w1", "prompt": "hi"}))
                assert exc_info.value.code == "collector_failed"
            assert not worker_marker.exists()
            rows = sup.store.visible()
            assert len(rows) == 1
            res = sup._result({"job_id": rows[0]["job_id"]})
            assert res["state"] == "unknown"
            assert res["quarantined"] is True
            assert res["output_healthy"] is False
            assert res["output_incomplete"] is True
        finally:
            sup.close()
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_collector_storage_failure_drains_worker_and_exposes_incomplete_output(tmp_path: Path) -> None:
    """On OutputStorageError, collector keeps draining pipe to EOF, skips finalize, and preserves quarantine."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    worker_done = tmp_path / "worker_drained.txt"
    worker_bin = _make_worker_script(
        tmp_path / "worker_drain.py",
        "import pathlib, sys\n"
        "sys.stdout.write('B' * (128 * 1024))\n"
        "sys.stdout.flush()\n"
        f"pathlib.Path({str(worker_done)!r}).write_text('drained')\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        sup = Supervisor(load_config(cfg_path))
        try:
            fixed_id = "33333333333333333333333333333333"
            (sup.output_store.output_dir / f"{fixed_id}.log").mkdir(parents=True)

            async def _run_case() -> dict:
                with patch("switchyard.supervisor.server.uuid.uuid4", return_value=uuid.UUID(hex=fixed_id)):
                    try:
                        await sup._submit({"worker": "fake-agy", "workspace": "w1", "prompt": "hi"})
                    except ProtocolError as exc:
                        assert exc.code == "storage_unavailable"
                return await sup._wait({"job_id": fixed_id, "timeout_seconds": 5.0})

            res = asyncio.run(_run_case())
            assert worker_done.read_text() == "drained"
            assert res["state"] == "unknown"
            assert res["quarantined"] is True
            assert res["finalized"] is False
            assert res["output_healthy"] is False
            assert res["output_incomplete"] is True
            assert res["degraded"] is True
        finally:
            sup.close()
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_collector_handles_malformed_and_split_utf8_boundaries(tmp_path: Path) -> None:
    """Split multi-byte UTF-8 and malformed byte sequences are handled safely with exact byte accounting."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    worker_bin = _make_worker_script(
        tmp_path / "worker_utf8.py",
        "import os, time\n"
        "os.write(1, b'start-')\n"
        "os.write(1, b'\\xf0\\x9f')\n"
        "time.sleep(0.05)\n"
        "os.write(1, b'\\x9a\\x80-\\xff\\xfe-end')\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            sub = client.submit("fake-agy", "w1", "utf8 bytes")
            res = client.wait(sub["job_id"], timeout_seconds=10.0)
            assert res["state"] == "succeeded"
            assert res["finalized"] is True
            assert res["total_bytes"] == len(b"start-\xf0\x9f\x9a\x80-\xff\xfe-end")
            assert "start-🚀-" in res["output"]
            assert "-end" in res["output"]
        finally:
            _stop_proc(proc, client)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)
