"""Real subprocess integration tests for P1.6c.2 production output collector."""
from __future__ import annotations

import asyncio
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
import uuid

import pytest

from switchyard.supervisor import (
    OutputStore,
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
            raw_expected = b"start-\xf0\x9f\x9a\x80-\xff\xfe-end"
            assert res["invalid_utf8_bytes"] == 2
            assert res["total_bytes"] == len(raw_expected) - 2
            assert res["total_bytes"] + res["dropped_bytes"] + res["invalid_utf8_bytes"] == len(raw_expected)
            assert res["output"] == "start-🚀--end"
        finally:
            _stop_proc(proc, client)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_collector_readiness_publication_window_and_fsync_failure(tmp_path: Path) -> None:
    """Unconfirmed readiness records (no .commit / failed fsync) never launch a worker."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    worker_ran = tmp_path / "worker_should_not_run.txt"
    worker_bin = _make_worker_script(
        tmp_path / "worker_never.py",
        f"import pathlib\npathlib.Path({str(worker_ran)!r}).write_text('ran')\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        # 1. Deterministic publication-window check: record exists after replace,
        #    but without .commit marker read_collector_record(..., require_confirmed=True) rejects it.
        log_dir = tmp_path / "logs_window"
        log_dir.mkdir(mode=0o700)
        unconfirmed_id = "44444444444444444444444444444444"
        collector._write_durably(
            collector.collector_record_path(log_dir, unconfirmed_id),
            json.dumps({
                "job_id": unconfirmed_id,
                "collector_pid": os.getpid(),
                "collector_start_token": "tok",
                "status": "ready",
            }).encode("utf-8"),
        )
        assert collector.read_collector_record(log_dir, unconfirmed_id, require_confirmed=True) is None
        assert collector.read_collector_record(log_dir, unconfirmed_id, require_confirmed=False) is not None

        # 2. Real collector subprocess with injected _fsync_dir failure:
        #    collector fails before writing .commit, supervisor refuses to launch worker.
        sup = Supervisor(load_config(cfg_path))
        try:
            wrapper_py = tmp_path / "fail_fsync_collector.py"
            wrapper_py.write_text(
                "import sys\n"
                "from switchyard.supervisor import collector\n"
                "def _boom(_path):\n"
                "    raise OSError('injected dir fsync failure')\n"
                "collector._fsync_dir = _boom\n"
                "raise SystemExit(collector.main(sys.argv[1:]))\n",
                encoding="utf-8",
            )
            orig_argv = collector.collector_argv

            def _wrapped_argv(ld: Path, jid: str, mb: int) -> list[str]:
                return [sys.executable, str(wrapper_py), "--log-dir", str(ld), "--job-id", jid, "--max-bytes", str(mb)]

            fixed_id = "55555555555555555555555555555555"

            async def _run_case() -> dict:
                with (
                    patch("switchyard.supervisor.server.uuid.uuid4", return_value=uuid.UUID(hex=fixed_id)),
                    patch.object(collector, "collector_argv", side_effect=_wrapped_argv),
                ):
                    with pytest.raises(ProtocolError) as exc_info:
                        await sup._submit({"worker": "fake-agy", "workspace": "w1", "prompt": "hi"})
                    assert exc_info.value.code == "collector_failed"
                return sup._result({"job_id": fixed_id})

            res = asyncio.run(_run_case())
            assert not worker_ran.exists()
            assert not collector.collector_commit_path(sup.output_store.output_dir, fixed_id).exists()
            assert res["state"] == "unknown"
            assert res["quarantined"] is True
            assert res["collector"]["ready"] is False
        finally:
            sup.close()
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_strict_utf8_spool_carry_conservation_and_backward_compat(tmp_path: Path) -> None:
    """Promoted strict UTF-8 mode preserves bounded carry, aligned caps, conservation, and legacy meta."""
    log_dir = tmp_path / "logs"
    store = OutputStore(log_dir, max_job_bytes=6, default_read_bytes=64, max_read_bytes=128, strict_utf8=True)
    emoji = "🚀".encode("utf-8")  # 4 bytes

    # Split 4-byte character + invalid orphan bytes across appends; carry stays <= 3 bytes.
    r1 = store.append("strict-1", b"a" + emoji[:2])
    assert r1.written_bytes == 1
    assert len(store._carries.get("strict-1", b"")) == 2

    # Malformed continuation stream does not grow carry and counts invalid_utf8_bytes.
    r2 = store.append("strict-1", b" \x80\xff" + b"b" + emoji[:1])
    assert len(store._carries.get("strict-1", b"")) <= 3
    assert r2.invalid_utf8_bytes == 4  # emoji[:2] rejected on ' ' (2) + \x80 (1) + \xff (1)

    # Exceed character-aligned cap (6 bytes max): "a b" (3) + "🚀" (4) > 6 -> cap at "a b" (3), drop "🚀cd".
    r3 = store.append("strict-1", emoji[1:] + b"cd")
    assert r3.truncated is True
    assert r3.total_bytes == 3
    assert r3.dropped_bytes == 6

    # Trailing incomplete byte at finalize moves into invalid_utf8_bytes (byte conservation).
    store.append("strict-2", b"hi" + emoji[:3])
    assert len(store._carries.get("strict-2", b"")) == 3
    store.finalize("strict-2")
    assert "strict-2" not in store._carries
    meta2 = store.metadata("strict-2")
    assert meta2["total_bytes"] == 2
    assert meta2["invalid_utf8_bytes"] == 3
    assert meta2["dropped_bytes"] == 0
    assert meta2["total_bytes"] + meta2["dropped_bytes"] + meta2["invalid_utf8_bytes"] == 5

    # Backward compatibility: legacy .meta.json without invalid_utf8_bytes reads cleanly.
    legacy_meta = log_dir / "legacy-1.meta.json"
    legacy_meta.write_text(json.dumps({"truncated": False, "dropped_bytes": 0, "finalized": True}), encoding="utf-8")
    os.chmod(legacy_meta, 0o600)
    (log_dir / "legacy-1.log").write_text("hello", encoding="utf-8")
    os.chmod(log_dir / "legacy-1.log", 0o600)
    chunk = store.read("legacy-1")
    assert chunk.text == "hello"
    assert chunk.invalid_utf8_bytes == 0
    assert chunk.finalized is True


def test_collector_death_while_worker_active_is_detected_and_quarantined(tmp_path: Path) -> None:
    """Killing the collector while its worker is active exposes dead collector, incomplete output, and quarantine."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    worker_bin = _make_worker_script(
        tmp_path / "worker_active.py",
        "import sys, time\n"
        "sys.stdout.write('before-kill\\n')\n"
        "sys.stdout.flush()\n"
        "time.sleep(0.8)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            sub = client.submit("fake-agy", "w1", "long run", idempotency_key="coll-death-1")
            job_id = sub["job_id"]

            # Wait until collector is live and ready.
            deadline = time.monotonic() + 5.0
            live_res = None
            while time.monotonic() < deadline:
                live_res = client.result(job_id)
                if live_res["state"] == "running" and live_res["collector"]["alive"] is True:
                    break
                time.sleep(0.02)
            assert live_res is not None
            assert live_res["collector"]["alive"] is True
            assert live_res["collector"]["ready"] is True
            assert live_res["collector"]["historical_state"] == "ready"
            c_pid = live_res["collector"]["pid"]
            assert isinstance(c_pid, int) and c_pid > 0

            # SIGKILL the collector while the worker is still active.
            os.kill(c_pid, signal.SIGKILL)

            # Wait for monitor to detect collector death while worker is active (or after).
            deadline = time.monotonic() + 5.0
            dead_res = None
            while time.monotonic() < deadline:
                dead_res = client.result(job_id)
                if dead_res["collector"]["alive"] is False and dead_res["state"] == "unknown":
                    break
                time.sleep(0.03)
            assert dead_res is not None
            assert dead_res["collector"]["alive"] is False
            assert dead_res["collector"]["ready"] is False
            assert dead_res["collector"]["state"] == "dead"
            assert dead_res["collector"]["historical_state"] == "ready"
            assert dead_res["output_incomplete"] is True
            assert dead_res["output_healthy"] is False
            assert dead_res["degraded"] is True
            assert dead_res["quarantined"] is True

            # Even after worker exits 0, job stays unknown & quarantined, and replay never re-runs it.
            final_res = client.wait(job_id, timeout_seconds=5.0)
            assert final_res["state"] == "unknown"
            assert final_res["quarantined"] is True
            assert final_res["collector"]["ready"] is False
            replay = client.submit("fake-agy", "w1", "long run", idempotency_key="coll-death-1")
            assert replay["job_id"] == job_id
            assert replay["replayed"] is True
        finally:
            _stop_proc(proc, client)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_journal_unhealthy_during_collector_readiness_never_spawns_worker(tmp_path: Path) -> None:
    """If journal_healthy becomes False during _await_collector_ready(), worker is never spawned."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    worker_ran = tmp_path / "worker_should_not_spawn.txt"
    worker_bin = _make_worker_script(
        tmp_path / "worker_never_spawn.py",
        f"import pathlib\npathlib.Path({str(worker_ran)!r}).write_text('spawned')\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        sup = Supervisor(load_config(cfg_path))
        try:
            fixed_id = "66666666666666666666666666666666"
            orig_await_ready = sup._await_collector_ready
            orig_popen = subprocess.Popen
            popen_cmds: list[list[str]] = []

            async def _unhealthy_during_ready(*args, **kwargs):
                res = await orig_await_ready(*args, **kwargs)
                sup.journal_healthy = False
                return res

            def _tracking_popen(cmd, *args, **kwargs):
                popen_cmds.append(list(cmd))
                return orig_popen(cmd, *args, **kwargs)

            async def _run_case() -> dict:
                with (
                    patch("switchyard.supervisor.server.uuid.uuid4", return_value=uuid.UUID(hex=fixed_id)),
                    patch.object(sup, "_await_collector_ready", side_effect=_unhealthy_during_ready),
                    patch("switchyard.supervisor.server.subprocess.Popen", side_effect=_tracking_popen),
                ):
                    with pytest.raises(ProtocolError) as exc_info:
                        await sup._submit({"worker": "fake-agy", "workspace": "w1", "prompt": "hi"})
                    assert exc_info.value.code == "journal_unavailable"
                return sup._result({"job_id": fixed_id})

            res = asyncio.run(_run_case())
            # Only the collector Popen ran (plus optional ps for identity); worker launcher was never spawned.
            non_ps_cmds = [cmd for cmd in popen_cmds if cmd and cmd[0] != "ps"]
            assert len(non_ps_cmds) == 1
            assert "switchyard.supervisor.collector" in non_ps_cmds[0]
            assert not any("launch.py" in part or str(worker_bin) in part for cmd in popen_cmds for part in cmd)
            assert not worker_ran.exists()
            assert res["state"] == "unknown"
            assert res["state_persisted"] is False
            assert res["quarantined"] is True
            assert res["journal_healthy"] is False
            # Collector closed out cleanly on write_fd EOF and preserved diagnostic evidence.
            c_rec = collector.read_collector_record(sup.output_store.output_dir, fixed_id)
            assert c_rec is not None
            assert c_rec["status"] == "exited_ok"
            assert res["finalized"] is True
        finally:
            sup.close()
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_collector_identity_persistence_failure_never_spawns_worker(tmp_path: Path) -> None:
    """If persisting collector identity fails before spawn, worker is never launched and pipe closes safely."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    worker_ran = tmp_path / "worker_should_not_spawn_persist.txt"
    worker_bin = _make_worker_script(
        tmp_path / "worker_never_spawn_persist.py",
        f"import pathlib\npathlib.Path({str(worker_ran)!r}).write_text('spawned')\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        sup = Supervisor(load_config(cfg_path))
        try:
            fixed_id = "77777777777777777777777777777777"
            orig_popen = subprocess.Popen
            popen_cmds: list[list[str]] = []

            def _tracking_popen(cmd, *args, **kwargs):
                popen_cmds.append(list(cmd))
                return orig_popen(cmd, *args, **kwargs)

            async def _run_case() -> dict:
                with (
                    patch("switchyard.supervisor.server.uuid.uuid4", return_value=uuid.UUID(hex=fixed_id)),
                    patch.object(sup.store, "transition", side_effect=sqlite3.OperationalError("persist failed")),
                    patch("switchyard.supervisor.server.subprocess.Popen", side_effect=_tracking_popen),
                ):
                    with pytest.raises(ProtocolError) as exc_info:
                        await sup._submit({"worker": "fake-agy", "workspace": "w1", "prompt": "hi"})
                    assert exc_info.value.code == "journal_unavailable"
                return sup._result({"job_id": fixed_id})

            res = asyncio.run(_run_case())
            non_ps_cmds = [cmd for cmd in popen_cmds if cmd and cmd[0] != "ps"]
            assert len(non_ps_cmds) == 1
            assert "switchyard.supervisor.collector" in non_ps_cmds[0]
            assert not any("launch.py" in part or str(worker_bin) in part for cmd in popen_cmds for part in cmd)
            assert not worker_ran.exists()
            assert res["state"] == "unknown"
            assert res["state_persisted"] is False
            assert res["quarantined"] is True
            assert res["journal_healthy"] is False
            c_rec = collector.read_collector_record(sup.output_store.output_dir, fixed_id)
            assert c_rec is not None
            assert c_rec["status"] == "exited_ok"
        finally:
            sup.close()
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)
