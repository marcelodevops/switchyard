"""Deterministic regression tests for production supervisor child reaping."""
from __future__ import annotations

import asyncio
import os
from pathlib import Path
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time

import pytest

from switchyard.supervisor import ProtocolError, Supervisor, load_config, receipt
from switchyard.supervisor import server as server_module


def _make_state_dir() -> Path:
    path = Path(tempfile.mkdtemp(prefix="sy-reap-", dir="/tmp")).resolve()
    os.chmod(path, 0o700)
    return path


def _make_worker_script(path: Path, body: str) -> Path:
    path.write_text(f"#!{sys.executable}\n{body}\n", encoding="utf-8")
    os.chmod(path, 0o755)
    return path


def _write_workers_toml(path: Path, worker_bin: Path) -> Path:
    path.write_text(
        "[[workers]]\n"
        'name = "fake-agy"\n'
        'kind = "agy"\n'
        f'bin_path = "{str(worker_bin).replace(chr(92), chr(92) * 2)}"\n'
        'capabilities = ["code"]\n'
        "timeout = 30\n",
        encoding="utf-8",
    )
    return path


def _write_supervisor_toml(state_dir: Path, workspace: Path, workers_cfg: Path) -> Path:
    cfg = state_dir / "supervisor.toml"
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
        f'w1 = "{workspace}"\n',
        encoding="utf-8",
    )
    return cfg


def test_post_spawn_journal_failure_reaps_late_exiting_child_without_signal(
    tmp_path: Path, monkeypatch
) -> None:
    """When post-spawn journal write fails and termination is unverified, reap late-exiting child."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()

    gate = tmp_path / "exit.gate"
    worker_bin = _make_worker_script(
        tmp_path / "gated_worker.py",
        "import pathlib, time\n"
        f"gate = pathlib.Path({repr(str(gate))})\n"
        "while not gate.exists():\n"
        "    time.sleep(0.02)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)
    sup = Supervisor(load_config(cfg_path))

    real_popen = subprocess.Popen
    spawned_workers: list[subprocess.Popen] = []

    def recording_popen(*args, **kwargs):
        proc = real_popen(*args, **kwargs)
        cmd = args[0] if args else kwargs.get("args", [])
        if any("gated_worker" in str(part) for part in cmd):
            spawned_workers.append(proc)
        return proc

    signals_sent: list[int] = []

    def unverified_no_signal(pgid: int, **_kw) -> bool:
        signals_sent.append(pgid)
        return False

    monkeypatch.setattr(server_module.subprocess, "Popen", recording_popen)
    monkeypatch.setattr(server_module, "_terminate_group", unverified_no_signal)

    real_transition = sup.store.transition

    def failing_running(job_id, state, *args, **kwargs):
        if state == "running":
            raise sqlite3.OperationalError("disk I/O error")
        return real_transition(job_id, state, *args, **kwargs)

    monkeypatch.setattr(sup.store, "transition", failing_running)

    async def scenario() -> None:
        with pytest.raises(ProtocolError) as excinfo:
            await sup._submit({"worker": "fake-agy", "workspace": "w1", "prompt": "late exit"})
        assert excinfo.value.code == "journal_unavailable"
        assert "termination could not be established" in excinfo.value.message
        assert len(signals_sent) == 1
        assert len(spawned_workers) == 1
        proc = spawned_workers[0]

        rows = sup.store.visible()
        assert len(rows) == 1
        job_id = rows[0]["job_id"]
        assert rows[0]["state"] == "queued"
        assert sup._result({"job_id": job_id})["state"] == "unknown"
        assert job_id in sup._holders(workspace)
        assert proc.poll() is None
        assert job_id in sup._monitor_tasks

        # Let the child exit only after cleanup returns; no signal and no new submission.
        gate.write_text("exit-now", encoding="utf-8")
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if not server_module._group_exists(proc.pid) and job_id not in sup._monitor_tasks:
                break
            await asyncio.sleep(0.02)
        assert proc.returncode == 0
        assert server_module._group_exists(proc.pid) is False
        assert job_id not in sup._monitor_tasks
        assert job_id in sup._holders(workspace)

    try:
        asyncio.run(scenario())
    finally:
        for proc in spawned_workers:
            if proc.poll() is None:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.wait(timeout=2)
                except OSError:
                    pass
        sup.close()
        shutil.rmtree(state_dir, ignore_errors=True)


def test_abandoned_launch_with_unverified_identity_reaps_late_exiting_child_without_signal(
    tmp_path: Path, monkeypatch
) -> None:
    """Abandoned launch with unverified identity sends no signal and reaps late-exiting child."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()

    gate = tmp_path / "exit.gate"
    worker_bin = _make_worker_script(
        tmp_path / "gated_worker.py",
        "import pathlib, time\n"
        f"gate = pathlib.Path({repr(str(gate))})\n"
        "while not gate.exists():\n"
        "    time.sleep(0.02)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)
    sup = Supervisor(load_config(cfg_path))

    real_popen = subprocess.Popen
    spawned_workers: list[subprocess.Popen] = []

    def recording_popen(*args, **kwargs):
        proc = real_popen(*args, **kwargs)
        cmd = args[0] if args else kwargs.get("args", [])
        if any("gated_worker" in str(part) for part in cmd):
            spawned_workers.append(proc)
        return proc

    async def rejected_receipt(*_args, **_kwargs):
        return receipt.Verdict(receipt.MISSING, "injected missing receipt", None)

    real_killpg = os.killpg

    def forbidden_killpg(pgid: int, sig: int):
        if sig != 0:
            raise AssertionError("unverified process must never be signalled")
        return real_killpg(pgid, sig)

    monkeypatch.setattr(server_module.subprocess, "Popen", recording_popen)
    monkeypatch.setattr(sup, "_await_receipt", rejected_receipt)
    monkeypatch.setattr(server_module.identity, "capture", lambda *_a, **_kw: None)
    monkeypatch.setattr(server_module.os, "killpg", forbidden_killpg)

    async def scenario() -> None:
        with pytest.raises(ProtocolError) as excinfo:
            await sup._submit({"worker": "fake-agy", "workspace": "w1", "prompt": "abandon late"})
        assert excinfo.value.code == "launch_unverified"
        assert "so no signal was sent" in excinfo.value.message
        assert len(spawned_workers) == 1
        proc = spawned_workers[0]

        rows = sup.store.visible()
        job_id = rows[0]["job_id"]
        assert rows[0]["state"] == "unknown"
        assert job_id in sup._holders(workspace)
        assert proc.poll() is None
        assert job_id in sup._monitor_tasks

        gate.write_text("exit-now", encoding="utf-8")
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if not server_module._group_exists(proc.pid) and job_id not in sup._monitor_tasks:
                break
            await asyncio.sleep(0.02)
        assert proc.returncode == 0
        assert server_module._group_exists(proc.pid) is False
        assert job_id not in sup._monitor_tasks
        assert job_id in sup._holders(workspace)

    try:
        asyncio.run(scenario())
    finally:
        for proc in spawned_workers:
            if proc.poll() is None:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.wait(timeout=2)
                except OSError:
                    pass
        sup.close()
        shutil.rmtree(state_dir, ignore_errors=True)


def test_identity_unverified_with_confirmed_receipt_reaps_late_exiting_child_without_signal(
    tmp_path: Path, monkeypatch
) -> None:
    """When receipt passes but live identity fails, send no signal, keep quarantine, and reap late exit."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()

    gate = tmp_path / "exit.gate"
    worker_bin = _make_worker_script(
        tmp_path / "gated_worker.py",
        "import pathlib, time\n"
        f"gate = pathlib.Path({repr(str(gate))})\n"
        "while not gate.exists():\n"
        "    time.sleep(0.02)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)
    sup = Supervisor(load_config(cfg_path))

    real_popen = subprocess.Popen
    spawned_workers: list[subprocess.Popen] = []

    def recording_popen(*args, **kwargs):
        proc = real_popen(*args, **kwargs)
        cmd = args[0] if args else kwargs.get("args", [])
        if any("gated_worker" in str(part) for part in cmd):
            spawned_workers.append(proc)
        return proc

    real_killpg = os.killpg

    def forbidden_killpg(pgid: int, sig: int):
        if sig != 0:
            raise AssertionError("unverified process must never be signalled")
        return real_killpg(pgid, sig)

    async def fail_live_identity(_ident) -> bool:
        return False

    monkeypatch.setattr(server_module.subprocess, "Popen", recording_popen)
    monkeypatch.setattr(server_module, "_verify_live_identity", fail_live_identity)
    monkeypatch.setattr(server_module.os, "killpg", forbidden_killpg)

    async def scenario() -> None:
        with pytest.raises(ProtocolError) as excinfo:
            await sup._submit({"worker": "fake-agy", "workspace": "w1", "prompt": "identity unverified"})
        assert excinfo.value.code == "identity_unverified"
        assert len(spawned_workers) == 1
        proc = spawned_workers[0]

        rows = sup.store.visible()
        job_id = rows[0]["job_id"]
        assert rows[0]["state"] == "unknown"
        assert job_id in sup._holders(workspace)
        assert proc.poll() is None
        assert job_id in sup._monitor_tasks

        # Let the child exit only after _submit() returns the error; no signal or new submit.
        gate.write_text("exit-now", encoding="utf-8")
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if not server_module._group_exists(proc.pid) and job_id not in sup._monitor_tasks:
                break
            await asyncio.sleep(0.02)
        assert proc.returncode == 0
        assert server_module._group_exists(proc.pid) is False
        assert job_id not in sup._monitor_tasks
        assert job_id in sup._holders(workspace)

    try:
        asyncio.run(scenario())
    finally:
        for proc in spawned_workers:
            if proc.poll() is None:
                try:
                    real_killpg(proc.pid, signal.SIGKILL)
                    proc.wait(timeout=2)
                except OSError:
                    pass
        sup.close()
        shutil.rmtree(state_dir, ignore_errors=True)
