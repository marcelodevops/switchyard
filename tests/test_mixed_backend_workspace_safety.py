"""Integration tests for mixed-backend workspace safety (P2.2b)."""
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
from unittest.mock import AsyncMock, patch

import pytest

from switchyard.agy_worker import AgyWorker
from switchyard.dispatch_tools import DispatchBridge, main as dispatch_main
from switchyard.models import Result
from switchyard.reconcile_cli import main as reconcile_cli_main
from switchyard.registry import WorkerRegistry
from switchyard.supervisor import SupervisorClient, SupervisorConfig, load_config
from switchyard.supervisor.client import SupervisorUnavailable
from switchyard.supervisor.protocol import ProtocolError
from switchyard.workspace_lock import WorkspaceLockError, WorkspaceLockStore


def _make_state_dir() -> Path:
    """Keep Unix domain socket paths short enough for macOS sun_path limits."""
    path = Path(tempfile.mkdtemp(prefix="sw_mb_", dir="/tmp")).resolve()
    os.chmod(path, 0o700)
    return path


def _write_worker_script(path: Path, *, gate: Path | None = None, runs: Path | None = None) -> Path:
    gate_line = f'gate = {repr(str(gate))}\n' if gate is not None else "gate = None\n"
    runs_line = f'runs = {repr(str(runs))}\n' if runs is not None else "runs = None\n"
    path.write_text(
        f"#!{sys.executable}\n"
        "import json, pathlib, sys, time\n"
        "_ = sys.stdin.read()\n"
        f"{gate_line}"
        f"{runs_line}"
        "if runs:\n"
        "    with open(runs, 'a', encoding='utf-8') as f:\n"
        "        f.write('1\\n')\n"
        "if gate:\n"
        "    while not pathlib.Path(gate).exists():\n"
        "        time.sleep(0.02)\n"
        "print(json.dumps({'result': 'supervisor-done'}))\n",
        encoding="utf-8",
    )
    os.chmod(path, 0o755)
    return path


def _write_workers_toml(path: Path, script: Path) -> Path:
    path.write_text(
        "[[workers]]\n"
        'name = "fake-agy"\n'
        'kind = "agy"\n'
        f'bin_path = "{str(script).replace(chr(92), chr(92) * 2)}"\n'
        'capabilities = ["code"]\n'
        "timeout = 10\n",
        encoding="utf-8",
    )
    return path


def _write_supervisor_cfg(
    state_dir: Path,
    workers_toml: Path,
    workspaces: dict[str, Path],
) -> SupervisorConfig:
    cfg_path = state_dir / "supervisor.toml"
    ws_lines = "\n".join(f'{k} = "{v}"' for k, v in workspaces.items())
    cfg_path.write_text(
        "[supervisor]\n"
        f'state_dir = "{state_dir}"\n'
        f'state_db = "{state_dir / "sup.sqlite3"}"\n'
        f'socket = "{state_dir / "supervisor.sock"}"\n'
        f'workers_config = "{workers_toml}"\n'
        "heartbeat_interval = 0.05\n"
        "max_jobs = 16\n"
        "\n"
        "[workspaces]\n"
        f"{ws_lines}\n",
        encoding="utf-8",
    )
    return load_config(cfg_path)


def _start_supervisor(cfg: SupervisorConfig) -> tuple[subprocess.Popen[str], SupervisorClient]:
    cfg_path = cfg.state_dir / "supervisor.toml"
    proc = subprocess.Popen(
        [sys.executable, "-m", "switchyard.supervisor.server", "run", "--config", str(cfg_path)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    client = SupervisorClient(cfg.socket_path, cfg.state_dir)
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            out, err = proc.communicate(timeout=2)
            raise RuntimeError(f"supervisor exited early ({proc.returncode}): {out}\n{err}")
        try:
            client.ping()
            return proc, client
        except SupervisorUnavailable:
            time.sleep(0.05)
    proc.kill()
    raise TimeoutError("supervisor failed to become ready")


def _stop_proc(proc: subprocess.Popen[str], client: SupervisorClient | None = None) -> None:
    if client is not None and proc.poll() is None:
        try:
            client.stop()
        except Exception:
            pass
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


@pytest.mark.asyncio
async def test_legacy_dispatch_rejected_when_supervisor_owns_workspace(tmp_path: Path) -> None:
    """Legacy DispatchBridge with a separate DB cannot dispatch into a supervisor-owned workspace."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    symlink_ws = tmp_path / "ws_link"
    symlink_ws.symlink_to(workspace)

    gate = tmp_path / "gate"
    script = _write_worker_script(tmp_path / "worker.py", gate=gate)
    workers_toml = _write_workers_toml(tmp_path / "workers.toml", script)
    cfg = _write_supervisor_cfg(state_dir, workers_toml, {"w1": workspace})
    proc, client = _start_supervisor(cfg)
    legacy_worker = AgyWorker("agy", {"coding"})
    legacy_worker.execute = AsyncMock(return_value=Result(output="legacy-ok", worker_name="agy", termination_verified=True))
    registry = WorkerRegistry()
    registry.register(legacy_worker)
    legacy_db = tmp_path / "legacy.sqlite3"
    bridge = DispatchBridge(registry, {"w1": symlink_ws}, legacy_db)

    try:
        sup_job = client.submit("fake-agy", "w1", "sup task")
        sup_job_id = sup_job["job_id"]

        with pytest.raises(ValueError, match="reserved or quarantined"):
            await bridge.submit("agy", "w1", "conflicting legacy task")
        legacy_worker.execute.assert_not_called()

        # Legacy release attempt cannot strip supervisor's ownership.
        assert WorkspaceLockStore().release(workspace, sup_job_id, state_db=legacy_db) is False
        owner = WorkspaceLockStore().owner(workspace)
        assert owner is not None and owner["job_id"] == sup_job_id

        gate.write_text("go", encoding="utf-8")
        waited = client.wait(sup_job_id, timeout=5.0)
        assert waited["state"] == "succeeded"

        # Now that supervisor released ownership, legacy dispatch succeeds.
        leg_job = await bridge.submit("agy", "w1", "after sup release")
        await bridge.jobs[leg_job["job_id"]].task
        assert bridge.result(leg_job["job_id"])["state"] == "succeeded"
    finally:
        bridge.close()
        _stop_proc(proc, client)
        shutil.rmtree(state_dir, ignore_errors=True)


@pytest.mark.asyncio
async def test_supervisor_rejected_when_legacy_owns_workspace(tmp_path: Path) -> None:
    """Production Supervisor cannot dispatch into a workspace owned by legacy DispatchBridge."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()

    sup_runs = tmp_path / "sup_runs.txt"
    script = _write_worker_script(tmp_path / "worker.py", runs=sup_runs)
    workers_toml = _write_workers_toml(tmp_path / "workers.toml", script)
    cfg = _write_supervisor_cfg(state_dir, workers_toml, {"w1": workspace})
    proc, client = _start_supervisor(cfg)

    started = asyncio.Event()
    release_legacy = asyncio.Event()

    async def blocking_legacy(_task):
        started.set()
        await release_legacy.wait()
        return Result(output="legacy-done", worker_name="agy", termination_verified=True)

    legacy_worker = AgyWorker("agy", {"coding"})
    legacy_worker.execute = AsyncMock(side_effect=blocking_legacy)
    registry = WorkerRegistry()
    registry.register(legacy_worker)
    bridge = DispatchBridge(registry, {"w1": workspace}, tmp_path / "legacy.sqlite3")

    try:
        leg_job = await bridge.submit("agy", "w1", "legacy holds workspace")
        await started.wait()

        with pytest.raises(ProtocolError) as exc_info:
            client.submit("fake-agy", "w1", "conflicting sup task")
        assert exc_info.value.code == "workspace_busy"
        assert not sup_runs.exists()

        # Supervisor cannot release legacy ownership.
        assert WorkspaceLockStore().release(workspace, leg_job["job_id"], state_db=cfg.state_db) is False

        release_legacy.set()
        await bridge.jobs[leg_job["job_id"]].task
        assert bridge.result(leg_job["job_id"])["state"] == "succeeded"

        sup_job = client.submit("fake-agy", "w1", "after legacy completes")
        assert client.wait(sup_job["job_id"], timeout=5.0)["state"] == "succeeded"
    finally:
        bridge.close()
        _stop_proc(proc, client)
        shutil.rmtree(state_dir, ignore_errors=True)


@pytest.mark.asyncio
async def test_independent_worktrees_execute_concurrently_across_backends(tmp_path: Path) -> None:
    """Legacy DispatchBridge and production Supervisor can run concurrently on independent git worktrees."""
    state_dir = _make_state_dir()
    wt1 = tmp_path / "wt1"
    wt2 = tmp_path / "wt2"
    wt1.mkdir()
    (wt1 / ".git" / "worktrees" / "wt2").mkdir(parents=True)
    wt2.mkdir()
    (wt2 / ".git").write_text("gitdir: ../wt1/.git/worktrees/wt2\n", encoding="utf-8")

    gate = tmp_path / "sup_gate"
    script = _write_worker_script(tmp_path / "worker.py", gate=gate)
    workers_toml = _write_workers_toml(tmp_path / "workers.toml", script)
    cfg = _write_supervisor_cfg(state_dir, workers_toml, {"w2": wt2})
    proc, client = _start_supervisor(cfg)

    legacy_started = asyncio.Event()
    legacy_release = asyncio.Event()

    async def legacy_exec(_task):
        legacy_started.set()
        await legacy_release.wait()
        return Result(output="wt1-ok", worker_name="agy", termination_verified=True)

    legacy_worker = AgyWorker("agy", {"coding"})
    legacy_worker.execute = AsyncMock(side_effect=legacy_exec)
    registry = WorkerRegistry()
    registry.register(legacy_worker)
    bridge = DispatchBridge(registry, {"w1": wt1}, tmp_path / "legacy.sqlite3")

    try:
        leg_job = await bridge.submit("agy", "w1", "work on wt1")
        await legacy_started.wait()
        sup_job = client.submit("fake-agy", "w2", "work on wt2")

        gate.write_text("go", encoding="utf-8")
        legacy_release.set()
        await bridge.jobs[leg_job["job_id"]].task
        assert bridge.result(leg_job["job_id"])["state"] == "succeeded"
        assert client.wait(sup_job["job_id"], timeout=5.0)["state"] == "succeeded"
    finally:
        bridge.close()
        _stop_proc(proc, client)
        shutil.rmtree(state_dir, ignore_errors=True)


@pytest.mark.asyncio
async def test_legacy_crash_persists_quarantine_across_restart_until_reconcile(tmp_path: Path) -> None:
    """A crashed legacy job keeps WorkspaceLockStore quarantine across restarts until operator reconcile."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()

    script = _write_worker_script(tmp_path / "worker.py")
    workers_toml = _write_workers_toml(tmp_path / "workers.toml", script)
    cfg = _write_supervisor_cfg(state_dir, workers_toml, {"w1": workspace})
    proc, client = _start_supervisor(cfg)
    legacy_db = tmp_path / "legacy.sqlite3"

    # Simulate an ungraceful legacy crash after job creation + lock acquisition (before completion).
    legacy_worker = AgyWorker("agy", {"coding"})
    legacy_worker.execute = AsyncMock(side_effect=RuntimeError("boom"))
    registry = WorkerRegistry()
    registry.register(legacy_worker)
    bridge1 = DispatchBridge(registry, {"w1": workspace}, legacy_db)

    try:
        sub = await bridge1.submit("agy", "w1", "crash job")
        job_id = sub["job_id"]
        await bridge1.jobs[job_id].task
        assert bridge1.result(job_id)["state"] == "unknown"
        bridge1.close()

        # Supervisor cannot dispatch while legacy job is quarantined.
        with pytest.raises(ProtocolError) as exc_busy:
            client.submit("fake-agy", "w1", "blocked by quarantine")
        assert exc_busy.value.code == "workspace_busy"

        # Restart legacy DispatchBridge: quarantine remains enforced.
        bridge2 = DispatchBridge(registry, {"w1": workspace}, legacy_db)
        try:
            assert bridge2.result(job_id)["state"] == "unknown"
            with pytest.raises(ValueError, match="active dispatch"):
                await bridge2.submit("agy", "w1", "still quarantined")
        finally:
            bridge2.close()

        # Operator reconciles the crashed legacy job via reconcile_cli.
        rc = reconcile_cli_main(
            [
                "--state-db",
                str(legacy_db),
                "reconcile",
                "--job-id",
                job_id,
                "--decision",
                "abandoned",
                "--evidence",
                "ps verified no legacy worker process running",
                "--reason",
                "migrating workspace to production supervisor",
                "--confirm-worker-stopped",
            ]
        )
        assert rc == 0
        assert WorkspaceLockStore().owner(workspace) is None

        # Supervisor can now dispatch into the reconciled workspace.
        sup_job = client.submit("fake-agy", "w1", "post-reconcile task")
        assert client.wait(sup_job["job_id"], timeout=5.0)["state"] == "succeeded"
    finally:
        _stop_proc(proc, client)
        shutil.rmtree(state_dir, ignore_errors=True)


def test_reject_ambiguous_or_contradictory_backend_settings(tmp_path: Path) -> None:
    """Contradictory legacy and supervisor CLI flags fail closed at startup."""
    sock = tmp_path / "sup.sock"
    state_dir = tmp_path / "sup_state"
    workers_toml = tmp_path / "workers.toml"
    workspaces_toml = tmp_path / "workspaces.toml"
    db = tmp_path / "legacy.sqlite3"

    for argv in (
        ["--supervisor-socket", str(sock), "--workers", str(workers_toml)],
        ["--supervisor-socket", str(sock), "--workspaces", str(workspaces_toml)],
        ["--supervisor-socket", str(sock), "--state-db", str(db)],
        ["--supervisor-state-dir", str(state_dir), "--workers", str(workers_toml), "--workspaces", str(workspaces_toml)],
    ):
        with pytest.raises(SystemExit) as exc_info:
            dispatch_main(argv)
        assert exc_info.value.code != 0


@pytest.mark.asyncio
async def test_legacy_fail_closed_on_lock_and_journal_errors(tmp_path: Path) -> None:
    """Corrupt lock domain or JobStore failure fails closed without leaving stranded locks."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()

    worker = AgyWorker("agy", {"coding"})
    worker.execute = AsyncMock(return_value=Result(output="ok", worker_name="agy", termination_verified=True))
    registry = WorkerRegistry()
    registry.register(worker)
    bridge = DispatchBridge(registry, {"w1": workspace}, tmp_path / "legacy.sqlite3")
    try:
        with patch.object(bridge.store, "create", side_effect=sqlite3.OperationalError("disk full")):
            with pytest.raises(sqlite3.OperationalError):
                await bridge.submit("agy", "w1", "journal failure")
        assert bridge.journal_healthy is False
        assert WorkspaceLockStore().owner(workspace) is None
        worker.execute.assert_not_called()
    finally:
        bridge.close()

    # Corrupt symlink lock domain fails closed on submit.
    ws2 = tmp_path / "ws2"
    ws2.mkdir()
    (ws2 / ".git").mkdir()
    sym_target = tmp_path / "outside"
    sym_target.mkdir()
    (ws2 / ".git" / "switchyard").symlink_to(sym_target)
    bridge2 = DispatchBridge(registry, {"w2": ws2}, tmp_path / "legacy2.sqlite3")
    try:
        with pytest.raises(ValueError, match="workspace lock error"):
            await bridge2.submit("agy", "w2", "symlink lock")
        worker.execute.assert_not_called()
    finally:
        bridge2.close()


@pytest.mark.asyncio
async def test_legacy_surviving_descendant_retains_quarantine_from_supervisor(tmp_path: Path) -> None:
    """Real legacy subprocess spawning a redirected child keeps quarantine after parent exits."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()

    child_pid_file = tmp_path / "descendant.pid"
    legacy_bin = tmp_path / "fake_agy_descendant.py"
    legacy_bin.write_text(
        f"#!{sys.executable}\n"
        "import json, pathlib, subprocess, sys\n"
        f"pid_file = pathlib.Path({repr(str(child_pid_file))})\n"
        "child = subprocess.Popen(\n"
        "    [sys.executable, '-c', 'import time; time.sleep(30)'],\n"
        "    stdin=subprocess.DEVNULL,\n"
        "    stdout=subprocess.DEVNULL,\n"
        "    stderr=subprocess.DEVNULL,\n"
        ")\n"
        "pid_file.write_text(str(child.pid), encoding='utf-8')\n"
        "print(json.dumps({'response': 'parent-exited-cleanly'}))\n",
        encoding="utf-8",
    )
    os.chmod(legacy_bin, 0o755)

    sup_script = _write_worker_script(tmp_path / "sup_worker.py")
    workers_toml = _write_workers_toml(tmp_path / "workers.toml", sup_script)
    cfg = _write_supervisor_cfg(state_dir, workers_toml, {"w1": workspace})
    proc, client = _start_supervisor(cfg)

    registry = WorkerRegistry()
    registry.register(AgyWorker("agy", {"coding"}, bin_path=str(legacy_bin)))
    legacy_db = tmp_path / "legacy.sqlite3"
    bridge = DispatchBridge(registry, {"w1": workspace}, legacy_db)

    descendant_pid: int | None = None
    try:
        sub = await bridge.submit("agy", "w1", "spawn redirected child")
        job_id = sub["job_id"]
        await bridge.jobs[job_id].task

        descendant_pid = int(child_pid_file.read_text(encoding="utf-8").strip())
        res = bridge.result(job_id)
        assert res["state"] == "unknown"
        assert res["worker_reported_outcome"] == "succeeded"
        assert res["termination_verified"] is False
        assert res["verified"] is False
        assert workspace.resolve() in bridge.busy
        assert WorkspaceLockStore().owner(workspace) is not None

        # Production supervisor must be rejected while descendant keeps workspace quarantined.
        with pytest.raises(ProtocolError) as exc_busy:
            client.submit("fake-agy", "w1", "blocked by surviving descendant")
        assert exc_busy.value.code == "workspace_busy"
    finally:
        if descendant_pid is not None:
            try:
                os.kill(descendant_pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        bridge.close()

    try:
        rc = reconcile_cli_main(
            [
                "--state-db",
                str(legacy_db),
                "reconcile",
                "--job-id",
                job_id,
                "--decision",
                "abandoned",
                "--evidence",
                "killed surviving descendant and verified process table empty",
                "--reason",
                "operator verified descendant termination",
                "--confirm-worker-stopped",
            ]
        )
        assert rc == 0
        assert WorkspaceLockStore().owner(workspace) is None
        sup_job = client.submit("fake-agy", "w1", "after reconcile")
        assert client.wait(sup_job["job_id"], timeout=5.0)["state"] == "succeeded"
    finally:
        _stop_proc(proc, client)
        shutil.rmtree(state_dir, ignore_errors=True)


@pytest.mark.asyncio
async def test_legacy_normal_subprocess_completion_verifies_termination_and_releases(tmp_path: Path) -> None:
    """Real legacy subprocess with no surviving descendants verifies termination and releases lock."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()

    legacy_bin = tmp_path / "fake_agy_clean.py"
    legacy_bin.write_text(
        f"#!{sys.executable}\n"
        "import json\n"
        "print(json.dumps({'response': 'clean-exit'}))\n",
        encoding="utf-8",
    )
    os.chmod(legacy_bin, 0o755)

    sup_script = _write_worker_script(tmp_path / "sup_worker.py")
    workers_toml = _write_workers_toml(tmp_path / "workers.toml", sup_script)
    cfg = _write_supervisor_cfg(state_dir, workers_toml, {"w1": workspace})
    proc, client = _start_supervisor(cfg)

    registry = WorkerRegistry()
    registry.register(AgyWorker("agy", {"coding"}, bin_path=str(legacy_bin)))
    bridge = DispatchBridge(registry, {"w1": workspace}, tmp_path / "legacy.sqlite3")

    try:
        sub = await bridge.submit("agy", "w1", "clean task")
        job_id = sub["job_id"]
        await bridge.jobs[job_id].task

        res = bridge.result(job_id)
        assert res["state"] == "succeeded"
        assert res["worker_reported_outcome"] == "succeeded"
        assert res["termination_verified"] is True
        assert res["verified"] is False
        assert not bridge.busy
        assert WorkspaceLockStore().owner(workspace) is None

        sup_job = client.submit("fake-agy", "w1", "after clean legacy exit")
        assert client.wait(sup_job["job_id"], timeout=5.0)["state"] == "succeeded"
    finally:
        bridge.close()
        _stop_proc(proc, client)
        shutil.rmtree(state_dir, ignore_errors=True)


@pytest.mark.asyncio
async def test_legacy_subprocess_timeout_retains_quarantine(tmp_path: Path) -> None:
    """Real legacy subprocess timeout sets termination_verified=False and retains quarantine."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()

    legacy_bin = tmp_path / "fake_agy_hang.py"
    legacy_bin.write_text(
        f"#!{sys.executable}\n"
        "import time\n"
        "time.sleep(30)\n",
        encoding="utf-8",
    )
    os.chmod(legacy_bin, 0o755)

    sup_script = _write_worker_script(tmp_path / "sup_worker.py")
    workers_toml = _write_workers_toml(tmp_path / "workers.toml", sup_script)
    cfg = _write_supervisor_cfg(state_dir, workers_toml, {"w1": workspace})
    proc, client = _start_supervisor(cfg)

    registry = WorkerRegistry()
    registry.register(AgyWorker("agy", {"coding"}, timeout=0.15, bin_path=str(legacy_bin)))
    bridge = DispatchBridge(registry, {"w1": workspace}, tmp_path / "legacy.sqlite3")

    try:
        sub = await bridge.submit("agy", "w1", "hang past timeout")
        job_id = sub["job_id"]
        await bridge.jobs[job_id].task

        res = bridge.result(job_id)
        assert res["state"] == "unknown"
        assert res["worker_reported_outcome"] == "failed"
        assert res["termination_verified"] is False
        assert workspace.resolve() in bridge.busy
        assert WorkspaceLockStore().owner(workspace) is not None

        with pytest.raises(ProtocolError) as exc_busy:
            client.submit("fake-agy", "w1", "blocked after legacy timeout")
        assert exc_busy.value.code == "workspace_busy"
    finally:
        bridge.close()
        _stop_proc(proc, client)
        shutil.rmtree(state_dir, ignore_errors=True)


@pytest.mark.asyncio
async def test_missing_termination_evidence_fails_closed_regardless_of_worker(tmp_path: Path) -> None:
    """Mocked or custom worker returning Result without termination_verified must fail closed."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()

    sup_script = _write_worker_script(tmp_path / "sup_worker.py")
    workers_toml = _write_workers_toml(tmp_path / "workers.toml", sup_script)
    cfg = _write_supervisor_cfg(state_dir, workers_toml, {"w1": workspace})
    proc, client = _start_supervisor(cfg)

    worker = AgyWorker("agy", {"coding"})
    worker.execute = AsyncMock(return_value=Result(output="ok", worker_name="agy"))
    assert worker.execute.return_value.termination_verified is None
    registry = WorkerRegistry()
    registry.register(worker)
    bridge = DispatchBridge(registry, {"w1": workspace}, tmp_path / "legacy.sqlite3")

    try:
        sub = await bridge.submit("agy", "w1", "missing evidence")
        job_id = sub["job_id"]
        await bridge.jobs[job_id].task

        res = bridge.result(job_id)
        assert res["state"] == "unknown"
        assert res["worker_reported_outcome"] == "succeeded"
        assert res["termination_verified"] is False
        assert workspace.resolve() in bridge.busy
        assert WorkspaceLockStore().owner(workspace) is not None

        with pytest.raises(ProtocolError) as exc_busy:
            client.submit("fake-agy", "w1", "blocked on missing evidence")
        assert exc_busy.value.code == "workspace_busy"
    finally:
        bridge.close()
        _stop_proc(proc, client)
        shutil.rmtree(state_dir, ignore_errors=True)


@pytest.mark.asyncio
async def test_termination_evidence_persists_across_restart_and_distinguishes_legacy_null(tmp_path: Path) -> None:
    """Persisted termination_verified (True/False) survives restart and stays distinct from NULL."""
    ws_unverified = tmp_path / "ws_unverified"
    ws_verified = tmp_path / "ws_verified"
    ws_legacy = tmp_path / "ws_legacy"
    for ws in (ws_unverified, ws_verified, ws_legacy):
        ws.mkdir()
        (ws / ".git").mkdir()

    db_path = tmp_path / "legacy.sqlite3"
    worker = AgyWorker("agy", {"coding"})
    registry = WorkerRegistry()
    registry.register(worker)

    bridge1 = DispatchBridge(
        registry,
        {"w_unv": ws_unverified, "w_ver": ws_verified, "w_leg": ws_legacy},
        db_path,
    )
    try:
        worker.execute = AsyncMock(
            return_value=Result(output="unv", worker_name="agy", success=True, termination_verified=False)
        )
        unv_id = (await bridge1.submit("agy", "w_unv", "unverified job"))["job_id"]
        await bridge1.jobs[unv_id].task

        worker.execute = AsyncMock(
            return_value=Result(output="ver", worker_name="agy", success=True, termination_verified=True)
        )
        ver_id = (await bridge1.submit("agy", "w_ver", "verified job"))["job_id"]
        await bridge1.jobs[ver_id].task

        # Simulate a pre-migration historical row where the new columns are NULL.
        bridge1.store.create("legacy-null-job", "agy", "w_leg", ws_legacy, "old job")
        bridge1.store.transition("legacy-null-job", "unknown", "old output", False, "legacy unknown")
    finally:
        bridge1.close()

    bridge2 = DispatchBridge(
        registry,
        {"w_unv": ws_unverified, "w_ver": ws_verified, "w_leg": ws_legacy},
        db_path,
    )
    try:
        unv_res = bridge2.result(unv_id)
        assert unv_res["state"] == "unknown"
        assert unv_res["worker_reported_outcome"] == "succeeded"
        assert unv_res["termination_verified"] is False
        assert ws_unverified.resolve() in bridge2.busy

        ver_res = bridge2.result(ver_id)
        assert ver_res["state"] == "succeeded"
        assert ver_res["worker_reported_outcome"] == "succeeded"
        assert ver_res["termination_verified"] is True
        assert ws_verified.resolve() not in bridge2.busy

        leg_res = bridge2.result("legacy-null-job")
        assert leg_res["state"] == "unknown"
        assert leg_res["worker_reported_outcome"] is None
        assert leg_res["termination_verified"] is None
        assert ws_legacy.resolve() in bridge2.busy
    finally:
        bridge2.close()
