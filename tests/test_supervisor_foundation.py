"""Regression tests for P1.4a production supervisor foundation."""
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time

import pytest

from switchyard.dispatch_tools import DispatchBridge
from switchyard.job_store import JobStore
from switchyard.reconcile_cli import main as reconcile_cli_main
from switchyard.registry import WorkerRegistry
from switchyard.supervisor import (
    Heartbeat, ProtocolError, Supervisor, SupervisorClient,
    SupervisorUnavailable, load_config,
)


def _make_state_dir() -> Path:
    return Path(tempfile.mkdtemp(prefix="sy-prod-", dir="/tmp")).resolve()


def _write_config(
    state_dir: Path,
    workspace: Path,
    *,
    state_db: Path | None = None,
    workers_config: Path | None = None,
) -> Path:
    cfg = state_dir / "supervisor.toml"
    lines = [
        "[supervisor]",
        f"state_dir = {json.dumps(str(state_dir))}",
        "heartbeat_interval = 0.05",
    ]
    if state_db is not None:
        lines.append(f"state_db = {json.dumps(str(state_db))}")
    if workers_config is not None:
        lines.append(f"workers_config = {json.dumps(str(workers_config))}")
    lines += [
        "[workspaces]",
        f"w1 = {json.dumps(str(workspace))}",
    ]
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
            raise AssertionError(
                f"supervisor exited with {proc.returncode}:\n{log_path.read_text(errors='replace')}"
            )
        try:
            client.ping(timeout=0.5)
            return proc, client
        except SupervisorUnavailable:
            time.sleep(0.02)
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


def test_supervisor_startup_health_heartbeat_and_graceful_shutdown(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    (root / ".git").mkdir()
    state_dir = _make_state_dir()
    try:
        cfg = _write_config(state_dir, root)
        proc, client = _start_supervisor_proc(cfg, state_dir)
        try:
            ping = client.ping()
            assert ping["supervisor_pid"] == proc.pid
            assert ping["journal_healthy"] is True
            assert ping["state_db"] == str((state_dir / "dispatch.sqlite3").resolve())
            assert ping["quarantined_workspaces"] == []
            assert (state_dir.stat().st_mode & 0o077) == 0
            assert ((state_dir / "supervisor.sock").stat().st_mode & 0o077) == 0
            assert ((state_dir / "token").stat().st_mode & 0o077) == 0

            hb = client.heartbeat()
            assert hb is not None and hb["state"] == "running" and hb["journal_healthy"] is True

            targets = client.targets()
            assert targets["workspaces"] == ["w1"]
            assert targets["workers"] == []
            assert client.list()["jobs"] == []
        finally:
            _stop_proc(proc, client)

        assert not (state_dir / "supervisor.sock").exists()
        stopped_hb = Heartbeat(state_dir).read()
        assert stopped_hb is not None and stopped_hb["state"] == "stopped"
        assert stopped_hb["journal_healthy"] is True
        with pytest.raises(SupervisorUnavailable):
            client.ping(timeout=0.5)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_supervisor_and_legacy_dispatch_bridge_mutually_exclude_same_journal(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    (root / ".git").mkdir()
    state_dir = _make_state_dir()
    db_path = tmp_path / "shared.sqlite3"
    try:
        cfg_path = _write_config(state_dir, root, state_db=db_path)
        cfg = load_config(cfg_path)
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            with pytest.raises(ValueError, match="another dispatch server"):
                Supervisor(cfg)
            with pytest.raises(ValueError, match="another dispatch server"):
                DispatchBridge(WorkerRegistry(), {"w1": root}, db_path)
        finally:
            _stop_proc(proc, client)

        # Conversely, when DispatchBridge owns the journal, Supervisor fails closed.
        bridge = DispatchBridge(WorkerRegistry(), {"w1": root}, db_path)
        try:
            with pytest.raises(ValueError, match="another dispatch server"):
                Supervisor(cfg)
        finally:
            bridge.close()
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_supervisor_preserves_p0_recovery_quarantine_and_reconciliation(tmp_path, capsys):
    root = tmp_path / "repo"
    root.mkdir()
    (root / ".git").mkdir()
    state_dir = _make_state_dir()
    db_path = state_dir / "dispatch.sqlite3"
    try:
        store = JobStore(db_path)
        try:
            store.create("job-running", "agy", "w1", root, "running prompt")
            store.transition("job-running", "running", "", False, "started")
            store.create("job-interrupted", "agy", "w1", root, "int prompt")
            store.transition("job-interrupted", "interrupted", "partial", False, "cancelled")
            store.create("job-orphaned", "agy", "w1", root, "orphan prompt")
            store.transition("job-orphaned", "orphaned", "", False, "descendants alive")
            store.create("job-done", "agy", "w1", root, "done prompt")
            store.transition("job-done", "succeeded", "ok", False, "finished")
        finally:
            store.close()

        cfg = _write_config(state_dir, root, state_db=db_path)
        proc, client = _start_supervisor_proc(cfg, state_dir)
        try:
            ping = client.ping()
            assert ping["quarantined_workspaces"] == [str(root.resolve())]

            jobs = {j["job_id"]: j for j in client.list()["jobs"]}
            assert jobs["job-running"]["state"] == "unknown"
            assert jobs["job-running"]["quarantined"] is True
            assert jobs["job-interrupted"]["quarantined"] is True
            assert jobs["job-orphaned"]["quarantined"] is True
            assert jobs["job-done"]["quarantined"] is False

            for jid in ("job-running", "job-interrupted", "job-orphaned"):
                with pytest.raises(ProtocolError) as excinfo:
                    client.result(jid, forget=True)
                assert excinfo.value.code == "unresolved_job"

            # Reconcile CLI must fail closed while Supervisor owns the journal.
            rc = reconcile_cli_main([
                "--state-db", str(db_path),
                "reconcile", "--job-id", "job-running",
                "--decision", "confirmed_stopped",
                "--evidence", "ps clean", "--reason", "test",
                "--confirm-worker-stopped",
            ])
            assert rc == 2
            assert "another dispatch server" in capsys.readouterr().err
        finally:
            _stop_proc(proc, client)

        # Reconcile offline via the P0 administrative CLI.
        for jid in ("job-running", "job-interrupted", "job-orphaned"):
            rc = reconcile_cli_main([
                "--state-db", str(db_path),
                "reconcile", "--job-id", jid,
                "--decision", "confirmed_stopped",
                "--evidence", "ps clean; git status clean",
                "--reason", "operator reconciled",
                "--confirm-worker-stopped",
            ])
            assert rc == 0
            capsys.readouterr()

        proc2, client2 = _start_supervisor_proc(cfg, state_dir)
        try:
            assert client2.ping()["quarantined_workspaces"] == []
            res = client2.result("job-interrupted")
            assert res["state"] == "reconciled"
            assert res["quarantined"] is False
            assert res["verified"] is False
            assert res["output"] == "partial"
            assert res["reconciliation"]["decision"] == "confirmed_stopped"
            assert [e["state"] for e in res["history"]] == ["queued", "interrupted", "reconciled"]

            # Reconciled job can now be forgotten via supervisor.
            client2.result("job-interrupted", forget=True)
            assert "job-interrupted" not in {j["job_id"] for j in client2.list()["jobs"]}
        finally:
            _stop_proc(proc2, client2)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_supervisor_rejects_bad_token_and_unimplemented_submit(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    (root / ".git").mkdir()
    state_dir = _make_state_dir()
    try:
        cfg = _write_config(state_dir, root)
        proc, client = _start_supervisor_proc(cfg, state_dir)
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
                sock.connect(str(state_dir / "supervisor.sock"))
                sock.sendall((json.dumps({"v": 1, "op": "ping", "args": {}, "token": "wrong"}) + "\n").encode())
                resp = json.loads(sock.recv(4096).decode())
                assert resp["ok"] is False and resp["error"]["code"] == "unauthorized"

            with pytest.raises(ProtocolError) as excinfo:
                client.request("submit", {"worker": "agy", "workspace": "w1", "prompt": "x"})
            assert excinfo.value.code == "unknown_op"
        finally:
            _stop_proc(proc, client)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_supervisor_config_validation_and_private_dir(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    (root / ".git").mkdir()
    bad_cfg = tmp_path / "bad.toml"
    bad_cfg.write_text('[supervisor]\nstate_dir = "relative/path"\n[workspaces]\nw1 = "' + str(root) + '"\n')
    with pytest.raises(ValueError, match="absolute"):
        load_config(bad_cfg)

    state_dir = _make_state_dir()
    try:
        os.chmod(state_dir, 0o755)
        cfg = load_config(_write_config(state_dir, root))
        with pytest.raises(ValueError, match="chmod 700"):
            Supervisor(cfg)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)
