"""Regression tests for startup recovery of guardian-backed supervisor jobs."""
from __future__ import annotations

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
from switchyard.supervisor import collector, execution_evidence
from switchyard.workspace_lock import WorkspaceLockStore


def _make_state_dir() -> Path:
    path = Path(tempfile.mkdtemp(prefix="sy-grec-", dir="/tmp")).resolve()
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


def test_confirmed_guardian_recovery_across_restarts_with_guardian_disabled(tmp_path: Path) -> None:
    """Recover confirmed outcome, exit_code, output, verified=false, and release without replay."""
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
        "print('guardian-recovered-output', flush=True)\n"
        "while not gate.exists():\n"
        "    time.sleep(0.02)\n"
        "sys.exit(7)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin, kind="agy")
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg, guardian_enabled=True)

    try:
        proc1, client1 = _start_supervisor_proc(cfg_path, state_dir)
        sub = client1.submit("fake-worker", "w1", "survive crash")
        job_id = sub["job_id"]
        guardian_pid = sub["guardian_pid"]

        # Wait until worker is running and guardian launch evidence is recorded.
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            ev = execution_evidence.inspect(state_dir, job_id)
            if runs.exists() and ev.records["launch"].state == "ok":
                break
            time.sleep(0.02)
        assert runs.exists()
        assert execution_evidence.inspect(state_dir, job_id).records["launch"].state == "ok"

        # Kill supervisor before worker finishes.
        proc1.kill()
        proc1.wait(timeout=5)

        # Let worker exit 7 while supervisor is down; wait for guardian and collector to finish.
        gate.write_text("exit-now", encoding="utf-8")
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            ev = execution_evidence.inspect(state_dir, job_id)
            c_rec = collector.read_collector_record(
                state_dir / "logs", job_id, require_confirmed=True
            )
            if ev.resolved and c_rec is not None and c_rec.get("status") == "exited_ok":
                try:
                    os.kill(guardian_pid, 0)
                except ProcessLookupError:
                    break
            time.sleep(0.05)
        assert execution_evidence.inspect(state_dir, job_id).outcome == "failed"

        # Restart supervisor with guardian_enabled = false: recovery must still apply!
        _write_supervisor_toml(state_dir, workspace, workers_cfg, guardian_enabled=False)
        proc2, client2 = _start_supervisor_proc(cfg_path, state_dir)
        try:
            listed = client2.list()
            assert len(listed["jobs"]) == 1
            assert listed["jobs"][0]["job_id"] == job_id
            assert listed["jobs"][0]["state"] == "failed"

            res = client2.result(job_id)
            assert res["job_id"] == job_id
            assert res["state"] == "failed"
            assert res["execution_evidence"]["exit_code"] == 7
            assert res["verified"] is False
            assert res["quarantined"] is False
            assert res["finalized"] is True
            assert "guardian-recovered-output" in res["output"]
            assert WorkspaceLockStore().owner(workspace) is None
            history_len_after_first_restart = len(res["history"])
        finally:
            _stop_proc(proc2, client2)

        # Repeated startup must not add duplicate transitions or replay the worker.
        proc3, client3 = _start_supervisor_proc(cfg_path, state_dir)
        try:
            res3 = client3.result(job_id)
            assert res3["state"] == "failed"
            assert res3["execution_evidence"]["exit_code"] == 7
            assert len(res3["history"]) == history_len_after_first_restart
            assert runs.read_text(encoding="utf-8").splitlines() == ["1"]
        finally:
            _stop_proc(proc3, client3)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_pending_and_unresolved_guardian_jobs_stay_quarantined_across_repeated_startups(
    tmp_path: Path,
) -> None:
    """Pending guardian jobs remain reserved; incomplete/unfinalized jobs stay quarantined."""
    state_dir = _make_state_dir()
    workspace = (tmp_path / "ws").resolve()
    workspace.mkdir()
    (workspace / ".git").mkdir()

    gate = tmp_path / "worker.gate"
    runs = tmp_path / "runs.txt"
    worker_bin = _make_worker_script(
        tmp_path / "pending_worker.py",
        "import pathlib, time\n"
        f"runs = pathlib.Path({repr(str(runs))})\n"
        f"gate = pathlib.Path({repr(str(gate))})\n"
        "with runs.open('a', encoding='utf-8') as f:\n"
        "    f.write('1\\n')\n"
        "while not gate.exists():\n"
        "    time.sleep(0.02)\n"
        "print('finished-after-restart', flush=True)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin, kind="agy")
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg, guardian_enabled=True)

    guardian_pid: int | None = None
    try:
        proc1, client1 = _start_supervisor_proc(cfg_path, state_dir)
        sub = client1.submit("fake-worker", "w1", "stay pending")
        job_id = sub["job_id"]
        guardian_pid = sub["guardian_pid"]

        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if runs.exists() and execution_evidence.inspect(state_dir, job_id).execution_confirmed:
                break
            time.sleep(0.02)

        proc1.kill()
        proc1.wait(timeout=5)

        # Restart 1 while guardian is still pending: must keep reserved & unknown.
        proc2, client2 = _start_supervisor_proc(cfg_path, state_dir)
        try:
            res2 = client2.result(job_id)
            assert res2["state"] == "unknown"
            assert res2["quarantined"] is True
            assert res2["verified"] is False
            assert WorkspaceLockStore().owner(workspace) is not None
            with pytest.raises(ProtocolError) as exc_busy:
                client2.submit("fake-worker", "w1", "blocked while pending")
            assert exc_busy.value.code == "workspace_busy"
            hist_count = len(res2["history"])
        finally:
            _stop_proc(proc2, client2)

        # Restart 2 while still pending: no duplicate transitions or launches.
        proc3, client3 = _start_supervisor_proc(cfg_path, state_dir)
        try:
            res3 = client3.result(job_id)
            assert res3["state"] == "unknown"
            assert len(res3["history"]) == hist_count
            assert runs.read_text(encoding="utf-8").splitlines() == ["1"]
        finally:
            _stop_proc(proc3, client3)

        # Now let worker finish; next startup recovers succeeded and releases workspace.
        gate.write_text("done", encoding="utf-8")
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            ev = execution_evidence.inspect(state_dir, job_id)
            c_rec = collector.read_collector_record(
                state_dir / "logs", job_id, require_confirmed=True
            )
            if ev.resolved and c_rec is not None and c_rec.get("status") == "exited_ok":
                try:
                    os.kill(guardian_pid, 0)
                except ProcessLookupError:
                    break
            time.sleep(0.05)

        proc4, client4 = _start_supervisor_proc(cfg_path, state_dir)
        try:
            res4 = client4.result(job_id)
            assert res4["state"] == "succeeded"
            assert res4["execution_evidence"]["exit_code"] == 0
            assert res4["verified"] is False
            assert res4["quarantined"] is False
            assert WorkspaceLockStore().owner(workspace) is None
        finally:
            _stop_proc(proc4, client4)
    finally:
        if guardian_pid is not None:
            try:
                os.killpg(guardian_pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        shutil.rmtree(state_dir, ignore_errors=True)


def test_guardian_recovery_rejects_mismatched_identity_and_preserves_reconciliation(
    tmp_path: Path,
) -> None:
    """Mismatched journal launch identity fails closed; operator reconciliation is preserved."""
    state_dir = _make_state_dir()
    workspace = (tmp_path / "ws").resolve()
    workspace.mkdir()
    (workspace / ".git").mkdir()

    worker_bin = _make_worker_script(tmp_path / "ok.py", "print('ok')")
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin, kind="agy")
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg, guardian_enabled=True)

    try:
        sup1 = Supervisor(load_config(cfg_path))
        job_id = "job-mismatch-1"
        prep = sup1.prepare_launch(job_id, "fake-worker", "w1", workspace, "p", exclusive=True)
        # Write expectation with a DIFFERENT launch_tag than JobStore persisted.
        execution_evidence.write_expectation(
            state_dir,
            job_id=job_id,
            launch_tag="wrong-tag-0000",
            launch_generation=prep["launch_generation"],
            worker_argv=["echo", "p"],
        )
        sup1.close()

        # Startup must keep it unknown and quarantined (never release or replay).
        sup2 = Supervisor(load_config(cfg_path))
        try:
            res = sup2._result({"job_id": job_id})
            assert res["state"] == "unknown"
            assert res["quarantined"] is True
            assert job_id in sup2._holders(workspace)
        finally:
            sup2.close()

        # Operator reconciles the job; subsequent restart must preserve 'reconciled'.
        rc = reconcile_cli_main(
            [
                "--state-db",
                str(state_dir / "dispatch.sqlite3"),
                "reconcile",
                "--job-id",
                job_id,
                "--decision",
                "abandoned",
                "--evidence",
                "no process spawned for mismatched expectation",
                "--reason",
                "operator resolved mismatched evidence",
                "--confirm-worker-stopped",
            ]
        )
        assert rc == 0

        sup3 = Supervisor(load_config(cfg_path))
        try:
            res3 = sup3._result({"job_id": job_id})
            assert res3["state"] == "reconciled"
            assert res3["quarantined"] is False
            assert WorkspaceLockStore().owner(workspace) is None
        finally:
            sup3.close()
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)
