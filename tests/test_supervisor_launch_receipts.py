"""Regression tests for P1.6a production launch receipts."""
import fcntl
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

from switchyard.job_store import JobStore
from switchyard.reconcile_cli import main as reconcile_cli_main
from switchyard.supervisor import (
    ProcessIdentity, Supervisor, SupervisorClient, SupervisorConfig,
    SupervisorUnavailable, identity, load_config, receipt,
)


def _make_state_dir() -> Path:
    return Path(tempfile.mkdtemp(prefix="sy-rcpt-", dir="/tmp")).resolve()


def _write_config(state_dir: Path, workspace: Path) -> Path:
    cfg = state_dir / "supervisor.toml"
    cfg.write_text(
        "\n".join([
            "[supervisor]",
            f"state_dir = {json.dumps(str(state_dir))}",
            "heartbeat_interval = 0.05",
            "[workspaces]",
            f"w1 = {json.dumps(str(workspace))}",
        ]) + "\n",
        encoding="utf-8",
    )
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


def test_prepare_launch_persists_tag_and_generation_before_spawn(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    (root / ".git").mkdir()
    state_dir = _make_state_dir()
    try:
        cfg = SupervisorConfig(
            state_dir=state_dir,
            state_db=state_dir / "dispatch.sqlite3",
            socket_path=state_dir / "supervisor.sock",
            workspaces={"w1": root.resolve()},
        )
        sup = Supervisor(cfg)
        try:
            prep = sup.prepare_launch("job-prep", "agy", "w1", root.resolve(), "run task")
            assert prep["launch_generation"] == sup.generation
            assert prep["launch_tag"]
            assert prep["env"][identity.TAG_ENV] == prep["launch_tag"]
            assert prep["env"][receipt.GENERATION_ENV] == sup.generation
            assert "job-prep" in sup._holders(root.resolve())

            row = sup.store.db.execute("SELECT * FROM jobs WHERE job_id=?", ("job-prep",)).fetchone()
            assert row["state"] == "queued"
            assert row["launch_tag"] == prep["launch_tag"]
            assert row["launch_generation"] == sup.generation

            with patch.object(sup.store, "create", side_effect=sqlite3.OperationalError("disk full")):
                with pytest.raises(sqlite3.OperationalError):
                    sup.prepare_launch("job-fail", "agy", "w1", root.resolve(), "fail")
            assert sup.journal_healthy is False
            assert "job-fail" not in sup._holders(root.resolve())
        finally:
            sup.close()
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_cross_platform_identity_distinguishes_liveness_from_identity():
    pid = os.getpid()
    token = identity.start_token(pid)
    assert token is not None
    assert identity.identity_from_row(pid, token, None) is None
    assert identity.identity_from_row(pid, None, "tag") is None
    assert identity.identity_from_row(0, token, "tag") is None

    # Live PID with wrong tag fails verify() even though is_running() is True.
    wrong = ProcessIdentity(pid=pid, start_token=token, tag="nonexistent-tag")
    assert wrong.is_running() is True
    assert wrong.verify() is False


def test_receipt_write_validate_and_fail_closed_classifications(tmp_path):
    state_dir = _make_state_dir()
    try:
        path = receipt.path_for(state_dir, "job-1")
        assert receipt.validate(path, job_id="job-1", tag="t1", generation="g1").state == receipt.MISSING

        pid = os.getpid()
        token = identity.start_token(pid)
        assert token is not None
        rec = receipt.write(path, job_id="job-1", pid=pid, start_token=token, tag="t1", generation="g1")
        assert (path.stat().st_mode & 0o077) == 0
        assert (receipt.commit_path(path).stat().st_mode & 0o077) == 0

        ok = receipt.validate(path, job_id="job-1", tag="t1", generation="g1", live=True)
        assert ok.ok and ok.confirmed
        assert receipt.matches(ok, pid=pid, start_token=token, tag="t1")

        # Mismatched expectations fail closed.
        assert receipt.validate(path, job_id="job-1", tag="wrong", generation="g1").state == receipt.MISMATCHED
        assert receipt.validate(path, job_id="job-1", tag="t1", generation="wrong").state == receipt.MISMATCHED
        assert receipt.validate(path, job_id="other", tag="t1", generation="g1").state == receipt.MISMATCHED

        # Stale PID detection when start_token differs.
        with patch.object(identity, "start_token", return_value="different-start-token"):
            stale = receipt.validate(path, job_id="job-1", tag="t1", generation="g1", live=True)
            assert stale.state == receipt.STALE and stale.confirmed

        # Unconfirmed when commit digest is missing or altered.
        commit = receipt.commit_path(path)
        saved_commit = commit.read_bytes()
        commit.write_bytes(b"deadbeef\n")
        assert receipt.validate(path, job_id="job-1", tag="t1", generation="g1").state == receipt.UNCONFIRMED
        commit.unlink()
        assert receipt.validate(path, job_id="job-1", tag="t1", generation="g1").state == receipt.UNCONFIRMED
        commit.write_bytes(saved_commit)

        # Corrupt / symlinked receipt fails closed.
        path.write_text("{not json")
        assert receipt.validate(path, job_id="job-1", tag="t1", generation="g1").state == receipt.CORRUPT
        path.unlink()
        target = tmp_path / "outside.json"
        target.write_text(rec.to_json())
        path.symlink_to(target)
        assert receipt.validate(path, job_id="job-1", tag="t1", generation="g1").state == receipt.CORRUPT
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_receipt_publication_fault_injection_and_locking(tmp_path):
    state_dir = _make_state_dir()
    try:
        path = receipt.path_for(state_dir, "job-fault")
        pid = os.getpid()
        token = identity.start_token(pid)
        assert token is not None

        # Directory fsync failure removes the visible receipt before raising.
        with patch("switchyard.supervisor.receipt._fsync_dir", side_effect=OSError("fsync fault")):
            with pytest.raises(OSError, match="fsync fault"):
                receipt.write(path, job_id="job-fault", pid=pid, start_token=token, tag="t", generation="g")
        assert not path.exists()
        assert not receipt.commit_path(path).exists()

        # Confirmation failure also removes both files.
        with patch("switchyard.supervisor.receipt._confirm", side_effect=OSError("confirm fault")):
            with pytest.raises(OSError, match="confirm fault"):
                receipt.write(path, job_id="job-fault", pid=pid, start_token=token, tag="t", generation="g")
        assert not path.exists()
        assert not receipt.commit_path(path).exists()

        # Contended publish lock causes reader to report UNCONFIRMED instead of blocking forever.
        path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        lock_fd = os.open(path.parent / receipt.LOCK_NAME, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            verdict = receipt.validate(path, job_id="job-fault", tag="t", generation="g")
            assert verdict.state == receipt.UNCONFIRMED
        finally:
            os.close(lock_fd)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_real_launcher_execve_and_crash_recovery(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    (root / ".git").mkdir()
    state_dir = _make_state_dir()
    marker = tmp_path / "worker.started"
    repo_src = str(Path(__file__).resolve().parents[1] / "src")
    try:
        cfg_path = _write_config(state_dir, root)
        sup = Supervisor(load_config(cfg_path))
        prep = sup.prepare_launch("job-real", "agy", "w1", root.resolve(), "real")
        sup.close()

        worker_code = (
            "import os, pathlib, time\n"
            f"pathlib.Path({str(marker)!r}).write_text(str(os.getpid()))\n"
            "time.sleep(15)\n"
        )
        env = {**os.environ, "PYTHONPATH": repo_src, **prep["env"]}
        child = subprocess.Popen(
            [*receipt.launcher_argv(), sys.executable, "-c", worker_code],
            cwd=str(root),
            env=env,
            start_new_session=True,
        )
        try:
            deadline = time.monotonic() + 10.0
            while not marker.exists() or not marker.read_text():
                assert child.poll() is None
                assert time.monotonic() < deadline
                time.sleep(0.02)
            assert int(marker.read_text()) == child.pid

            # Restart Supervisor: receipt + live process identity corroborate,
            # job transitions to unknown (no auto-replay/spawning), quarantine preserved.
            proc, client = _start_supervisor_proc(cfg_path, state_dir)
            try:
                res = client.result("job-real")
                assert res["state"] == "unknown"
                assert res["quarantined"] is True
                assert res["verified"] is False
                assert res["launch_receipt"]["state"] == receipt.OK
                assert res["launch_receipt"]["durable"] is True
                assert res["launch_receipt"]["proves_identity"] is True
                assert res["launch_receipt"]["proves_execve"] is False
                assert res["launch_receipt"]["launch_generation"] == prep["launch_generation"]
            finally:
                _stop_proc(proc, client)
        finally:
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            child.wait(timeout=5)

        # Missing env fails pre-exec with REFUSED_EXIT (78) without running worker.
        refused = subprocess.run(
            [*receipt.launcher_argv(), sys.executable, "-c", "raise SystemExit(0)"],
            env={**os.environ, "PYTHONPATH": repo_src},
            capture_output=True,
            text=True,
        )
        assert refused.returncode == receipt.REFUSED_EXIT
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_backward_compatible_migration_and_p0_reconciliation(tmp_path, capsys):
    root = tmp_path / "repo"
    root.mkdir()
    (root / ".git").mkdir()
    state_dir = _make_state_dir()
    db_path = state_dir / "dispatch.sqlite3"
    try:
        # Seed a legacy P0 schema database without launch_tag/launch_generation/receipt columns.
        conn = sqlite3.connect(db_path)
        conn.executescript("""
            CREATE TABLE jobs (
                job_id TEXT PRIMARY KEY, worker TEXT NOT NULL,
                workspace TEXT NOT NULL, root TEXT NOT NULL,
                prompt TEXT NOT NULL, state TEXT NOT NULL,
                output TEXT NOT NULL DEFAULT '', truncated INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
                forgotten INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE transitions (
                seq INTEGER PRIMARY KEY, job_id TEXT NOT NULL,
                state TEXT NOT NULL, timestamp TEXT NOT NULL, reason TEXT NOT NULL
            );
        """)
        conn.execute(
            "INSERT INTO jobs (job_id,worker,workspace,root,prompt,state,created_at,updated_at)"
            " VALUES ('legacy-q','agy','w1',?,'p','queued','2026-01-01','2026-01-01')",
            (str(root.resolve()),),
        )
        conn.execute(
            "INSERT INTO jobs (job_id,worker,workspace,root,prompt,state,output,created_at,updated_at)"
            " VALUES ('legacy-ok','agy','w1',?,'p','succeeded','done','2026-01-01','2026-01-01')",
            (str(root.resolve()),),
        )
        conn.commit()
        conn.close()
        os.chmod(db_path, 0o600)

        cfg_path = _write_config(state_dir, root)
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            q_res = client.result("legacy-q")
            assert q_res["state"] == "unknown"
            assert q_res["quarantined"] is True
            assert q_res["launch_receipt"]["state"] == receipt.MISMATCHED
            assert q_res["launch_receipt"]["proves_identity"] is False
            assert q_res["launch_receipt"]["proves_execve"] is False

            # Even a legacy exit_code=0 succeeded job never claims proves_execve=True or verified=True.
            ok_res = client.result("legacy-ok")
            assert ok_res["state"] == "succeeded"
            assert ok_res["launch_receipt"]["proves_execve"] is False
            assert ok_res["verified"] is False
        finally:
            _stop_proc(proc, client)

        # Operator reconciles legacy-q via P0 CLI.
        rc = reconcile_cli_main([
            "--state-db", str(db_path),
            "reconcile", "--job-id", "legacy-q",
            "--decision", "confirmed_stopped",
            "--evidence", "ps clean", "--reason", "legacy job reconciled",
            "--confirm-worker-stopped",
        ])
        assert rc == 0
        capsys.readouterr()

        proc2, client2 = _start_supervisor_proc(cfg_path, state_dir)
        try:
            assert client2.result("legacy-q")["state"] == "reconciled"
            assert client2.result("legacy-q")["quarantined"] is False
        finally:
            _stop_proc(proc2, client2)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_contradictory_process_identity_rejected_consistently(tmp_path: Path) -> None:
    """Confirmed receipt with a different PID/start_token must fail corroboration everywhere."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    cfg_path = _write_config(state_dir, workspace)

    proc_a = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    proc_b = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        tok_a = identity.start_token(proc_a.pid)
        tok_b = identity.start_token(proc_b.pid)
        assert tok_a and tok_b

        sup = Supervisor(load_config(cfg_path))
        try:
            prep = sup.prepare_launch("contra-1", "agy", "w1", workspace.resolve(), "task")
            sup.store.transition(
                "contra-1",
                "running",
                "",
                False,
                "started",
                worker_pid=proc_a.pid,
                worker_start=tok_a,
                worker_tag="tag-a",
            )
            rcpt_path = Path(prep["receipt_path"])
            receipt.write(
                rcpt_path,
                job_id="contra-1",
                pid=proc_b.pid,
                start_token=tok_b,
                tag=prep["launch_tag"],
                generation=prep["launch_generation"],
            )

            verdict = sup.verify_launch_receipt("contra-1")
            assert verdict.state == receipt.MISMATCHED
            assert verdict.ok is False

            res = sup._result({"job_id": "contra-1"})
            assert res["launch_receipt"]["state"] == receipt.MISMATCHED
            assert res["launch_receipt"]["proves_identity"] is False
            assert res["identity_verified"] is False
            assert res["worker_alive"] == "unknown"
            assert res["quarantined"] is True
        finally:
            sup.close()

        # Restart and verify recovery persists receipt_state="mismatched" and preserves quarantine.
        sup2 = Supervisor(load_config(cfg_path))
        try:
            row = sup2.store.db.execute("SELECT * FROM jobs WHERE job_id=?", ("contra-1",)).fetchone()
            assert row["state"] == "unknown"
            assert row["receipt_state"] == receipt.MISMATCHED
            res2 = sup2._result({"job_id": "contra-1"})
            assert res2["launch_receipt"]["state"] == receipt.MISMATCHED
            assert res2["launch_receipt"]["proves_identity"] is False
            assert res2["identity_verified"] is False
            assert res2["worker_alive"] == "unknown"
            assert res2["quarantined"] is True
        finally:
            sup2.close()
    finally:
        for p in (proc_a, proc_b):
            p.kill()
            p.wait(timeout=5)
        shutil.rmtree(state_dir, ignore_errors=True)


def test_live_unknown_worker_liveness_and_recovery_evidence_preservation(tmp_path: Path) -> None:
    """Recovered unknown jobs report true live worker status and preserve output/truncation."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    cfg_path = _write_config(state_dir, workspace)

    worker_proc = None
    try:
        repo_src = str(Path(__file__).resolve().parents[1] / "src")
        sup = Supervisor(load_config(cfg_path))
        try:
            prep = sup.prepare_launch("live-unk", "agy", "w1", workspace.resolve(), "long task")
            env = {**os.environ, "PYTHONPATH": repo_src, **prep["env"]}
            worker_proc = subprocess.Popen(
                [*receipt.launcher_argv(), sys.executable, "-c", "import time; time.sleep(30)"],
                cwd=str(workspace),
                env=env,
                start_new_session=True,
            )
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if Path(prep["receipt_path"]).exists():
                    v = receipt.validate(
                        Path(prep["receipt_path"]),
                        job_id="live-unk",
                        tag=prep["launch_tag"],
                        generation=prep["launch_generation"],
                    )
                    if v.ok:
                        break
                time.sleep(0.02)
            ident = identity.capture(worker_proc.pid, prep["launch_tag"])
            assert ident is not None
            sup.store.transition(
                "live-unk",
                "running",
                "partial log",
                True,
                "running",
                worker_pid=ident.pid,
                worker_start=ident.start_token,
                worker_tag=ident.tag,
            )
        finally:
            sup.close()

        # Restart supervisor while worker_proc is still alive.
        proc2, client2 = _start_supervisor_proc(cfg_path, state_dir)
        try:
            res = client2.result("live-unk")
            assert res["state"] == "unknown"
            assert res["worker_alive"] is True
            assert res["identity_verified"] is True
            assert res["launch_receipt"]["state"] == receipt.OK
            assert res["launch_receipt"]["proves_identity"] is True
            assert res["launch_receipt"]["proves_execve"] is False
            assert res["verified"] is False
            assert res["quarantined"] is True
            assert res["output"] == "partial log"
            assert res["truncated"] is True

            # Kill the worker and confirm liveness transitions to False while state stays unknown.
            worker_proc.kill()
            worker_proc.wait(timeout=5)
            worker_proc = None

            res_after = client2.result("live-unk")
            assert res_after["state"] == "unknown"
            assert res_after["worker_alive"] is False
            assert res_after["identity_verified"] is True
            assert res_after["quarantined"] is True
        finally:
            _stop_proc(proc2, client2)
    finally:
        if worker_proc is not None:
            worker_proc.kill()
            worker_proc.wait(timeout=5)
        shutil.rmtree(state_dir, ignore_errors=True)


def test_exit_code_78_evidence_separation(tmp_path: Path) -> None:
    """Exit code 78 alone must not infer pre-exec refusal when launch receipt is confirmed."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    cfg_path = _write_config(state_dir, workspace)

    proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        tok = identity.start_token(proc.pid)
        assert tok

        sup = Supervisor(load_config(cfg_path))
        try:
            # 1. Confirmed OK receipt + exit_code=78 -> pre_exec_refusal is False
            p1 = sup.prepare_launch("exit78-ok", "agy", "w1", workspace.resolve(), "task")
            receipt.write(
                Path(p1["receipt_path"]),
                job_id="exit78-ok",
                pid=proc.pid,
                start_token=tok,
                tag=p1["launch_tag"],
                generation=p1["launch_generation"],
            )
            sup.store.transition(
                "exit78-ok",
                "running",
                "",
                False,
                "running",
                worker_pid=proc.pid,
                worker_start=tok,
                worker_tag=p1["launch_tag"],
            )
            sup.store.transition("exit78-ok", "failed", "", False, "worker exited 78", exit_code=78)
            r1 = sup._result({"job_id": "exit78-ok"})
            assert r1["launch_receipt"]["proves_identity"] is True
            assert r1["execution_evidence"] == {"exit_code": 78, "pre_exec_refusal": False}

            # 2. Missing receipt + exit_code=78 -> pre_exec_refusal is "unknown" (insufficient evidence)
            sup.prepare_launch("exit78-missing", "agy", "w1", workspace.resolve(), "task")
            sup.store.transition("exit78-missing", "running", "", False, "running")
            sup.store.transition("exit78-missing", "failed", "", False, "exited 78", exit_code=78)
            r2 = sup._result({"job_id": "exit78-missing"})
            assert r2["launch_receipt"]["state"] == receipt.MISSING
            assert r2["execution_evidence"] == {"exit_code": 78, "pre_exec_refusal": "unknown"}

            # 3. Missing receipt + exit_code=1 -> pre_exec_refusal is "unknown"
            sup.prepare_launch("exit1-missing", "agy", "w1", workspace.resolve(), "task")
            sup.store.transition("exit1-missing", "running", "", False, "running")
            sup.store.transition("exit1-missing", "failed", "", False, "exited 1", exit_code=1)
            r3 = sup._result({"job_id": "exit1-missing"})
            assert r3["execution_evidence"] == {"exit_code": 1, "pre_exec_refusal": "unknown"}
        finally:
            sup.close()
    finally:
        proc.kill()
        proc.wait(timeout=5)
        shutil.rmtree(state_dir, ignore_errors=True)


def test_unavailable_start_token_reports_unknown_liveness_and_unverified_identity(tmp_path: Path) -> None:
    """When start_token() returns None for a live process, liveness must be unknown and identity unverified."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    cfg_path = _write_config(state_dir, workspace)
    repo_src = str(Path(__file__).resolve().parents[1] / "src")

    worker_proc = None
    try:
        sup = Supervisor(load_config(cfg_path))
        try:
            prep = sup.prepare_launch("tok-none", "agy", "w1", workspace.resolve(), "long task")
            env = {**os.environ, "PYTHONPATH": repo_src, **prep["env"]}
            worker_proc = subprocess.Popen(
                [*receipt.launcher_argv(), sys.executable, "-c", "import time; time.sleep(30)"],
                cwd=str(workspace),
                env=env,
                start_new_session=True,
            )
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if Path(prep["receipt_path"]).exists():
                    v = receipt.validate(
                        Path(prep["receipt_path"]),
                        job_id="tok-none",
                        tag=prep["launch_tag"],
                        generation=prep["launch_generation"],
                    )
                    if v.ok:
                        break
                time.sleep(0.02)
            ident = identity.capture(worker_proc.pid, prep["launch_tag"])
            assert ident is not None
            sup.store.transition(
                "tok-none",
                "running",
                "",
                False,
                "running",
                worker_pid=ident.pid,
                worker_start=ident.start_token,
                worker_tag=ident.tag,
            )

            live_res = sup._result({"job_id": "tok-none"})
            assert live_res["worker_alive"] is True
            assert live_res["identity_verified"] is True

            with patch.object(identity, "start_token", return_value=None):
                unavail_res = sup._result({"job_id": "tok-none"})
            assert unavail_res["worker_alive"] == "unknown"
            assert unavail_res["identity_verified"] is False
            assert unavail_res["quarantined"] is True
        finally:
            sup.close()
    finally:
        if worker_proc is not None:
            worker_proc.kill()
            worker_proc.wait(timeout=5)
        shutil.rmtree(state_dir, ignore_errors=True)


def test_historical_and_current_receipt_evidence_are_separated(tmp_path: Path) -> None:
    """Persisted historical receipt_state must not be mixed with current receipt validation."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    cfg_path = _write_config(state_dir, workspace)

    proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        tok = identity.start_token(proc.pid)
        assert tok

        sup = Supervisor(load_config(cfg_path))
        try:
            # Case A: Historical DB receipt_state="mismatched", current receipt on disk is valid OK.
            p1 = sup.prepare_launch("hist-ok", "agy", "w1", workspace.resolve(), "task")
            receipt.write(
                Path(p1["receipt_path"]),
                job_id="hist-ok",
                pid=proc.pid,
                start_token=tok,
                tag=p1["launch_tag"],
                generation=p1["launch_generation"],
            )
            sup.store.transition(
                "hist-ok",
                "unknown",
                "",
                False,
                "prior mismatch",
                worker_pid=proc.pid,
                worker_start=tok,
                worker_tag=p1["launch_tag"],
                receipt_state=receipt.MISMATCHED,
            )
            r1 = sup._result({"job_id": "hist-ok"})
            assert r1["launch_receipt"]["state"] == receipt.OK
            assert r1["launch_receipt"]["proves_identity"] is True
            assert r1["launch_receipt"]["durable"] is True
            assert r1["historical_receipt"] == {"state": receipt.MISMATCHED, "durable": True}

            # Case B: Historical DB receipt_state="ok", current receipt on disk is missing.
            sup.prepare_launch("hist-miss", "agy", "w1", workspace.resolve(), "task")
            sup.store.transition(
                "hist-miss",
                "unknown",
                "",
                False,
                "recovered earlier",
                receipt_state=receipt.OK,
            )
            r2 = sup._result({"job_id": "hist-miss"})
            assert r2["launch_receipt"]["state"] == receipt.MISSING
            assert r2["launch_receipt"]["proves_identity"] is False
            assert r2["launch_receipt"]["durable"] is False
            assert r2["historical_receipt"] == {"state": receipt.OK, "durable": True}
        finally:
            sup.close()
    finally:
        proc.kill()
        proc.wait(timeout=5)
        shutil.rmtree(state_dir, ignore_errors=True)
