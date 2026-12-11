"""Real subprocess integration tests for P2.3a safe result acknowledgement."""
from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from unittest.mock import patch

import pytest

from switchyard.job_store import JobStore
from switchyard.supervisor import (
    ProtocolError,
    Supervisor,
    SupervisorClient,
    SupervisorUnavailable,
    load_config,
)
from switchyard.workspace_lock import WorkspaceLockError, WorkspaceLockStore


def _make_state_dir() -> Path:
    return Path(tempfile.mkdtemp(prefix="sy-ack-", dir="/tmp")).resolve()


def _make_worker_script(path: Path, body: str) -> Path:
    path.write_text(f"#!{sys.executable}\n{body}\n", encoding="utf-8")
    os.chmod(path, 0o755)
    return path


def _write_workers_toml(path: Path, worker_bin: Path) -> Path:
    path.write_text(
        "[[workers]]\n"
        'name = "fake-agy"\n'
        'kind = "agy"\n'
        'bin_path = "' + str(worker_bin).replace("\\", "\\\\") + '"\n'
        'capabilities = ["code"]\n'
        "timeout = 10\n",
        encoding="utf-8",
    )
    return path


def _write_supervisor_toml(
    state_dir: Path,
    workspace: Path,
    workers_cfg: Path,
    *,
    default_read_bytes: int = 32,
    max_read_bytes: int = 128,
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
        f"default_read_bytes = {default_read_bytes}\n"
        f"max_read_bytes = {max_read_bytes}\n"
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
        except SupervisorUnavailable:
            time.sleep(0.02)
    proc.kill()
    proc.wait(timeout=5)
    raise RuntimeError("supervisor did not become ready")


def _stop_proc(proc: subprocess.Popen, client: SupervisorClient) -> None:
    if proc.poll() is None:
        try:
            client.stop()
        except (SupervisorUnavailable, ProtocolError):
            pass
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def test_partial_and_incremental_reads_cannot_forget_until_explicit_ack(tmp_path: Path) -> None:
    """Forgetting via partial/offset reads is rejected; incremental read + acknowledge preserves evidence."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()

    payload = "chunk-line-" * 10  # 110 bytes > default_read_bytes (32)
    worker_bin = _make_worker_script(
        tmp_path / "worker_partial.py",
        f"import sys\nsys.stdout.write({payload!r})\nsys.stdout.flush()\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg, default_read_bytes=32, max_read_bytes=128)

    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            sub = client.submit("fake-agy", "w1", "emit long output")
            job_id = sub["job_id"]
            wait_res = client.wait(job_id, timeout_seconds=5.0)
            assert wait_res["state"] == "succeeded"

            # Partial read (has_more=True) with forget=True must reject.
            with pytest.raises(ProtocolError) as exc_has_more:
                client.result(job_id, offset=0, limit=32, forget=True)
            assert exc_has_more.value.code == "incomplete_read"

            # Offset > 0 read to EOF with forget=True must also reject (skipped head).
            with pytest.raises(ProtocolError) as exc_offset:
                client.result(job_id, offset=32, limit=128, forget=True)
            assert exc_offset.value.code == "incomplete_read"

            # Job must remain visible.
            assert [j["job_id"] for j in client.list()["jobs"]] == [job_id]

            # Incremental reads retrieve complete output cleanly.
            chunks: list[str] = []
            offset = 0
            while True:
                part = client.result(job_id, offset=offset, limit=32)
                chunks.append(part["output_chunk"])
                if not part["has_more"]:
                    break
                offset = part["next_offset"]
            assert "".join(chunks) == payload

            # Explicit acknowledge forgets the job durably while preserving evidence.
            ack = client.acknowledge(job_id)
            assert ack["acknowledged"] is True
            assert ack["already_acknowledged"] is False
            assert ack["forgotten"] is True
            assert ack["acknowledged_at"]
            assert client.list()["jobs"] == []
            with pytest.raises(ProtocolError) as exc_gone:
                client.result(job_id)
            assert exc_gone.value.code == "unknown_job"
        finally:
            _stop_proc(proc, client)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_failed_output_retrieval_and_unresolved_jobs_never_forget(tmp_path: Path) -> None:
    """Failed output retrieval, active/unresolved jobs, and journal errors never forget."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()

    gate = tmp_path / "run.gate"
    worker_bin = _make_worker_script(
        tmp_path / "worker_gate.py",
        "import pathlib, sys, time\n"
        "sys.stdout.write('ok')\n"
        "sys.stdout.flush()\n"
        f"while not pathlib.Path({str(gate)!r}).exists():\n"
        "    time.sleep(0.02)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            sub = client.submit("fake-agy", "w1", "gated")
            job_id = sub["job_id"]

            # Active job cannot be acknowledged.
            with pytest.raises(ProtocolError) as exc_active:
                client.acknowledge(job_id)
            assert exc_active.value.code == "unresolved_job"

            gate.write_text("go")
            assert client.wait(job_id, timeout_seconds=5.0)["state"] == "succeeded"

            # Corrupt output log (replace .log with directory) -> result(..., forget=True) rejects!
            log_path = state_dir / "logs" / f"{job_id}.log"
            log_path.unlink()
            log_path.mkdir()
            with pytest.raises(ProtocolError) as exc_storage:
                client.result(job_id, forget=True)
            assert exc_storage.value.code == "storage_unavailable"
            assert [j["job_id"] for j in client.list()["jobs"]] == [job_id]
        finally:
            _stop_proc(proc, client)

        # Journal write failure during acknowledge fails closed without forgetting.
        sup = Supervisor(load_config(cfg_path))
        try:
            with patch.object(sup.store, "acknowledge", side_effect=sqlite3.OperationalError("disk error")):
                with pytest.raises(ProtocolError) as exc_journal:
                    sup._acknowledge({"job_id": job_id})
                assert exc_journal.value.code == "journal_unavailable"
            assert [r["job_id"] for r in sup.store.visible()] == [job_id]
        finally:
            sup.close()
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_acknowledge_retry_concurrent_restart_idempotency_and_evidence_preservation(
    tmp_path: Path,
) -> None:
    """Acknowledge is retryable across lost responses, concurrency, and restarts; preserves all evidence."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()

    run_count = tmp_path / "runs.txt"
    worker_bin = _make_worker_script(
        tmp_path / "worker_idem.py",
        "import sys\n"
        f"with open({str(run_count)!r}, 'a') as f:\n"
        "    f.write('1\\n')\n"
        "sys.stdout.write('receipted output\\n')\n"
        "sys.stdout.flush()\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        proc1, client1 = _start_supervisor_proc(cfg_path, state_dir)
        try:
            sub = client1.submit("fake-agy", "w1", "ack test", idempotency_key="ack-key-1")
            job_id = sub["job_id"]
            assert client1.wait(job_id, timeout_seconds=5.0)["state"] == "succeeded"

            # Concurrent acknowledge requests serialize cleanly; only one sets initial ack.
            barrier = threading.Barrier(2)

            def _do_ack() -> dict:
                barrier.wait(timeout=5.0)
                return client1.acknowledge(job_id)

            with ThreadPoolExecutor(max_workers=2) as pool:
                f1 = pool.submit(_do_ack)
                f2 = pool.submit(_do_ack)
                r1, r2 = f1.result(), f2.result()

            assert r1["acknowledged"] is True and r2["acknowledged"] is True
            assert sorted([r1["already_acknowledged"], r2["already_acknowledged"]]) == [False, True]
            assert r1["acknowledged_at"] == r2["acknowledged_at"]

            # Lost-response retry stays idempotent.
            r3 = client1.acknowledge(job_id)
            assert r3["already_acknowledged"] is True
            assert r3["acknowledged_at"] == r1["acknowledged_at"]
        finally:
            _stop_proc(proc1, client1)

        # Restart supervisor -> retry still succeeds idempotently and forgotten job idempotency works.
        proc2, client2 = _start_supervisor_proc(cfg_path, state_dir)
        try:
            r4 = client2.acknowledge(job_id)
            assert r4["already_acknowledged"] is True
            assert r4["acknowledged_at"] == r1["acknowledged_at"]
            assert client2.list()["jobs"] == []

            replay = client2.submit("fake-agy", "w1", "ack test", idempotency_key="ack-key-1")
            assert replay["job_id"] == job_id
            assert replay["replayed"] is True
            assert replay["created"] is False
            assert run_count.read_text(encoding="utf-8").splitlines() == ["1"]

            with pytest.raises(ProtocolError) as exc_conflict:
                client2.submit("fake-agy", "w1", "different prompt", idempotency_key="ack-key-1")
            assert exc_conflict.value.code == "idempotency_conflict"
        finally:
            _stop_proc(proc2, client2)

        # Verify job record, transition history, receipt, idempotency, and output file are all preserved.
        store = JobStore(state_dir / "dispatch.sqlite3")
        try:
            row = store.get(job_id)
            assert row is not None
            assert row["forgotten"] == 1
            assert row["acknowledged_at"] == r1["acknowledged_at"]
            assert [h["state"] for h in store.history(job_id)] == ["queued", "queued", "running", "succeeded"]
            assert store.idempotency_record("ack-key-1")["job_id"] == job_id
            assert row["receipt"] is not None
            assert (state_dir / "logs" / f"{job_id}.log").read_text(encoding="utf-8") == "receipted output\n"
        finally:
            store.close()
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_acknowledge_retry_never_releases_another_jobs_workspace_ownership(tmp_path: Path) -> None:
    """Retrying acknowledge on job-1 after job-2 claims the workspace never releases job-2's lock."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()

    gate = tmp_path / "j2.gate"
    gate_enabled = tmp_path / "j2.enabled"
    worker_bin = _make_worker_script(
        tmp_path / "worker_iso.py",
        "import pathlib, sys, time\n"
        f"if pathlib.Path({str(gate_enabled)!r}).exists():\n"
        f"    while not pathlib.Path({str(gate)!r}).exists():\n"
        "        time.sleep(0.02)\n"
        "print('ok', flush=True)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)
    lock_store = WorkspaceLockStore()

    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            s1 = client.submit("fake-agy", "w1", "job-1")
            j1 = s1["job_id"]
            assert client.wait(j1, timeout_seconds=5.0)["state"] == "succeeded"
            assert client.acknowledge(j1)["acknowledged"] is True

            # Start job-2 which claims workspace ownership and blocks on gate.
            gate_enabled.write_text("1")
            s2 = client.submit("fake-agy", "w1", "job-2")
            j2 = s2["job_id"]
            owner_before = lock_store.owner(workspace)
            assert owner_before is not None and owner_before["job_id"] == j2

            # Retrying acknowledge on j1 must NOT release j2's workspace lock!
            ack_retry = client.acknowledge(j1)
            assert ack_retry["already_acknowledged"] is True
            owner_after = lock_store.owner(workspace)
            assert owner_after is not None and owner_after["job_id"] == j2

            with pytest.raises(ProtocolError) as exc_busy:
                client.submit("fake-agy", "w1", "job-3")
            assert exc_busy.value.code == "workspace_busy"

            gate.write_text("done")
            assert client.wait(j2, timeout_seconds=5.0)["state"] == "succeeded"
            assert lock_store.owner(workspace) is None
        finally:
            _stop_proc(proc, client)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_interrupted_acknowledge_release_recovers_on_retry_and_restart_without_duplicates(
    tmp_path: Path,
) -> None:
    """Interrupted release after acknowledge commits resumes safely on retry and supervisor restart."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()

    worker_bin = _make_worker_script(tmp_path / "worker_rec.py", "print('done', flush=True)\n")
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)
    lock_store = WorkspaceLockStore()

    try:
        # Case A: Release fails after acknowledge commits -> retry resumes release and preserves timestamp.
        sup = Supervisor(load_config(cfg_path))
        try:
            lock_store.acquire(
                workspace, "job-ack-retry", state_dir=state_dir, state_db=state_dir / "dispatch.sqlite3", supervisor_generation="g1"
            )
            own = lock_store.owner(workspace)
            assert own is not None
            sup.store.create(
                "job-ack-retry", "fake-agy", "w1", workspace.resolve(), "p",
                workspace_id=own["workspace_id"],
                workspace_lock_domain=own["lock_domain"],
            )
            sup.store.transition("job-ack-retry", "succeeded", "", False, "done")

            with patch.object(sup.workspace_locks, "release", side_effect=WorkspaceLockError("disk hiccup")):
                with pytest.raises(ProtocolError) as exc_rel:
                    sup._acknowledge({"job_id": "job-ack-retry"})
                assert exc_rel.value.code == "workspace_unavailable"

            row_mid = sup.store.get("job-ack-retry")
            assert row_mid is not None and row_mid["forgotten"] == 1
            orig_ack_at = row_mid["acknowledged_at"]
            assert orig_ack_at is not None
            assert lock_store.owner(workspace) is not None

            # Retry resumes release, preserves original acknowledged_at, and records 1 recovery audit.
            resumed = sup._acknowledge({"job_id": "job-ack-retry"})
            assert resumed["already_acknowledged"] is True
            assert resumed["ownership_released"] is True
            assert resumed["acknowledged_at"] == orig_ack_at
            assert lock_store.owner(workspace) is None
            assert len(sup.store.ownership_recoveries("job-ack-retry")) == 1

            # Second retry after release is a no-op with no duplicate audit.
            again = sup._acknowledge({"job_id": "job-ack-retry"})
            assert again["already_acknowledged"] is True
            assert again["ownership_released"] is False
            assert again["acknowledged_at"] == orig_ack_at
            assert len(sup.store.ownership_recoveries("job-ack-retry")) == 1

            # Ownership replacement: if another job owns workspace, retrying old ack never releases it!
            lock_store.acquire(
                workspace, "job-replacement", state_dir=state_dir, state_db=state_dir / "dispatch.sqlite3", supervisor_generation="g1"
            )
            rep_retry = sup._acknowledge({"job_id": "job-ack-retry"})
            assert rep_retry["already_acknowledged"] is True
            assert rep_retry["ownership_released"] is False
            assert lock_store.owner(workspace)["job_id"] == "job-replacement"
            lock_store.release(workspace, "job-replacement", state_db=state_dir / "dispatch.sqlite3")
        finally:
            sup.close()

        # Case B: Supervisor restart recovers stranded ownership for an already-acknowledged job.
        sup2_prep = Supervisor(load_config(cfg_path))
        try:
            own2 = lock_store.acquire(
                workspace, "job-ack-restart", state_dir=state_dir, state_db=state_dir / "dispatch.sqlite3", supervisor_generation="g2"
            )
            sup2_prep.store.create(
                "job-ack-restart", "fake-agy", "w1", workspace.resolve(), "p",
                workspace_id=own2.workspace_id,
                workspace_lock_domain=own2.lock_domain,
            )
            sup2_prep.store.transition("job-ack-restart", "succeeded", "", False, "done")
            with patch.object(sup2_prep.workspace_locks, "release", side_effect=WorkspaceLockError("crash window")):
                with pytest.raises(ProtocolError):
                    sup2_prep._acknowledge({"job_id": "job-ack-restart"})
            assert lock_store.owner(workspace) is not None
            orig_ts2 = sup2_prep.store.get("job-ack-restart")["acknowledged_at"]
        finally:
            sup2_prep.close()

        sup2_restart = Supervisor(load_config(cfg_path))
        try:
            assert lock_store.owner(workspace) is None
            assert sup2_restart.store.get("job-ack-restart")["acknowledged_at"] == orig_ts2
            assert len(sup2_restart.store.ownership_recoveries("job-ack-restart")) == 1
        finally:
            sup2_restart.close()
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_legacy_result_forget_does_not_hide_job_if_response_construction_fails(
    tmp_path: Path,
) -> None:
    """result(forget=True) must not mark a job forgotten if building/validating the response fails."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()

    worker_bin = _make_worker_script(tmp_path / "worker_res.py", "print('ok', flush=True)\n")
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    try:
        sup = Supervisor(load_config(cfg_path))
        try:
            sup.store.create("job-late-err", "fake-agy", "w1", workspace.resolve(), "p")
            sup.store.transition("job-late-err", "succeeded", "ok\n", False, "done")
            with patch.object(sup.store, "history", side_effect=sqlite3.OperationalError("late read error")):
                with pytest.raises(sqlite3.OperationalError):
                    sup._result({"job_id": "job-late-err", "forget": True})
            row = sup.store.get("job-late-err")
            assert row is not None and row["forgotten"] == 0
            assert [r["job_id"] for r in sup.store.visible()] == ["job-late-err"]
        finally:
            sup.close()
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)
