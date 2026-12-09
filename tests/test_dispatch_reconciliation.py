"""Regression tests for P0.2 durable, operator-controlled job reconciliation."""
import asyncio
import sqlite3
from unittest.mock import AsyncMock, patch

import pytest

from switchyard.agy_worker import AgyWorker
from switchyard.dispatch_tools import DispatchBridge, MAX_EVIDENCE, build_server
from switchyard.models import Result
from switchyard.registry import WorkerRegistry


def setup(tmp_path):
    root = tmp_path / "pipebridge-task"
    root.mkdir()
    (root / ".git").write_text("gitdir: synthetic")
    worker = AgyWorker("agy", {"coding"})
    registry = WorkerRegistry()
    registry.register(worker)
    db = tmp_path / "jobs.sqlite3"
    return DispatchBridge(registry, {"pipebridge": root, "alias": root}, db), worker, root, db


async def create_interrupted_job(bridge, worker, prompt="original task"):
    started = asyncio.Event()

    async def waiting(task):
        started.set()
        await asyncio.Event().wait()

    worker.execute = AsyncMock(side_effect=waiting)
    job_id = (await bridge.submit("agy", "pipebridge", prompt))["job_id"]
    await started.wait()
    bridge.jobs[job_id].task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await bridge.jobs[job_id].task
    return job_id


@pytest.mark.asyncio
async def test_successful_reconciliation_for_interrupted_unknown_and_orphaned_jobs(tmp_path):
    bridge, worker, root, db = setup(tmp_path)
    try:
        # 1. Interrupted job
        job_id = await create_interrupted_job(bridge, worker)
        assert root in bridge.busy
        worker.execute.reset_mock()

        reconciled = bridge.reconcile(
            job_id,
            decision="confirmed_stopped",
            evidence="process_list showed no active agy worker; git status clean",
            reason="operator verified worker exited after cancellation",
        )
        assert reconciled["job_id"] == job_id
        assert reconciled["prior_state"] == "interrupted"
        assert reconciled["state"] == "reconciled"
        assert reconciled["decision"] == "confirmed_stopped"
        assert reconciled["workspace_released"] is True
        assert reconciled["verified"] is False
        assert reconciled["journal_healthy"] is True
        assert root not in bridge.busy
        worker.execute.assert_not_awaited()

        # 2. Unknown job (e.g. after restart)
        bridge.store.create("unknown-job", "agy", "pipebridge", root, "prompt")
        bridge.store.transition("unknown-job", "unknown", "partial output", False, "server crashed")
        bridge.close()

        bridge = DispatchBridge(bridge.registry, {"pipebridge": root}, db)
        assert root in bridge.busy
        res_unknown = bridge.reconcile(
            "unknown-job",
            decision="completed_externally",
            evidence="git log shows commit abc123; worker pid 9999 not running",
            reason="execution finished before crash; requires independent review",
        )
        assert res_unknown["prior_state"] == "unknown"
        assert res_unknown["state"] == "reconciled"
        assert res_unknown["verified"] is False
        assert bridge.result("unknown-job")["verified"] is False
        assert root not in bridge.busy

        # 3. Future orphaned state
        bridge.store.create("orphaned-job", "agy", "pipebridge", root, "prompt")
        bridge.store.transition("orphaned-job", "orphaned", "", False, "heartbeat expired")
        bridge.close()

        bridge = DispatchBridge(bridge.registry, {"pipebridge": root}, db)
        assert root in bridge.busy
        res_orphaned = bridge.reconcile(
            "orphaned-job",
            decision="abandoned",
            evidence="worker process terminated; worktree reset by operator",
            reason="abandoning orphaned job",
        )
        assert res_orphaned["prior_state"] == "orphaned"
        assert res_orphaned["state"] == "reconciled"
        assert root not in bridge.busy
    finally:
        bridge.close()


@pytest.mark.asyncio
async def test_reconciliation_rejects_missing_or_invalid_evidence_and_inputs(tmp_path):
    bridge, worker, root, _ = setup(tmp_path)
    try:
        job_id = await create_interrupted_job(bridge, worker)

        for bad_evidence in ("", "   \n\t  ", None, 123, "x" * (MAX_EVIDENCE + 1)):
            with pytest.raises(ValueError):
                bridge.reconcile(job_id, "confirmed_stopped", bad_evidence, "valid reason")
            assert bridge.result(job_id)["state"] == "interrupted"
            assert root in bridge.busy

        for bad_reason in ("", "  ", None, 42):
            with pytest.raises(ValueError):
                bridge.reconcile(job_id, "confirmed_stopped", "pid not running", bad_reason)
            assert bridge.result(job_id)["state"] == "interrupted"
            assert root in bridge.busy

        for bad_decision in ("", "verified", "retry", "succeeded", None):
            with pytest.raises(ValueError):
                bridge.reconcile(job_id, bad_decision, "pid not running", "valid reason")
            assert bridge.result(job_id)["state"] == "interrupted"
            assert root in bridge.busy

        assert bridge.store.reconciliation(job_id) is None
    finally:
        bridge.close()


@pytest.mark.asyncio
async def test_reconciliation_rejects_active_and_terminal_jobs(tmp_path):
    bridge, worker, root, _ = setup(tmp_path)
    started = asyncio.Event()
    release = asyncio.Event()

    async def waiting(task):
        started.set()
        await release.wait()
        return Result(output="done", worker_name="agy")

    worker.execute = AsyncMock(side_effect=waiting)
    try:
        job_id = (await bridge.submit("agy", "pipebridge", "active task"))["job_id"]
        # Queued state (before coroutine starts)
        with pytest.raises(ValueError, match="active"):
            bridge.reconcile(job_id, "abandoned", "evidence", "reason")

        await started.wait()
        # Running state
        with pytest.raises(ValueError, match="active"):
            bridge.reconcile(job_id, "abandoned", "evidence", "reason")
        assert root in bridge.busy

        release.set()
        await bridge.jobs[job_id].task
        # Terminal succeeded state does not require reconciliation
        with pytest.raises(ValueError, match="does not require reconciliation"):
            bridge.reconcile(job_id, "abandoned", "evidence", "reason")
    finally:
        bridge.close()


@pytest.mark.asyncio
async def test_reconciliation_persists_across_server_restarts(tmp_path):
    bridge, worker, root, db = setup(tmp_path)
    job_id = await create_interrupted_job(bridge, worker, prompt="persistent prompt")
    bridge.reconcile(
        job_id,
        decision="confirmed_stopped",
        evidence="ps confirmed pid gone; git diff empty",
        reason="safe to release",
    )
    bridge.close()

    recovered = DispatchBridge(bridge.registry, {"renamed": root}, db)
    try:
        assert root not in recovered.busy
        assert [j["job_id"] for j in recovered.list_jobs()["jobs"]] == [job_id]
        result = recovered.result(job_id)
        assert result["state"] == "reconciled"
        assert result["verified"] is False
        assert result["reconciliation"]["decision"] == "confirmed_stopped"
        assert result["reconciliation"]["evidence"] == "ps confirmed pid gone; git diff empty"
        assert result["reconciliation"]["reason"] == "safe to release"
        assert result["reconciliation"]["prior_state"] == "interrupted"
        assert result["reconciliation"]["reconciled_at"]

        # Reconciled job can be forgotten while preserving durable journal records
        recovered.result(job_id, forget=True)
        assert recovered.list_jobs()["jobs"] == []
        assert recovered.store.reconciliation(job_id)["decision"] == "confirmed_stopped"
    finally:
        recovered.close()


@pytest.mark.asyncio
async def test_reconciliation_database_transaction_failure_keeps_quarantine(tmp_path):
    bridge, worker, root, _ = setup(tmp_path)
    try:
        job_id = await create_interrupted_job(bridge, worker)

        with patch.object(bridge.store, "reconcile", side_effect=sqlite3.OperationalError("disk I/O error")):
            with pytest.raises(sqlite3.OperationalError, match="disk I/O error"):
                bridge.reconcile(job_id, "abandoned", "pid gone", "db fault test")

        assert bridge.journal_healthy is False
        assert bridge.result(job_id)["state"] == "interrupted"
        assert root in bridge.busy

        # Subsequent reconciliation is rejected when journal health is compromised
        with pytest.raises(ValueError, match="journal unhealthy"):
            bridge.reconcile(job_id, "abandoned", "pid gone", "retry after fault")
    finally:
        bridge.close()


@pytest.mark.asyncio
async def test_workspace_available_for_new_dispatch_after_reconciliation(tmp_path):
    bridge, worker, root, _ = setup(tmp_path)
    try:
        job_id = await create_interrupted_job(bridge, worker)
        with pytest.raises(ValueError, match="active"):
            await bridge.submit("agy", "alias", "blocked while quarantined")

        bridge.reconcile(
            job_id,
            decision="confirmed_stopped",
            evidence="checked process table; no worker running",
            reason="quarantine cleared",
        )
        assert root not in bridge.busy

        worker.execute = AsyncMock(return_value=Result(output="fresh run", worker_name="agy"))
        next_job = await bridge.submit("agy", "alias", "new authorized task")
        await bridge.jobs[next_job["job_id"]].task
        assert bridge.result(next_job["job_id"])["state"] == "succeeded"
        assert bridge.result(next_job["job_id"])["output"] == "fresh run"
    finally:
        bridge.close()


@pytest.mark.asyncio
async def test_repeated_reconciliation_requests_are_rejected(tmp_path):
    bridge, worker, root, _ = setup(tmp_path)
    try:
        job_id = await create_interrupted_job(bridge, worker)
        first = bridge.reconcile(
            job_id,
            decision="confirmed_stopped",
            evidence="first evidence",
            reason="first reason",
        )
        with pytest.raises(ValueError, match="already reconciled"):
            bridge.reconcile(
                job_id,
                decision="abandoned",
                evidence="second evidence",
                reason="second reason",
            )
        rec = bridge.store.reconciliation(job_id)
        assert rec["decision"] == "confirmed_stopped"
        assert rec["evidence"] == "first evidence"
        assert rec["reconciled_at"] == first["reconciled_at"]
        assert [e["state"] for e in bridge.store.history(job_id)] == [
            "queued", "running", "interrupted", "reconciled",
        ]
    finally:
        bridge.close()


@pytest.mark.asyncio
async def test_reconciliation_preserves_original_job_history_and_worker_report(tmp_path):
    bridge, worker, root, db = setup(tmp_path)
    bridge.store.create("job-with-report", "agy", "pipebridge", root, "original prompt text")
    bridge.store.transition("job-with-report", "running", "", False, "worker invocation starting")
    bridge.store.transition(
        "job-with-report", "unknown", "partial worker report", True, "journal fault after report"
    )
    bridge.close()

    recovered = DispatchBridge(bridge.registry, {"pipebridge": root}, db)
    try:
        recovered.reconcile(
            "job-with-report",
            decision="completed_externally",
            evidence="verified git commit and exited process",
            reason="reconciling with preserved report",
        )
        result = recovered.result("job-with-report")
        assert result["worker"] == "agy"
        assert result["workspace"] == "pipebridge"
        assert result["output"] == "partial worker report"
        assert result["truncated"] is True
        assert result["verified"] is False
        assert [e["state"] for e in result["history"]] == ["queued", "running", "unknown", "reconciled"]

        row = recovered.store.db.execute("SELECT * FROM jobs WHERE job_id=?", ("job-with-report",)).fetchone()
        assert row["prompt"] == "original prompt text"
        assert row["root"] == str(root)
        assert row["output"] == "partial worker report"
        assert row["truncated"] == 1
    finally:
        recovered.close()


@pytest.mark.asyncio
async def test_reconciliation_does_not_execute_another_task_and_exposes_mcp_tool(tmp_path):
    bridge, worker, root, _ = setup(tmp_path)
    try:
        job_id = await create_interrupted_job(bridge, worker)
        worker.execute = AsyncMock()
        server = build_server(bridge)
        tools = {t.name: t for t in await server.list_tools()}
        assert "dispatch_reconcile" in tools
        assert set(tools["dispatch_reconcile"].input_schema["properties"]) == {
            "job_id", "decision", "evidence", "reason",
        }

        bridge.reconcile(
            job_id,
            decision="abandoned",
            evidence="no child processes; git status clean",
            reason="operator reconciled",
        )
        worker.execute.assert_not_awaited()
        assert len(bridge.jobs) == 1
        assert bridge.jobs[job_id].task.done()
    finally:
        bridge.close()
