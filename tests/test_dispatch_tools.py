"""Dispatch uses explicit targets and per-worktree exclusion; never runs real agents."""
import asyncio
import json
from pathlib import Path
import shutil
from unittest.mock import AsyncMock, patch

import pytest

from switchyard.agy_worker import AgyWorker
from switchyard.copilot_worker import CopilotWorker
from switchyard.qoder_worker import QoderWorker
from switchyard.dispatch_tools import DispatchBridge, build_server, MAX_OUTPUT
from switchyard.models import Result, Task
from switchyard.registry import WorkerRegistry


def setup(tmp_path):
    root = tmp_path / "pipebridge-task"
    root.mkdir()
    (root / ".git").mkdir()
    worker = AgyWorker("agy", {"coding"})
    registry = WorkerRegistry()
    registry.register(worker)
    return DispatchBridge(registry, {"pipebridge": root, "alias": root}, tmp_path / "jobs.sqlite3"), worker, root


@pytest.mark.asyncio
async def test_explicit_dispatch_result_and_forget(tmp_path):
    bridge, worker, root = setup(tmp_path)
    worker.execute = AsyncMock(return_value=Result(output="report", worker_name="agy", termination_verified=True))
    submitted = await bridge.submit("agy", "pipebridge", "fix the test")
    await bridge.jobs[submitted["job_id"]].task
    task = worker.execute.call_args.args[0]
    assert task.working_directory == str(root)
    assert task.prompt == "fix the test"
    report = bridge.result(submitted["job_id"], forget=True)
    assert report["state"] == "succeeded" and report["output"] == "report"
    with pytest.raises(ValueError):
        bridge.result(submitted["job_id"])


@pytest.mark.asyncio
async def test_reject_unknown_target_and_busy_alias_without_dispatch(tmp_path):
    bridge, worker, root = setup(tmp_path)
    event = asyncio.Event()
    async def waiting(task):
        await event.wait()
        return Result(output="done", worker_name="agy", termination_verified=True)
    worker.execute = AsyncMock(side_effect=waiting)
    for args in [("unknown", "pipebridge", "x"), ("agy", "../escape", "x"),
                 ("agy", "pipebridge", ""), ("agy", "pipebridge", "x" * 32769)]:
        with pytest.raises(ValueError):
            await bridge.submit(*args)
    worker.execute.assert_not_called()
    job = await bridge.submit("agy", "pipebridge", "x")
    with pytest.raises(ValueError, match="active"):
        await bridge.submit("agy", "alias", "duplicate")
    with pytest.raises(ValueError):
        bridge.result(job["job_id"], forget=True)
    event.set()
    await bridge.jobs[job["job_id"]].task
    assert not bridge.busy


@pytest.mark.asyncio
async def test_failure_and_output_bound_release_workspace(tmp_path):
    bridge, worker, root = setup(tmp_path)
    worker.execute = AsyncMock(return_value=Result(output="x" * (MAX_OUTPUT+1), worker_name="agy", success=False, termination_verified=True))
    job = await bridge.submit("agy", "pipebridge", "x")
    await bridge.jobs[job["job_id"]].task
    result = bridge.result(job["job_id"])
    assert result["state"] == "failed" and result["truncated"]
    assert len(result["output"]) == MAX_OUTPUT and not bridge.busy


@pytest.mark.asyncio
async def test_unavailable_worker_and_removed_workspace(tmp_path):
    bridge, worker, root = setup(tmp_path)
    worker.available = False
    with pytest.raises(ValueError):
        await bridge.submit("agy", "pipebridge", "x")
    worker.available = True
    shutil.rmtree(root / ".git")
    with pytest.raises(ValueError):
        await bridge.submit("agy", "pipebridge", "x")


@pytest.mark.asyncio
async def test_dispatch_server_separate_tool_surface(tmp_path):
    bridge, _, _ = setup(tmp_path)
    tools = await build_server(bridge).list_tools()
    assert {t.name for t in tools} == {"dispatch_targets", "dispatch_submit", "dispatch_result", "dispatch_jobs"}
    submit = next(t for t in tools if t.name == "dispatch_submit")
    assert submit.annotations.read_only_hint is False
    assert set(submit.input_schema["properties"]) == {"worker", "workspace", "prompt"}


@pytest.mark.asyncio
@pytest.mark.parametrize("cls", [AgyWorker, CopilotWorker, QoderWorker])
async def test_real_stub_worker_receives_cwd_and_literal_prompt(tmp_path, cls):
    script = tmp_path / "stub"
    script.write_text("#!/usr/bin/env python3\nimport os,sys,json\nprint(json.dumps({'response':os.getcwd(),'result':os.getcwd(),'argv':sys.argv[1:]}))\n")
    script.chmod(0o700)
    worker = cls("stub", {"coding"}, bin_path=str(script))
    prompt = "literal $(touch SHOULD_NOT_EXIST) ' quoted"
    result = await worker.execute(Task(prompt=prompt, working_directory=str(tmp_path)))
    assert result.success
    assert str(tmp_path) in result.output
    assert not (tmp_path / "SHOULD_NOT_EXIST").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("cls", [AgyWorker, CopilotWorker, QoderWorker])
async def test_worker_cancellation_reaps_child(tmp_path, cls):
    worker = cls("stub", {"coding"})
    process = AsyncMock()
    process.returncode = None
    process.kill = __import__("unittest.mock", fromlist=["Mock"]).Mock()
    process.communicate.side_effect = asyncio.CancelledError
    with patch("asyncio.create_subprocess_exec", return_value=process):
        with pytest.raises(asyncio.CancelledError):
            await worker.execute(Task(prompt="x", working_directory=str(tmp_path)))
    process.kill.assert_called_once()
    process.wait.assert_awaited_once()


@pytest.mark.asyncio
async def test_interrupted_job_quarantines_workspace_after_reopen(tmp_path):
    bridge, worker, root = setup(tmp_path)
    started = asyncio.Event()

    async def waiting(task):
        started.set()
        await asyncio.Event().wait()

    worker.execute = AsyncMock(side_effect=waiting)
    submitted = await bridge.submit("agy", "pipebridge", "x")
    job_id = submitted["job_id"]
    await started.wait()
    with pytest.raises(ValueError, match="another dispatch server"):
        DispatchBridge(bridge.registry, {"pipebridge": root}, tmp_path / "jobs.sqlite3")
    bridge.jobs[job_id].task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await bridge.jobs[job_id].task
    bridge.close()
    recovered = DispatchBridge(bridge.registry, {"renamed": root}, tmp_path / "jobs.sqlite3")
    try:
        assert recovered.result(job_id)["state"] == "interrupted"
        with pytest.raises(ValueError, match="active"):
            await recovered.submit("agy", "renamed", "retry")
        with pytest.raises(ValueError, match="unresolved"):
            recovered.result(job_id, forget=True)
        worker.execute.assert_awaited_once()
    finally:
        recovered.close()


@pytest.mark.asyncio
async def test_forget_preserves_journal_but_hides_result_across_restart(tmp_path):
    bridge, worker, root = setup(tmp_path)
    worker.execute = AsyncMock(return_value=Result(output="evidence", worker_name="agy", termination_verified=True))
    job_id = (await bridge.submit("agy", "pipebridge", "x"))["job_id"]
    await bridge.jobs[job_id].task
    bridge.result(job_id, forget=True)
    bridge.close()
    recovered = DispatchBridge(bridge.registry, {"pipebridge": root}, tmp_path / "jobs.sqlite3")
    try:
        assert recovered.list_jobs() == {"jobs": [], "journal_healthy": True}
        with pytest.raises(ValueError):
            recovered.result(job_id)
        row = recovered.store.db.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        assert row["output"] == "evidence" and row["forgotten"] == 1
        assert [event["state"] for event in recovered.store.history(job_id)] == ["queued", "running", "succeeded"]
    finally:
        recovered.close()


@pytest.mark.asyncio
async def test_persistence_failure_prevents_worker_invocation(tmp_path):
    bridge, worker, root = setup(tmp_path)
    worker.execute = AsyncMock()
    try:
        with patch.object(bridge.store, "create", side_effect=OSError("disk failure")):
            with pytest.raises(OSError, match="disk failure"):
                await bridge.submit("agy", "pipebridge", "x")
        assert not bridge.jobs and not bridge.busy
        worker.execute.assert_not_awaited()
    finally:
        bridge.close()


@pytest.mark.asyncio
async def test_failed_report_and_assignment_survive_restart(tmp_path):
    bridge, worker, root = setup(tmp_path)
    worker.execute = AsyncMock(return_value=Result(output="failure evidence", worker_name="agy", success=False, termination_verified=True))
    job_id = (await bridge.submit("agy", "pipebridge", "original prompt"))["job_id"]
    await bridge.jobs[job_id].task
    bridge.close()
    recovered = DispatchBridge(bridge.registry, {"pipebridge": root}, tmp_path / "jobs.sqlite3")
    try:
        result = recovered.result(job_id)
        assert result["state"] == "failed" and result["output"] == "failure evidence"
        row = recovered.store.db.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        assert row["prompt"] == "original prompt" and row["root"] == str(root)
        assert row["created_at"] <= row["updated_at"]
        assert not recovered.busy
    finally:
        recovered.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("failed_state", ["running", "succeeded"])
async def test_transition_write_failure_is_unknown_and_quarantined(tmp_path, failed_state):
    bridge, worker, root = setup(tmp_path)
    worker.execute = AsyncMock(return_value=Result(output="report", worker_name="agy", termination_verified=True))
    original = bridge.store.transition

    def transition(job_id, state, *args, **kwargs):
        if state == failed_state:
            raise OSError("disk fault")
        return original(job_id, state, *args, **kwargs)

    try:
        with patch.object(bridge.store, "transition", side_effect=transition):
            job_id = (await bridge.submit("agy", "pipebridge", "x"))["job_id"]
            await bridge.jobs[job_id].task
        result = bridge.result(job_id)
        assert result["state"] == "unknown" and not result["state_persisted"]
        assert not result["journal_healthy"]
        assert bridge.list_jobs()["jobs"][0]["state"] == "unknown"
        assert root in bridge.busy
        assert worker.execute.await_count == (1 if failed_state == "succeeded" else 0)
        with pytest.raises(ValueError, match="journal unhealthy"):
            await bridge.submit("agy", "alias", "retry")
    finally:
        bridge.close()


@pytest.mark.asyncio
async def test_cancel_before_worker_coroutine_starts(tmp_path):
    bridge, worker, root = setup(tmp_path)
    worker.execute = AsyncMock()
    try:
        job_id = (await bridge.submit("agy", "pipebridge", "x"))["job_id"]
        bridge.jobs[job_id].task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await bridge.jobs[job_id].task
        assert bridge.result(job_id)["state"] == "interrupted"
        worker.execute.assert_not_awaited()
        assert root in bridge.busy
    finally:
        bridge.close()
