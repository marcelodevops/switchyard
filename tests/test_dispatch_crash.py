"""Force-kill the dispatch owner while a real local stub worker is running."""
import asyncio
import os
import signal
import subprocess
import sys
import time

import pytest

from switchyard.agy_worker import AgyWorker
from switchyard.dispatch_tools import DispatchBridge
from switchyard.registry import WorkerRegistry


@pytest.mark.asyncio
async def test_sigkill_recovery_preserves_unknown_assignment_and_never_replays(tmp_path):
    root = tmp_path / "worktree"
    root.mkdir()
    (root / ".git").mkdir()
    marker = tmp_path / "started"
    binary = tmp_path / "worker"
    binary.write_text(
        "#!/usr/bin/env python3\n"
        "import os,time,pathlib\n"
        f"pathlib.Path({str(marker)!r}).write_text(str(os.getpid()))\n"
        "time.sleep(20)\n"
    )
    binary.chmod(0o700)
    db = tmp_path / "jobs.sqlite3"
    script = """
import asyncio, sys
from pathlib import Path
from switchyard.agy_worker import AgyWorker
from switchyard.dispatch_tools import DispatchBridge
from switchyard.registry import WorkerRegistry
async def main():
    root, db, binary = map(Path, sys.argv[1:])
    registry = WorkerRegistry()
    registry.register(AgyWorker("agy", {"coding"}, bin_path=str(binary)))
    bridge = DispatchBridge(registry, {"task": root}, db)
    print((await bridge.submit("agy", "task", "original task"))["job_id"], flush=True)
    await asyncio.Event().wait()
asyncio.run(main())
"""
    server = subprocess.Popen(
        [sys.executable, "-c", script, str(root), str(db), str(binary)],
        stdout=subprocess.PIPE, text=True, start_new_session=True,
    )
    try:
        deadline = time.monotonic() + 10
        while not marker.exists() or not marker.read_text():
            assert server.poll() is None
            assert time.monotonic() < deadline
            await asyncio.sleep(.02)
        job_id = server.stdout.readline().strip()
        worker_pid = int(marker.read_text())
        server.kill()
        assert server.wait(timeout=5) == -signal.SIGKILL
        os.kill(worker_pid, 0)  # Worker really survived its owner.
        registry = WorkerRegistry()
        registry.register(AgyWorker("agy", {"coding"}, bin_path=str(binary)))
        bridge = DispatchBridge(registry, {"renamed": root}, db)
        try:
            result = bridge.result(job_id)
            assert result["state"] == "unknown"
            assert result["verified"] is False
            assert [event["state"] for event in result["history"]] == ["queued", "running", "unknown"]
            assert bridge.list_jobs()["jobs"][0]["job_id"] == job_id
            with pytest.raises(ValueError, match="active"):
                await bridge.submit("agy", "renamed", "retry")
            assert marker.read_text() == str(worker_pid)
        finally:
            bridge.close()
    finally:
        # Child belongs to the isolated test process group, never a real agent.
        try:
            os.killpg(server.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        server.wait(timeout=5)
        server.stdout.close()
