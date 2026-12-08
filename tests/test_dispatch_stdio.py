"""Real MCP stdio round trip, using a local fake Codex executable (no model call)."""
import asyncio
import json
import os
from pathlib import Path
import sys

import pytest
from mcp.client.session import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client


def payload(result):
    value = result.model_dump(by_alias=True)
    assert not value.get("isError"), value
    return value.get("structuredContent") or json.loads(value["content"][0]["text"])


@pytest.mark.asyncio
async def test_stdio_submit_and_poll_returns_background_result(tmp_path):
    root = tmp_path / "worktree"
    root.mkdir()
    (root / ".git").mkdir()
    binary = tmp_path / "fake_codex"
    binary.write_text("""#!/usr/bin/env python3
import sys,json
prompt = sys.stdin.read()
print(json.dumps({'type':'item.completed','item':{'type':'agent_message','text':'STUB_OK:'+prompt}}))
print(json.dumps({'type':'turn.completed'}))
""")
    binary.chmod(0o700)
    workers = tmp_path / "workers.toml"
    workers.write_text(
        '[[workers]]\nname="codex"\nkind="codex"\ncapabilities=["coding"]\n'
        + "bin_path=" + json.dumps(str(binary)) + "\n")
    workspaces = tmp_path / "workspaces.toml"
    workspaces.write_text("[workspaces]\npipebridge=" + json.dumps(str(root)) + "\n")
    source = str(Path(__file__).resolve().parents[1] / "src")
    params = StdioServerParameters(command=sys.executable,
        args=["-m","switchyard.dispatch_tools","--workers",str(workers),"--workspaces",str(workspaces),"--state-db",str(tmp_path / "jobs.sqlite3")],
        env={**os.environ, "PYTHONPATH":source})
    async def roundtrip():
        async with stdio_client(params) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                targets = payload(await session.call_tool("dispatch_targets", {}))
                assert targets["workspaces"] == ["pipebridge"]
                submitted = payload(await session.call_tool("dispatch_submit",
                    {"worker":"codex","workspace":"pipebridge","prompt":"literal $(x)"}))
                for _ in range(100):
                    result = payload(await session.call_tool("dispatch_result",
                        {"job_id":submitted["job_id"]}))
                    if result["state"] not in ("queued", "running"):
                        assert result["state"] == "succeeded"
                        assert result["output"] == "STUB_OK:literal $(x)"
                        return submitted["job_id"]
                    await asyncio.sleep(0.02)
                pytest.fail("background job did not complete")
    job_id = await asyncio.wait_for(roundtrip(), timeout=15)
    # A completely new server process must recover the same record.
    async with stdio_client(params) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            jobs = payload(await session.call_tool("dispatch_jobs", {}))
            assert [job["job_id"] for job in jobs["jobs"]] == [job_id]
            result = payload(await session.call_tool("dispatch_result", {"job_id": job_id}))
            assert result["state"] == "succeeded"
            assert result["output"] == "STUB_OK:literal $(x)"
            assert result["verified"] is False
            assert [event["state"] for event in result["history"]] == ["queued", "running", "succeeded"]
