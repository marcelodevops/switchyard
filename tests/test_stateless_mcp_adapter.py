"""Real MCP stdio + supervisor process integration tests for P1.7a."""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch

from mcp import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client
import pytest

from switchyard.supervisor import (
    ProtocolError,
    SupervisorClient,
    SupervisorUnavailable,
    load_config,
)
from switchyard.supervisor_mcp import (
    SupervisorAdapterError,
    SupervisorDispatchAdapter,
    build_supervisor_server,
)


def _make_state_dir() -> Path:
    return Path(tempfile.mkdtemp(prefix="sy-mcp-", dir="/tmp")).resolve()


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


def _mcp_params(module: str, socket_path: Path, state_dir: Path) -> StdioServerParameters:
    src_root = str(Path(__file__).resolve().parents[1] / "src")
    env = {**os.environ, "PYTHONPATH": src_root}
    return StdioServerParameters(
        command=sys.executable,
        args=[
            "-m",
            module,
            "--supervisor-socket",
            str(socket_path),
            "--supervisor-state-dir",
            str(state_dir),
        ],
        env=env,
    )


def _parse_tool_json(result) -> dict:
    assert not result.is_error, f"unexpected MCP tool error: {result.content}"
    return json.loads(result.content[0].text)


@pytest.mark.asyncio
async def test_mcp_restart_while_worker_running_and_idempotent_replay(tmp_path: Path) -> None:
    """Worker continues when MCP disconnects; restarted MCP retrieves result and preserves idempotency."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()

    gate = tmp_path / "worker.gate"
    run_count = tmp_path / "runs.txt"
    worker_bin = _make_worker_script(
        tmp_path / "worker_gated.py",
        "import pathlib, sys, time\n"
        f"with open({str(run_count)!r}, 'a') as f:\n"
        "    f.write('1\\n')\n"
        "sys.stdout.write('before-disconnect\\n')\n"
        "sys.stdout.flush()\n"
        f"while not pathlib.Path({str(gate)!r}).exists():\n"
        "    time.sleep(0.02)\n"
        "sys.stdout.write('after-reconnect\\n')\n"
        "sys.stdout.flush()\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)
    cfg = load_config(cfg_path)

    proc, client = _start_supervisor_proc(cfg_path, state_dir)
    try:
        # Session 1: submit a gated job via switchyard.supervisor_mcp, then disconnect MCP.
        async with stdio_client(_mcp_params("switchyard.supervisor_mcp", cfg.socket_path, state_dir)) as (r1, w1):
            async with ClientSession(r1, w1) as session1:
                await session1.initialize()
                tools = {t.name for t in (await session1.list_tools()).tools}
                assert "dispatch_reconcile" not in tools
                assert {"dispatch_health", "dispatch_targets", "dispatch_jobs", "dispatch_submit", "dispatch_wait", "dispatch_result", "dispatch_acknowledge"} <= tools

                health = _parse_tool_json(await session1.call_tool("dispatch_health", {}))
                assert health["connected"] is True
                assert health["supervisor_available"] is True
                assert health["journal_healthy"] is True

                targets = _parse_tool_json(await session1.call_tool("dispatch_targets", {}))
                assert any(w["name"] == "fake-agy" for w in targets["workers"])
                assert "w1" in targets["workspaces"]

                sub = _parse_tool_json(
                    await session1.call_tool(
                        "dispatch_submit",
                        {
                            "worker": "fake-agy",
                            "workspace": "w1",
                            "prompt": "survive mcp restart",
                            "idempotency_key": "mcp-restart-1",
                        },
                    )
                )
                job_id = sub["job_id"]
                assert sub["created"] is True

        # MCP #1 is now closed while the worker is still running. Let the worker finish.
        gate.write_text("go", encoding="utf-8")

        # Session 2: connect a fresh MCP server via opt-in switchyard.dispatch_tools --supervisor-socket.
        async with stdio_client(_mcp_params("switchyard.dispatch_tools", cfg.socket_path, state_dir)) as (r2, w2):
            async with ClientSession(r2, w2) as session2:
                await session2.initialize()
                waited = _parse_tool_json(
                    await session2.call_tool("dispatch_wait", {"job_id": job_id, "timeout_seconds": 5.0})
                )
                assert waited["state"] == "succeeded"
                assert waited["verified"] is False
                # Collector flushes asynchronously after worker exit; read via dispatch_result.
                full_output = waited["output"]
                deadline = time.monotonic() + 2.0
                while "after-reconnect" not in full_output and time.monotonic() < deadline:
                    res = _parse_tool_json(
                        await session2.call_tool("dispatch_result", {"job_id": job_id, "offset": 0, "limit": 128})
                    )
                    full_output = res["output_chunk"]
                    if "after-reconnect" in full_output:
                        break
                    await asyncio.sleep(0.05)
                assert "before-disconnect" in full_output
                assert "after-reconnect" in full_output

                # Duplicate submission with the same idempotency_key returns the original job.
                replay = _parse_tool_json(
                    await session2.call_tool(
                        "dispatch_submit",
                        {
                            "worker": "fake-agy",
                            "workspace": "w1",
                            "prompt": "survive mcp restart",
                            "idempotency_key": "mcp-restart-1",
                        },
                    )
                )
                assert replay["job_id"] == job_id
                assert replay["replayed"] is True
                assert replay["created"] is False
                assert run_count.read_text(encoding="utf-8").splitlines() == ["1"]
    finally:
        _stop_proc(proc, client)
        shutil.rmtree(state_dir, ignore_errors=True)


@pytest.mark.asyncio
async def test_multiple_mcp_clients_share_one_supervisor_and_acknowledge_incrementally(
    tmp_path: Path,
) -> None:
    """Concurrent MCP clients share one supervisor, read incrementally, and acknowledge safely."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()

    payload = "segment-" * 12  # 96 bytes > default_read_bytes (32)
    gate = tmp_path / "shared.gate"
    worker_bin = _make_worker_script(
        tmp_path / "worker_shared.py",
        "import pathlib, sys, time\n"
        f"sys.stdout.write({payload!r})\n"
        "sys.stdout.flush()\n"
        f"while not pathlib.Path({str(gate)!r}).exists():\n"
        "    time.sleep(0.02)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg, default_read_bytes=32, max_read_bytes=128)
    cfg = load_config(cfg_path)

    proc, client = _start_supervisor_proc(cfg_path, state_dir)
    try:
        async with (
            stdio_client(_mcp_params("switchyard.supervisor_mcp", cfg.socket_path, state_dir)) as (ra, wa),
            stdio_client(_mcp_params("switchyard.supervisor_mcp", cfg.socket_path, state_dir)) as (rb, wb),
        ):
            async with ClientSession(ra, wa) as sess_a, ClientSession(rb, wb) as sess_b:
                await sess_a.initialize()
                await sess_b.initialize()

                sub = _parse_tool_json(
                    await sess_a.call_tool(
                        "dispatch_submit",
                        {"worker": "fake-agy", "workspace": "w1", "prompt": "shared task"},
                    )
                )
                job_id = sub["job_id"]

                # Client B sees the active job and cannot submit conflicting work.
                listed = _parse_tool_json(await sess_b.call_tool("dispatch_jobs", {}))
                assert [j["job_id"] for j in listed["jobs"]] == [job_id]

                busy_err = await sess_b.call_tool(
                    "dispatch_submit",
                    {"worker": "fake-agy", "workspace": "w1", "prompt": "conflicting"},
                )
                assert busy_err.is_error is True
                assert "workspace_busy" in busy_err.content[0].text

                gate.write_text("done", encoding="utf-8")
                waited = _parse_tool_json(
                    await sess_b.call_tool("dispatch_wait", {"job_id": job_id, "timeout_seconds": 5.0})
                )
                assert waited["state"] == "succeeded"

                # Partial read with forget=True fails closed; incremental retrieval succeeds.
                partial_forget = await sess_a.call_tool(
                    "dispatch_result",
                    {"job_id": job_id, "offset": 0, "limit": 32, "forget": True},
                )
                assert partial_forget.is_error is True
                assert "incomplete_read" in partial_forget.content[0].text

                chunks: list[str] = []
                offset = 0
                while True:
                    part = _parse_tool_json(
                        await sess_b.call_tool(
                            "dispatch_result",
                            {"job_id": job_id, "offset": offset, "limit": 32},
                        )
                    )
                    chunks.append(part["output_chunk"])
                    if not part["has_more"]:
                        break
                    offset = part["next_offset"]
                assert "".join(chunks) == payload

                # Explicit acknowledgement from Client A, idempotent retry from Client B.
                ack1 = _parse_tool_json(await sess_a.call_tool("dispatch_acknowledge", {"job_id": job_id}))
                assert ack1["acknowledged"] is True
                assert ack1["already_acknowledged"] is False
                ack2 = _parse_tool_json(await sess_b.call_tool("dispatch_acknowledge", {"job_id": job_id}))
                assert ack2["already_acknowledged"] is True
                assert ack2["acknowledged_at"] == ack1["acknowledged_at"]

                assert _parse_tool_json(await sess_a.call_tool("dispatch_jobs", {}))["jobs"] == []
    finally:
        _stop_proc(proc, client)
        shutil.rmtree(state_dir, ignore_errors=True)


@pytest.mark.asyncio
async def test_supervisor_unavailable_fails_closed_without_fallback_or_retry(tmp_path: Path) -> None:
    """When supervisor is unreachable, adapter fails closed, never falls back, and never retries submit."""
    missing_dir = tmp_path / "missing_sup"
    missing_dir.mkdir(mode=0o700)
    client = SupervisorClient(missing_dir / "supervisor.sock", missing_dir)
    adapter = SupervisorDispatchAdapter(client)

    health = await adapter.health()
    assert health["connected"] is False
    assert health["supervisor_available"] is False

    submit_calls = 0

    def _counting_submit(*args, **kwargs):
        nonlocal submit_calls
        submit_calls += 1
        raise SupervisorUnavailable("connection lost after send")

    with patch.object(client, "submit", side_effect=_counting_submit):
        with pytest.raises(SupervisorAdapterError) as exc_sub:
            await adapter.submit("fake-agy", "w1", "ambiguous", idempotency_key="k1")
        assert exc_sub.value.code == "supervisor_unavailable"
    assert submit_calls == 1  # Never automatically retried!

    for coro in (
        adapter.targets(),
        adapter.list_jobs(),
        adapter.wait("j1", timeout_seconds=0.1),
        adapter.result("j1"),
        adapter.acknowledge("j1"),
    ):
        with pytest.raises(SupervisorAdapterError) as exc_info:
            await coro
        assert exc_info.value.code == "supervisor_unavailable"

    # Also verify via real MCP stdio process against a non-running supervisor socket.
    async with stdio_client(_mcp_params("switchyard.supervisor_mcp", missing_dir / "supervisor.sock", missing_dir)) as (r, w):
        async with ClientSession(r, w) as session:
            await session.initialize()
            h_res = _parse_tool_json(await session.call_tool("dispatch_health", {}))
            assert h_res["connected"] is False
            sub_res = await session.call_tool(
                "dispatch_submit",
                {"worker": "fake-agy", "workspace": "w1", "prompt": "fail closed"},
            )
            assert sub_res.is_error is True
            assert "supervisor_unavailable" in sub_res.content[0].text
