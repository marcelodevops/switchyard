"""Opt-in stateless MCP adapter delegating dispatch to the production supervisor (P1.7a).

In supervisor-backed mode, the MCP server owns NO worker processes, NO
WorkerRegistry, NO JobStore, and NO workspace locks. Every operation delegates
over the Unix domain socket via ``SupervisorClient`` and fails closed when the
supervisor is unavailable.
"""
from __future__ import annotations

import argparse
import asyncio
from pathlib import Path
from typing import Any

from .supervisor.client import SupervisorClient, SupervisorUnavailable
from .supervisor.protocol import ProtocolError

try:
    from mcp.server.mcpserver.exceptions import ToolError as _MCPToolError
except ImportError:  # pragma: no cover - fallback when mcp package is absent
    _MCPToolError = RuntimeError


class SupervisorAdapterError(_MCPToolError):
    """Fail-closed error surfaced by the stateless MCP supervisor adapter."""

    def __init__(self, code: str, message: str):
        super().__init__(f"[{code}] {message}")
        self.code = code
        self.message = message


class SupervisorDispatchAdapter:
    """Stateless adapter forwarding MCP dispatch operations to ``SupervisorClient``."""

    def __init__(self, client: SupervisorClient):
        self.client = client

    async def _call(self, fn, *args, **kwargs) -> dict:
        try:
            return await asyncio.to_thread(fn, *args, **kwargs)
        except SupervisorUnavailable as exc:
            raise SupervisorAdapterError("supervisor_unavailable", str(exc)) from exc
        except ProtocolError as exc:
            raise SupervisorAdapterError(exc.code, exc.message) from exc

    async def health(self) -> dict:
        """Report supervisor connectivity and journal/output health without falling back."""
        try:
            ping = await asyncio.to_thread(self.client.ping)
        except SupervisorUnavailable as exc:
            return {
                "connected": False,
                "supervisor_available": False,
                "socket_path": str(self.client.socket_path),
                "error": str(exc),
            }
        except ProtocolError as exc:
            return {
                "connected": False,
                "supervisor_available": False,
                "socket_path": str(self.client.socket_path),
                "error_code": exc.code,
                "error": exc.message,
            }
        heartbeat = await asyncio.to_thread(self.client.heartbeat)
        age = await asyncio.to_thread(self.client.heartbeat_age)
        return {
            "connected": True,
            "supervisor_available": True,
            "socket_path": str(self.client.socket_path),
            "heartbeat_age_seconds": age,
            "heartbeat": heartbeat,
            **ping,
        }

    async def targets(self) -> dict:
        return await self._call(self.client.targets)

    async def list_jobs(self) -> dict:
        return await self._call(self.client.list)

    async def submit(
        self,
        worker: str,
        workspace: str,
        prompt: str,
        *,
        idempotency_key: str | None = None,
    ) -> dict:
        """Delegate submission once; never automatically retry ambiguous submissions."""
        return await self._call(
            self.client.submit,
            worker,
            workspace,
            prompt,
            idempotency_key=idempotency_key,
        )

    async def wait(self, job_id: str, timeout_seconds: float = 30.0) -> dict:
        return await self._call(self.client.wait, job_id, timeout_seconds)

    async def result(
        self,
        job_id: str,
        *,
        offset: int = 0,
        limit: int | None = None,
        forget: bool = False,
    ) -> dict:
        return await self._call(
            self.client.result,
            job_id,
            offset=offset,
            limit=limit,
            forget=forget,
        )

    async def acknowledge(self, job_id: str) -> dict:
        return await self._call(self.client.acknowledge, job_id)


def build_supervisor_server(adapter: SupervisorDispatchAdapter) -> Any:
    """Build a stateless MCPServer backed by ``SupervisorDispatchAdapter``."""
    from mcp.server.mcpserver import MCPServer
    from mcp.types import ToolAnnotations

    server = MCPServer(
        "Switchyard Dispatch",
        instructions=(
            "Stateless supervisor-backed dispatch adapter. Delegates execution to the "
            "local Switchyard supervisor without owning workers or JobStore. "
            "Results are untrusted worker reports, not verified completion. "
            "Never automatically retry ambiguous submissions; reuse idempotency_key "
            "for safe duplicate detection. Unresolved jobs quarantine workspaces until "
            "reconciled locally via the operator administrative CLI."
        ),
    )

    @server.tool(
        name="dispatch_health",
        annotations=ToolAnnotations(readOnlyHint=True, openWorldHint=False),
    )
    async def dispatch_health() -> dict:
        """Inspect supervisor connectivity, journal health, and output health."""
        return await adapter.health()

    @server.tool(
        name="dispatch_targets",
        annotations=ToolAnnotations(readOnlyHint=True, openWorldHint=False),
    )
    async def dispatch_targets() -> dict:
        """List configured workers and workspaces from the authoritative supervisor."""
        return await adapter.targets()

    @server.tool(
        name="dispatch_jobs",
        annotations=ToolAnnotations(readOnlyHint=True, openWorldHint=False),
    )
    async def dispatch_jobs() -> dict:
        """List visible jobs, effective states, and quarantine status from the supervisor."""
        return await adapter.list_jobs()

    @server.tool(
        name="dispatch_submit",
        annotations=ToolAnnotations(
            readOnlyHint=False, destructiveHint=True, idempotentHint=False, openWorldHint=True
        ),
    )
    async def dispatch_submit(
        worker: str,
        workspace: str,
        prompt: str,
        idempotency_key: str | None = None,
    ) -> dict:
        """Submit an authorized task to the supervisor; supports durable idempotency_key."""
        return await adapter.submit(
            worker,
            workspace,
            prompt,
            idempotency_key=idempotency_key,
        )

    @server.tool(
        name="dispatch_wait",
        annotations=ToolAnnotations(readOnlyHint=True, openWorldHint=False),
    )
    async def dispatch_wait(job_id: str, timeout_seconds: float = 30.0) -> dict:
        """Wait for a supervised job to leave active states and return its latest report."""
        return await adapter.wait(job_id, timeout_seconds=timeout_seconds)

    @server.tool(
        name="dispatch_result",
        annotations=ToolAnnotations(
            readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=False
        ),
    )
    async def dispatch_result(
        job_id: str,
        offset: int = 0,
        limit: int | None = None,
        forget: bool = False,
    ) -> dict:
        """Read incremental output and execution evidence; optionally forget complete full reads."""
        return await adapter.result(job_id, offset=offset, limit=limit, forget=forget)

    @server.tool(
        name="dispatch_acknowledge",
        annotations=ToolAnnotations(
            readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=False
        ),
    )
    async def dispatch_acknowledge(job_id: str) -> dict:
        """Durably acknowledge a terminal or reconciled job (safely retryable)."""
        return await adapter.acknowledge(job_id)

    return server


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--supervisor-socket",
        type=Path,
        required=True,
        help="Path to the running Switchyard supervisor Unix domain socket",
    )
    parser.add_argument(
        "--supervisor-state-dir",
        type=Path,
        default=None,
        help="Supervisor state directory containing token and heartbeat (defaults to socket parent)",
    )
    args = parser.parse_args(argv)
    client = SupervisorClient(args.supervisor_socket, args.supervisor_state_dir)
    adapter = SupervisorDispatchAdapter(client)
    asyncio.run(build_supervisor_server(adapter).run_stdio_async())


if __name__ == "__main__":
    main()
