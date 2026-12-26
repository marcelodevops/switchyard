"""Register a named local supervisor through the Codex MCP CLI."""
from __future__ import annotations

import json
from pathlib import Path
import re
import shutil
import subprocess
import sys


def _codex(binary: str, *args: str) -> str:
    # Never surface arbitrary CLI stdout/stderr, which can contain unrelated
    # MCP configuration or environment values.
    try:
        result = subprocess.run(
            [binary, "mcp", *args], capture_output=True, text=True,
            check=False, timeout=30,
        )
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError("Codex MCP command timed out; inspect registration before retrying") from exc
    if result.returncode:
        raise RuntimeError(f"Codex MCP {args[0]} failed (exit {result.returncode}); inspect codex mcp list")
    return result.stdout


def _servers(binary: str) -> list[dict]:
    try:
        rows = json.loads(_codex(binary, "list", "--json"))
    except json.JSONDecodeError as exc:
        raise RuntimeError("Codex MCP list did not return JSON; no registration changed") from exc
    if not isinstance(rows, list) or not all(
        isinstance(row, dict) and isinstance(row.get("name"), str) for row in rows
    ):
        raise RuntimeError("Unexpected Codex MCP list format; no registration changed")
    return rows


def register_codex_mcp(name: str, state_dir: Path, socket_path: Path) -> dict:
    """Create only a missing registration; reuse an exact one, refuse conflicts."""
    if not re.fullmatch(r"switchyard-[0-9a-f]{16}", name):
        raise ValueError("expected a Switchyard named-session MCP identifier")
    binary = shutil.which("codex")
    if binary is None:
        raise ValueError("Codex CLI is not installed or not on PATH")
    state = state_dir.resolve()
    socket = socket_path.resolve()
    if socket.parent != state or socket.name != "supervisor.sock":
        raise ValueError("MCP socket does not belong to the named session")
    command = [
        sys.executable, "-m", "switchyard.supervisor_mcp",
        "--supervisor-socket", str(socket), "--supervisor-state-dir", str(state),
    ]
    # Pin the imported Switchyard package too, including editable/source installs.
    source = str(Path(__file__).resolve().parents[1])
    env = {"PYTHONPATH": source}

    def matching(row: dict) -> bool:
        transport = row.get("transport")
        return (
            row.get("enabled") is True
            and isinstance(transport, dict)
            and transport.get("type") == "stdio"
            and transport.get("command") == command[0]
            and (transport.get("args") or []) == command[1:]
            and (transport.get("env") or {}) == env
            and not transport.get("env_vars")
            and not transport.get("cwd")
            and not row.get("enabled_tools")
            and not row.get("disabled_tools")
        )

    def existing() -> dict | None:
        rows = [row for row in _servers(binary) if row["name"] == name]
        if len(rows) > 1:
            raise RuntimeError(f"Multiple Codex MCP entries match {name}; no registration changed")
        return rows[0] if rows else None

    current = existing()
    if current is not None:
        if not matching(current):
            raise ValueError(f"Codex MCP server {name!r} already exists with different settings; not replaced")
        return {"name": name, "created": False, "client": "codex"}
    _codex(binary, "add", "--env", f"PYTHONPATH={source}", name, "--", *command)
    registered = existing()
    if registered is None or not matching(registered):
        raise RuntimeError(f"Codex MCP registration {name!r} could not be verified; inspect it before retrying")
    return {"name": name, "created": True, "client": "codex"}
