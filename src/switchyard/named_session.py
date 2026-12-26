"""Create or reopen a named local Switchyard worktree."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
from typing import Sequence


def _git(directory: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-C", str(directory), *args],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode:
        raise ValueError(result.stderr.strip() or f"git {args[0]} failed")
    return result.stdout.rstrip("\n")


def _common_dir(directory: Path) -> Path:
    return Path(_git(directory, "rev-parse", "--path-format=absolute", "--git-common-dir")).resolve()


def _validate_name(name: str) -> None:
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,47}", name):
        raise ValueError("name must be 1–48 lowercase letters, digits, hyphens, or underscores, starting with a letter or digit")



def _session_paths(name: str, directory: Path, storage: Path) -> tuple[Path, Path, Path, Path]:
    _validate_name(name)
    root = Path(_git(directory, "rev-parse", "--show-toplevel")).resolve()
    common = _common_dir(root)
    repo_id = hashlib.sha256(os.fsencode(common)).hexdigest()[:16]
    session_id = hashlib.sha256(os.fsencode(common) + b"\0" + name.encode()).hexdigest()[:16]
    worktree = storage / "worktrees" / repo_id / name
    state = storage / "state" / session_id
    return root, common, worktree, state


def prepare_worktree(name: str, directory: Path, storage: Path) -> tuple[Path, Path]:
    root, common, worktree, state = _session_paths(name, directory, storage)
    branch = f"switchyard/{name}"
    if worktree.is_symlink():
        raise ValueError(f"worktree path is a symlink: {worktree}")
    if worktree.exists():
        if (
            Path(_git(worktree, "rev-parse", "--show-toplevel")).resolve() != worktree.resolve()
            or _common_dir(worktree) != common
            or _git(worktree, "symbolic-ref", "--quiet", "HEAD") != f"refs/heads/{branch}"
        ):
            raise ValueError(f"existing path is not the expected worktree for {branch}: {worktree}")
        return worktree, state

    worktree.parent.mkdir(parents=True, exist_ok=True)
    _git(root, "worktree", "add", "-b", branch, str(worktree), "HEAD")
    return worktree, state


def run_named_session(
    name: str, *, worker: str | None, workers_config: Path | None = None,
    detached: bool = False, additional_worktrees: Sequence[str] = (),
    connect: str | None = None,
) -> int:
    from .supervisor import interactive, local
    from .worker_setup import saved_workers_path

    if connect not in (None, "codex"):
        raise ValueError("unsupported MCP client")
    detached = detached or connect is not None
    names = [name, *additional_worktrees]
    for entry in names:
        _validate_name(entry)
    if len(set(names)) != len(names) or "workspace" in additional_worktrees:
        raise ValueError("additional worktree names must be unique; workspace is reserved")
    if additional_worktrees and not detached:
        raise ValueError("--additional-worktree requires --detach")
    if detached and worker is not None:
        raise ValueError("--worker is for interactive sessions; detached sessions expose configured workers")
    original = Path.cwd()
    config = workers_config.expanduser().resolve(strict=True) if workers_config is not None else None
    if detached and config is None and saved_workers_path().is_file():
        config = saved_workers_path().resolve()
    storage = Path.home() / ".switchyard"
    worktree, state = prepare_worktree(name, original, storage)

    if detached:
        args = ["up", "--state-dir", str(state), "--workspace", f"workspace={worktree}"]
        for extra in additional_worktrees:
            extra_tree, _ = prepare_worktree(extra, original, storage)
            args.extend(("--workspace", f"{extra}={extra_tree}"))
        if config is not None:
            args.extend(("--workers-config", str(config)))
        if connect == "codex":
            args.extend(("--connect-codex", f"switchyard-{state.name}"))
        return local.main(args)
    args = [str(worktree), "--state-dir", str(state)]
    if worker is not None:
        args.extend(("--worker", worker))
    if config is not None:
        args.extend(("--workers-config", str(config)))
    os.chdir(worktree)
    try:
        return interactive.main(args)
    finally:
        os.chdir(original)


def connect_named_session(name: str) -> int:
    """Register the existing project session without creating or restarting it."""
    from .codex_connection import register_codex_mcp
    from .supervisor import SupervisorClient, load_config

    _, _, worktree, state = _session_paths(name, Path.cwd(), Path.home() / ".switchyard")
    if not (state / "supervisor.toml").is_file():
        raise ValueError(f"named session {name!r} has not been initialized")
    cfg = load_config(state / "supervisor.toml")
    if cfg.state_dir != state.resolve() or cfg.workspaces.get("workspace") != worktree.resolve():
        raise ValueError("named supervisor configuration does not match this project worktree")
    client = SupervisorClient(cfg.socket_path, cfg.state_dir)
    ping = client.ping()
    if (not ping.get("supervisor_pid")
            or ping.get("state_dir") != str(cfg.state_dir)
            or ping.get("socket_path") != str(cfg.socket_path)
            or not ping.get("journal_healthy", False)
            or not ping.get("output_healthy", False)):
        raise RuntimeError("named supervisor identity or health is not confirmed; no registration changed")
    registration = register_codex_mcp(f"switchyard-{state.name}", cfg.state_dir, cfg.socket_path)
    print(json.dumps({"state_dir": str(cfg.state_dir), "mcp_registration": registration}, indent=2))
    return 0
