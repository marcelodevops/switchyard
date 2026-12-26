"""Create or reopen a named local Switchyard worktree."""
from __future__ import annotations

import hashlib
import os
from pathlib import Path
import re
import subprocess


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


def prepare_worktree(name: str, directory: Path, storage: Path) -> tuple[Path, Path]:
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,47}", name):
        raise ValueError("name must be 1–48 lowercase letters, digits, hyphens, or underscores, starting with a letter or digit")

    root = Path(_git(directory, "rev-parse", "--show-toplevel")).resolve()
    common = _common_dir(root)
    repo_id = hashlib.sha256(os.fsencode(common)).hexdigest()[:16]
    session_id = hashlib.sha256(os.fsencode(common) + b"\0" + name.encode()).hexdigest()[:16]
    branch = f"switchyard/{name}"
    worktree = storage / "worktrees" / repo_id / name
    state = storage / "state" / session_id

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


def run_named_session(name: str, *, worker: str | None, workers_config: Path | None = None) -> int:
    from .supervisor.interactive import main as interactive_main

    original = Path.cwd()
    config = workers_config.expanduser().resolve() if workers_config is not None else None
    worktree, state = prepare_worktree(name, original, Path.home() / ".switchyard")
    args = [str(worktree), "--state-dir", str(state)]
    if worker is not None:
        args.extend(("--worker", worker))
    if config is not None:
        args.extend(("--workers-config", str(config)))
    os.chdir(worktree)
    try:
        return interactive_main(args)
    finally:
        os.chdir(original)
