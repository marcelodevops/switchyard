"""Guided setup for local CLI workers."""
from __future__ import annotations

import fcntl
import json
from pathlib import Path
import shutil
import tempfile
import tomllib

from .config import build_registry_from_config

_WORKERS = {"agy": 1800, "codex": 1800, "opencode": 1800}


def saved_workers_path() -> Path:
    return Path.home() / ".switchyard" / "workers.toml"


def add_worker(path: Path, *, kind: str, name: str, binary: str, model: str) -> None:
    if kind not in _WORKERS:
        raise ValueError("choose agy, codex, or opencode")
    if not name.strip():
        raise ValueError("worker name must not be empty")
    executable = shutil.which(str(Path(binary).expanduser()))
    if executable is None:
        raise ValueError(f"executable not found: {binary}")
    lines = [
        "[[workers]]",
        f"name = {json.dumps(name, ensure_ascii=False)}",
        f"kind = {json.dumps(kind)}",
        'capabilities = ["coding", "debugging", "repo-editing"]',
        f"bin_path = {json.dumps(str(Path(executable).resolve()), ensure_ascii=False)}",
        f"timeout = {_WORKERS[kind]}",
    ]
    if kind == "agy":
        lines.append('effort = "low"')
    if model:
        lines.append(f"model = {json.dumps(model, ensure_ascii=False)}")
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (path.parent / "workers.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if path.is_symlink():
            raise ValueError(f"worker config must be a regular file: {path}")
        previous = path.read_text(encoding="utf-8") if path.exists() else ""
        existing = tomllib.loads(previous).get("workers", [])
        if any(isinstance(entry, dict) and entry.get("name") == name for entry in existing):
            raise ValueError(f"worker {name!r} already exists in {path}")
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, delete=False
        ) as output:
            staged = Path(output.name)
            try:
                output.write(previous.rstrip() + ("\n\n" if previous.strip() else ""))
                output.write("\n".join(lines) + "\n")
                output.close()
                build_registry_from_config(staged)
                staged.replace(path)
            finally:
                staged.unlink(missing_ok=True)


def setup_worker() -> None:
    path = saved_workers_path()
    if path.is_file():
        existing = tomllib.loads(path.read_text(encoding="utf-8")).get("workers", [])
        names = [entry["name"] for entry in existing if isinstance(entry, dict) and "name" in entry]
        if names:
            print("Saved workers: " + ", ".join(names))
    kind = input("Agent (agy, codex, opencode) [agy]: ").strip().lower() or "agy"
    if kind not in _WORKERS:
        raise ValueError("choose agy, codex, or opencode")
    name = input(f"Name [{kind}]: ").strip() or kind
    binary = input(f"Executable [{kind}]: ").strip() or kind
    model = input("Model (Enter for the CLI default): ").strip()
    add_worker(path, kind=kind, name=name, binary=binary, model=model)
    print(f"Saved {name} in {path}")
