"""Reusable local supervisor setup, readiness check, and lifecycle CLI.

Reduces repeated ``workers.toml`` / ``supervisor.toml`` generation, startup,
and ``ping()`` readiness polling across local Agy tasks without coupling to any
target repository's own test environment.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from typing import Mapping, Sequence

from .client import SupervisorClient
from .server import load_config


def _toml_str(value: str | Path) -> str:
    escaped = str(value).replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def parse_workspace_arg(raw: str) -> tuple[str, Path]:
    """Parse ``alias=/path/to/worktree`` into ``(alias, resolved_path)``."""
    if "=" not in raw:
        raise ValueError(f"workspace must be formatted as alias=/path, got {raw!r}")
    alias, path_str = raw.split("=", 1)
    alias = alias.strip()
    if not alias:
        raise ValueError(f"workspace alias cannot be empty in {raw!r}")
    path = Path(path_str).expanduser().resolve(strict=True)
    if not path.is_dir() or not (path / ".git").exists():
        raise ValueError(f"workspace {alias!r} is not an existing Git checkout or worktree: {path}")
    return alias, path


def write_local_configs(
    state_dir: Path,
    workspaces: Mapping[str, Path],
    *,
    workers_config: Path | None = None,
    guardian_enabled: bool = True,
    heartbeat_interval: float = 0.25,
    max_jobs: int = 16,
    agy_bin: str = "agy",
    agy_effort: str = "low",
    agy_timeout: int = 120,
) -> tuple[Path, Path]:
    """Write ``supervisor.toml`` (and default Agy ``workers.toml`` if omitted)."""
    if not workspaces:
        raise ValueError("at least one workspace must be provided")
    state_dir = Path(state_dir).expanduser().resolve()
    state_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(state_dir, 0o700)

    if workers_config is None:
        workers_path = state_dir / "workers.toml"
        workers_path.write_text(
            "[[workers]]\n"
            'name = "agy"\n'
            'kind = "agy"\n'
            'capabilities = ["coding", "debugging", "repo-editing", "reasoning"]\n'
            'speed = "fast"\n'
            'cost = "medium"\n'
            f"bin_path = {_toml_str(agy_bin)}\n"
            f"effort = {_toml_str(agy_effort)}\n"
            f"timeout = {int(agy_timeout)}\n",
            encoding="utf-8",
        )
    else:
        workers_path = Path(workers_config).expanduser().resolve(strict=True)

    lines = [
        "[supervisor]",
        f"state_dir = {_toml_str(state_dir)}",
        f"state_db = {_toml_str(state_dir / 'dispatch.sqlite3')}",
        f"socket = {_toml_str(state_dir / 'supervisor.sock')}",
        f"workers_config = {_toml_str(workers_path)}",
        f"heartbeat_interval = {float(heartbeat_interval)}",
        f"max_jobs = {int(max_jobs)}",
        f"guardian_enabled = {'true' if guardian_enabled else 'false'}",
        "",
        "[workspaces]",
    ]
    for alias, root in workspaces.items():
        resolved = Path(root).expanduser().resolve(strict=True)
        if not resolved.is_dir() or not (resolved / ".git").exists():
            raise ValueError(f"workspace {alias!r} is not an existing Git checkout or worktree: {resolved}")
        lines.append(f"{alias} = {_toml_str(resolved)}")

    cfg_path = state_dir / "supervisor.toml"
    cfg_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    load_config(cfg_path)
    return cfg_path, workers_path


def wait_for_supervisor_ready(
    proc: subprocess.Popen,
    socket_path: Path,
    state_dir: Path,
    *,
    timeout: float = 10.0,
) -> SupervisorClient:
    """Poll ``SupervisorClient.ping()`` until the supervisor is ready or exits."""
    client = SupervisorClient(socket_path, state_dir)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            out = proc.stdout.read() if proc.stdout else ""
            err = proc.stderr.read() if proc.stderr else ""
            raise RuntimeError(f"supervisor exited early ({proc.returncode}): {out}\n{err}".strip())
        try:
            client.ping()
            return client
        except Exception:
            time.sleep(0.05)
    raise RuntimeError(f"supervisor did not become ready within {timeout}s")


@dataclass
class LocalSupervisorSession:
    """Context manager that configures, starts, awaits, and cleanly stops a local supervisor."""

    workspaces: Mapping[str, Path]
    state_dir: Path | None = None
    workers_config: Path | None = None
    guardian_enabled: bool = True
    heartbeat_interval: float = 0.25
    max_jobs: int = 16
    ready_timeout: float = 10.0
    python_executable: str = sys.executable

    def __post_init__(self) -> None:
        if self.state_dir is None:
            self.state_dir = Path(tempfile.mkdtemp(prefix="sy-sup-", dir="/tmp")).resolve()
            os.chmod(self.state_dir, 0o700)
        else:
            self.state_dir = Path(self.state_dir).expanduser().resolve()
        self.config_path: Path | None = None
        self.workers_path: Path | None = None
        self.socket_path: Path = self.state_dir / "supervisor.sock"
        self.proc: subprocess.Popen | None = None
        self.client: SupervisorClient | None = None

    def mcp_command(self) -> list[str]:
        return [
            self.python_executable,
            "-m",
            "switchyard.supervisor_mcp",
            "--supervisor-socket",
            str(self.socket_path),
            "--supervisor-state-dir",
            str(self.state_dir),
        ]

    def start(self) -> SupervisorClient:
        assert self.state_dir is not None
        self.config_path, self.workers_path = write_local_configs(
            self.state_dir,
            self.workspaces,
            workers_config=self.workers_config,
            guardian_enabled=self.guardian_enabled,
            heartbeat_interval=self.heartbeat_interval,
            max_jobs=self.max_jobs,
        )
        cfg = load_config(self.config_path)
        self.socket_path = cfg.socket_path
        self.proc = subprocess.Popen(
            [
                self.python_executable,
                "-m",
                "switchyard.supervisor.server",
                "run",
                "--config",
                str(self.config_path),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            self.client = wait_for_supervisor_ready(
                self.proc,
                self.socket_path,
                self.state_dir,
                timeout=self.ready_timeout,
            )
            return self.client
        except BaseException:
            self.stop()
            raise

    def stop(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            if self.client is not None:
                try:
                    self.client.stop(timeout=2.0)
                    self.proc.wait(timeout=5)
                except Exception:
                    pass
            if self.proc.poll() is None:
                self.proc.terminate()
                try:
                    self.proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
                    self.proc.wait(timeout=5)
        if self.proc is not None:
            for stream in (self.proc.stdout, self.proc.stderr):
                if stream is not None:
                    stream.close()
        self.proc = None

    def __enter__(self) -> LocalSupervisorSession:
        self.start()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.stop()


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="switchyard-local-supervisor",
        description="Reusable local Switchyard supervisor lifecycle helper.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def _add_common(p: argparse.ArgumentParser) -> None:
        p.add_argument("--state-dir", type=Path, default=None, help="Private state directory (default: /tmp/sy-sup-*)")
        p.add_argument(
            "--workspace",
            action="append",
            required=True,
            help="Workspace mapping formatted as alias=/path/to/git/worktree (repeatable)",
        )
        p.add_argument("--workers-config", type=Path, default=None, help="Optional existing workers.toml")
        p.add_argument(
            "--no-guardian",
            action="store_true",
            help="Disable guardian_enabled (enabled by default for local Agy setup)",
        )
        p.add_argument("--heartbeat-interval", type=float, default=0.25)
        p.add_argument("--ready-timeout", type=float, default=10.0)

    up_p = sub.add_parser("up", help="Write configs, start supervisor in background, and wait for readiness")
    _add_common(up_p)

    run_p = sub.add_parser("run", help="Start supervisor, run a command with socket/state env vars, then stop")
    _add_common(run_p)
    run_p.add_argument("cmd", nargs=argparse.REMAINDER, help="Command to execute after --")

    st_p = sub.add_parser("status", help="Query running supervisor status by state_dir")
    st_p.add_argument("--state-dir", type=Path, required=True)

    stop_p = sub.add_parser("stop", help="Stop running supervisor cleanly by state_dir")
    stop_p.add_argument("--state-dir", type=Path, required=True)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if args.command == "up":
        workspaces = dict(parse_workspace_arg(item) for item in args.workspace)
        state_dir = (
            Path(tempfile.mkdtemp(prefix="sy-sup-", dir="/tmp")).resolve()
            if args.state_dir is None
            else args.state_dir.expanduser().resolve()
        )
        cfg_path, workers_path = write_local_configs(
            state_dir,
            workspaces,
            workers_config=args.workers_config,
            guardian_enabled=not args.no_guardian,
            heartbeat_interval=args.heartbeat_interval,
        )
        cfg = load_config(cfg_path)
        log_out = (state_dir / "supervisor.stdout.log").open("a", encoding="utf-8")
        log_err = (state_dir / "supervisor.stderr.log").open("a", encoding="utf-8")
        proc = subprocess.Popen(
            [sys.executable, "-m", "switchyard.supervisor.server", "run", "--config", str(cfg_path)],
            stdout=log_out,
            stderr=log_err,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
        )
        try:
            wait_for_supervisor_ready(proc, cfg.socket_path, state_dir, timeout=args.ready_timeout)
        except BaseException:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)
            raise
        finally:
            log_out.close()
            log_err.close()
        print(
            json.dumps(
                {
                    "state_dir": str(state_dir),
                    "socket_path": str(cfg.socket_path),
                    "config_path": str(cfg_path),
                    "workers_config": str(workers_path),
                    "pid": proc.pid,
                    "mcp_command": [
                        sys.executable,
                        "-m",
                        "switchyard.supervisor_mcp",
                        "--supervisor-socket",
                        str(cfg.socket_path),
                        "--supervisor-state-dir",
                        str(state_dir),
                    ],
                },
                indent=2,
            )
        )
        return 0

    if args.command == "run":
        cmd = list(args.cmd)
        if cmd and cmd[0] == "--":
            cmd = cmd[1:]
        if not cmd:
            raise SystemExit("run requires a command after --")
        workspaces = dict(parse_workspace_arg(item) for item in args.workspace)
        with LocalSupervisorSession(
            workspaces,
            state_dir=args.state_dir,
            workers_config=args.workers_config,
            guardian_enabled=not args.no_guardian,
            heartbeat_interval=args.heartbeat_interval,
            ready_timeout=args.ready_timeout,
        ) as session:
            env = os.environ.copy()
            env["SWITCHYARD_SUPERVISOR_SOCKET"] = str(session.socket_path)
            env["SWITCHYARD_SUPERVISOR_STATE_DIR"] = str(session.state_dir)
            completed = subprocess.run(cmd, env=env)
            return completed.returncode

    if args.command == "status":
        state_dir = args.state_dir.expanduser().resolve()
        cfg = load_config(state_dir / "supervisor.toml")
        client = SupervisorClient(cfg.socket_path, state_dir)
        print(json.dumps({"ping": client.ping(), "heartbeat": client.heartbeat()}, indent=2))
        return 0

    if args.command == "stop":
        state_dir = args.state_dir.expanduser().resolve()
        cfg = load_config(state_dir / "supervisor.toml")
        client = SupervisorClient(cfg.socket_path, state_dir)
        print(json.dumps(client.stop(timeout=5.0), indent=2))
        return 0

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
