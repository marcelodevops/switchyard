"""Reusable local supervisor setup, readiness check, and lifecycle CLI.

Reduces repeated ``workers.toml`` / ``supervisor.toml`` generation, startup,
and ``ping()`` readiness polling across local Agy tasks without coupling to any
target repository's own test environment.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from typing import Iterator, Mapping, Sequence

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


def _prepare_private_state_dir(state_dir: Path) -> Path:
    if os.path.islink(state_dir):
        raise ValueError(f"supervisor state directory must not be a symlink: {state_dir}")
    resolved = Path(state_dir).expanduser().resolve()
    if os.path.islink(resolved):
        raise ValueError(f"supervisor state directory must not be a symlink: {resolved}")
    resolved.mkdir(parents=True, exist_ok=True)
    os.chmod(resolved, 0o700)
    return resolved


@contextmanager
def _exclusive_launcher_lock(state_dir: Path) -> Iterator[None]:
    """Serialize concurrent launchers and reject occupied state directories before config writes."""
    resolved = _prepare_private_state_dir(state_dir)
    launcher_lock = resolved / "launcher.lock"
    if os.path.islink(launcher_lock):
        raise ValueError("launcher lock must not be a symlink")
    fd = os.open(launcher_lock, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        if os.fstat(fd).st_mode & 0o077:
            raise ValueError("launcher lock must be private (chmod 600)")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError(
                f"another launcher is already starting a supervisor in {resolved}"
            ) from exc

        sup_lock = resolved / "supervisor.lock"
        if os.path.islink(sup_lock):
            raise ValueError("supervisor state lock must not be a symlink")
        if sup_lock.exists():
            sup_fd = os.open(sup_lock, os.O_RDONLY)
            try:
                try:
                    fcntl.flock(sup_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError as exc:
                    raise RuntimeError(
                        f"state directory is already occupied by a running supervisor: {resolved}"
                    ) from exc
            finally:
                os.close(sup_fd)
        yield
    finally:
        os.close(fd)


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
    state_dir = _prepare_private_state_dir(state_dir)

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
    stderr_path: Path | None = None,
) -> SupervisorClient:
    """Poll ``SupervisorClient.ping()`` until ``proc`` itself is ready or exits."""
    client = SupervisorClient(socket_path, state_dir)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            detail = ""
            if stderr_path is not None and stderr_path.exists():
                detail = stderr_path.read_text(encoding="utf-8", errors="replace").strip()
            raise RuntimeError(f"supervisor exited early ({proc.returncode}): {detail}".strip())
        try:
            ping = client.ping()
            if ping.get("supervisor_pid") == proc.pid and proc.poll() is None:
                return client
        except Exception:
            pass
        time.sleep(0.05)
    raise RuntimeError(f"supervisor pid {proc.pid} did not become ready within {timeout}s")


def _stop_owned_child(proc: subprocess.Popen, client: SupervisorClient | None) -> None:
    """Stop only the supervisor child process started by this invocation."""
    if proc.poll() is not None:
        return
    if client is not None:
        try:
            ping = client.ping()
            if ping.get("supervisor_pid") == proc.pid:
                client.stop(timeout=2.0)
                proc.wait(timeout=5)
        except Exception:
            pass
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def _launch_local_supervisor(
    state_dir: Path,
    workspaces: Mapping[str, Path],
    *,
    workers_config: Path | None = None,
    guardian_enabled: bool = True,
    heartbeat_interval: float = 0.25,
    max_jobs: int = 16,
    ready_timeout: float = 10.0,
    python_executable: str = sys.executable,
    detached: bool = False,
) -> tuple[Path, Path, Path, subprocess.Popen, SupervisorClient]:
    with _exclusive_launcher_lock(state_dir):
        cfg_path, workers_path = write_local_configs(
            state_dir,
            workspaces,
            workers_config=workers_config,
            guardian_enabled=guardian_enabled,
            heartbeat_interval=heartbeat_interval,
            max_jobs=max_jobs,
        )
        cfg = load_config(cfg_path)
        stdout_path = state_dir / "supervisor.stdout.log"
        stderr_path = state_dir / "supervisor.stderr.log"
        log_out = stdout_path.open("a", encoding="utf-8")
        log_err = stderr_path.open("a", encoding="utf-8")
        try:
            proc = subprocess.Popen(
                [
                    python_executable,
                    "-m",
                    "switchyard.supervisor.server",
                    "run",
                    "--config",
                    str(cfg_path),
                ],
                stdout=log_out,
                stderr=log_err,
                stdin=subprocess.DEVNULL,
                start_new_session=detached,
            )
        finally:
            log_out.close()
            log_err.close()
        try:
            client = wait_for_supervisor_ready(
                proc,
                cfg.socket_path,
                state_dir,
                timeout=ready_timeout,
                stderr_path=stderr_path,
            )
        except BaseException:
            _stop_owned_child(proc, None)
            raise
        return cfg_path, workers_path, cfg.socket_path, proc, client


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
            self.state_dir = Path(self.state_dir).expanduser()
        self.config_path: Path | None = None
        self.workers_path: Path | None = None
        self.socket_path: Path = self.state_dir.resolve() / "supervisor.sock"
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
            str(self.state_dir.resolve()),
        ]

    def start(self) -> SupervisorClient:
        assert self.state_dir is not None
        (
            self.config_path,
            self.workers_path,
            self.socket_path,
            self.proc,
            self.client,
        ) = _launch_local_supervisor(
            self.state_dir,
            self.workspaces,
            workers_config=self.workers_config,
            guardian_enabled=self.guardian_enabled,
            heartbeat_interval=self.heartbeat_interval,
            max_jobs=self.max_jobs,
            ready_timeout=self.ready_timeout,
            python_executable=self.python_executable,
            detached=False,
        )
        self.state_dir = self.state_dir.resolve()
        return self.client

    def stop(self) -> None:
        if self.proc is not None:
            _stop_owned_child(self.proc, self.client)
        self.proc = None
        self.client = None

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
        cfg_path, workers_path, socket_path, proc, _ = _launch_local_supervisor(
            state_dir,
            workspaces,
            workers_config=args.workers_config,
            guardian_enabled=not args.no_guardian,
            heartbeat_interval=args.heartbeat_interval,
            ready_timeout=args.ready_timeout,
            detached=True,
        )
        print(
            json.dumps(
                {
                    "state_dir": str(state_dir),
                    "socket_path": str(socket_path),
                    "config_path": str(cfg_path),
                    "workers_config": str(workers_path),
                    "pid": proc.pid,
                    "mcp_command": [
                        sys.executable,
                        "-m",
                        "switchyard.supervisor_mcp",
                        "--supervisor-socket",
                        str(socket_path),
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
