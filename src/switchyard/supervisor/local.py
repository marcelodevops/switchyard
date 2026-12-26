"""Reusable local supervisor setup, readiness check, and lifecycle CLI.

Reduces repeated ``workers.toml`` / ``supervisor.toml`` generation, startup,
and ``ping()`` readiness polling across local Agy tasks without coupling to any
target repository's own test environment.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from typing import Any, Callable, Iterator, Mapping, Sequence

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
def _acquire_supervisor_lock(state_dir: Path) -> Iterator[int]:
    """Hold ``supervisor.lock`` exclusively across config writes and handoff to child."""
    resolved = _prepare_private_state_dir(state_dir)
    sup_lock = resolved / "supervisor.lock"
    if os.path.islink(sup_lock):
        raise ValueError("supervisor state lock must not be a symlink")
    fd = os.open(sup_lock, os.O_CREAT | os.O_RDWR, 0o600)
    closed = False
    try:
        if os.fstat(fd).st_mode & 0o077:
            raise ValueError("supervisor state lock must be private (chmod 600)")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError(
                f"state directory is already occupied by a running supervisor or launcher: {resolved}"
            ) from exc
        os.set_inheritable(fd, True)
        yield fd
    finally:
        if not closed:
            try:
                os.close(fd)
            except OSError:
                pass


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
    agy_timeout: int = 1800,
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


def _stop_owned_child(proc: subprocess.Popen) -> None:
    """Signal only the supervisor child process started by this invocation."""
    if proc.poll() is not None:
        return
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
    ready_timeout: float = 60.0,
    python_executable: str = sys.executable,
    detached: bool = False,
) -> tuple[Path, Path, Path, subprocess.Popen, SupervisorClient]:
    with _acquire_supervisor_lock(state_dir) as lock_fd:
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
        env = os.environ.copy()
        env["SWITCHYARD_SUPERVISOR_LOCK_FD"] = str(lock_fd)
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
                env=env,
                pass_fds=(lock_fd,),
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
            _stop_owned_child(proc)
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
    ready_timeout: float = 60.0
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
            _stop_owned_child(self.proc)
        self.proc = None
        self.client = None

    def __enter__(self) -> LocalSupervisorSession:
        self.start()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.stop()


_TERMINAL_JOB_STATES = frozenset({"succeeded", "failed", "orphaned", "reconciled"})


def _utc_timestamp() -> str:
    return datetime.now(timezone.utc).isoformat()


def load_parallel_spec(path: Path) -> list[Mapping[str, Any]]:
    """Load task definitions from a JSON list or an object with a ``tasks`` list."""
    try:
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"unable to read parallel task spec {path}: {exc}") from exc
    if isinstance(payload, dict):
        payload = payload.get("tasks")
    if not isinstance(payload, list):
        raise ValueError('parallel task spec must be a JSON list or an object with a "tasks" list')
    return payload


def _normalize_parallel_tasks(tasks: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    if not tasks:
        raise ValueError("parallel dispatch requires at least one task")
    normalized: list[dict[str, Any]] = []
    seen_names: set[str] = set()
    for index, task in enumerate(tasks):
        if not isinstance(task, Mapping):
            raise ValueError(f"task {index} must be an object")
        name = task.get("name", f"task-{index + 1}")
        if not isinstance(name, str) or not name.strip():
            raise ValueError(f"task {index} name must be a non-empty string")
        if name in seen_names:
            raise ValueError(f"duplicate task name {name!r}")
        seen_names.add(name)
        fields: dict[str, Any] = {"name": name}
        for key in ("worker", "workspace", "prompt"):
            value = task.get(key)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"task {name!r} requires a non-empty string {key!r}")
            fields[key] = value
        idempotency_key = task.get("idempotency_key")
        if idempotency_key is not None and (
            not isinstance(idempotency_key, str) or not idempotency_key.strip()
        ):
            raise ValueError(
                f"task {name!r} idempotency_key must be a non-empty string when provided"
            )
        fields["idempotency_key"] = idempotency_key
        normalized.append(fields)
    return normalized


def run_parallel_tasks(
    client: SupervisorClient,
    tasks: Sequence[Mapping[str, Any]],
    *,
    poll_interval: float = 5.0,
    timeout: float = 1800.0,
    on_event: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Submit all tasks to one supervisor, poll until terminal, and summarize overlap/results."""
    if poll_interval <= 0:
        raise ValueError("poll_interval must be positive")
    if timeout <= 0:
        raise ValueError("timeout must be positive")
    specs = _normalize_parallel_tasks(tasks)
    started_at = _utc_timestamp()
    started = time.monotonic()
    timeline: list[dict[str, Any]] = []
    snapshots: list[dict[str, Any]] = []

    def emit(event: str, **fields: Any) -> None:
        entry = {"at": _utc_timestamp(), "event": event, **fields}
        timeline.append(entry)
        if on_event is not None:
            on_event(entry)

    records: list[dict[str, Any]] = [
        {
            "name": spec["name"],
            "worker": spec["worker"],
            "workspace": spec["workspace"],
            "idempotency_key": spec["idempotency_key"],
            "job_id": None,
            "submit": None,
            "state": None,
            "last_observed_state": None,
            "last_state": None,
            "observed_state": None,
            "result": None,
            "error": None,
            "timed_out": False,
            "timeout": False,
            "poll_timed_out": False,
            "poll_timeout": False,
        }
        for spec in specs
    ]

    for record, spec in zip(records, specs):
        emit(
            "submit_start",
            task=record["name"],
            worker=record["worker"],
            workspace=record["workspace"],
        )
        try:
            submitted = client.submit(
                spec["worker"],
                spec["workspace"],
                spec["prompt"],
                idempotency_key=spec["idempotency_key"],
            )
        except Exception as exc:
            record["state"] = "submit_failed"
            record["last_observed_state"] = "submit_failed"
            record["last_state"] = "submit_failed"
            record["observed_state"] = "submit_failed"
            record["error"] = f"{type(exc).__name__}: {exc}"
            emit("submit_failed", task=record["name"], error=record["error"])
            continue
        record["submit"] = submitted
        record["job_id"] = submitted.get("job_id")
        record["state"] = submitted.get("state")
        record["last_observed_state"] = record["state"]
        record["last_state"] = record["state"]
        record["observed_state"] = record["state"]
        if not isinstance(record["job_id"], str) or not record["job_id"]:
            record["state"] = "submit_failed"
            record["last_observed_state"] = "submit_failed"
            record["last_state"] = "submit_failed"
            record["observed_state"] = "submit_failed"
            record["error"] = f"submit response did not include a job_id: {submitted!r}"
            emit("submit_failed", task=record["name"], error=record["error"])
            continue
        emit(
            "submit_returned",
            task=record["name"],
            job_id=record["job_id"],
            state=record["state"],
            created=submitted.get("created"),
            replayed=submitted.get("replayed"),
        )

    pending = {record["name"]: record for record in records if record["job_id"] is not None}
    running_windows: dict[str, dict[str, Any]] = {}
    previous_states: dict[str, Any] | None = None
    co_running_pairs: set[tuple[str, str]] = set()
    job_id_by_name = {record["name"]: record["job_id"] for record in records}
    deadline = time.monotonic() + timeout

    while pending:
        if time.monotonic() >= deadline:
            break
        # One supervisor job-list response establishes the observed state of all
        # jobs for this poll; per-job result calls are used only for output.
        listed_states: dict[str, Any] = {}
        list_ok = False
        try:
            listing = client.list()
        except Exception:
            listing = None
        if isinstance(listing, dict):
            list_ok = True
            for job in listing.get("jobs", []):
                if isinstance(job, dict) and isinstance(job.get("job_id"), str):
                    listed_states[job["job_id"]] = job.get("state")
        states: dict[str, Any] = {}
        for name, record in list(pending.items()):
            now = time.monotonic()
            try:
                result = client.result(record["job_id"])
            except Exception as exc:
                record["state"] = "poll_failed"
                record["last_observed_state"] = "poll_failed"
                record["last_state"] = "poll_failed"
                record["observed_state"] = "poll_failed"
                record["error"] = f"{type(exc).__name__}: {exc}"
                pending.pop(name)
                emit("poll_failed", task=name, error=record["error"])
                if list_ok and record["job_id"] in listed_states:
                    states[name] = listed_states[record["job_id"]]
                continue
            record["result"] = result
            record["state"] = result.get("state")
            record["last_observed_state"] = record["state"]
            record["last_state"] = record["state"]
            record["observed_state"] = record["state"]
            if list_ok and record["job_id"] in listed_states:
                states[name] = listed_states[record["job_id"]]
            window = running_windows.get(name)
            if record["state"] == "running":
                if window is None:
                    window = {
                        "first_running_at": _utc_timestamp(),
                        "last_running_at": None,
                        "_start": now,
                        "_last_running": now,
                    }
                    running_windows[name] = window
                window["last_running_at"] = _utc_timestamp()
                window["_last_running"] = now
            elif record["state"] in _TERMINAL_JOB_STATES:
                pending.pop(name)
                emit("terminal", task=name, job_id=record["job_id"], state=record["state"])
        if states and states != previous_states:
            snapshots.append({"at": _utc_timestamp(), "states": states})
            running_names = [name for name, st in states.items() if st == "running"]
            for i, name_a in enumerate(running_names):
                for name_b in running_names[i + 1 :]:
                    # Overlap counts only when a single supervisor snapshot shows
                    # two distinct job IDs running together.
                    job_a = job_id_by_name.get(name_a)
                    job_b = job_id_by_name.get(name_b)
                    if job_a is not None and job_a == job_b:
                        continue
                    co_running_pairs.add(tuple(sorted((name_a, name_b))))
            emit("states", states=states)
            previous_states = dict(states)
        if pending:
            time.sleep(min(poll_interval, max(0.0, deadline - time.monotonic())))

    finished = time.monotonic()
    for name in list(pending):
        record = pending.pop(name)
        record["timed_out"] = True
        record["timeout"] = True
        record["poll_timed_out"] = True
        record["poll_timeout"] = True
        record["error"] = f"timed out after {timeout}s"
        # Keep the last observed supervisor state separate from the timeout flag.
        emit("timeout", task=name, job_id=record["job_id"])

    overlapping_tasks: list[list[str]] = [
        [name_a, name_b] for (name_a, name_b) in sorted(co_running_pairs)
    ]

    verdict = (
        "PASS"
        if all(record["state"] == "succeeded" and not record["error"] for record in records)
        else "FAIL"
    )
    emit("finished", verdict=verdict)
    return {
        "verdict": verdict,
        "started_at": started_at,
        "finished_at": _utc_timestamp(),
        "duration_seconds": round(time.monotonic() - started, 3),
        "overlapped": bool(overlapping_tasks),
        "overlapping_tasks": overlapping_tasks,
        "tasks": records,
        "running_windows": {
            name: {
                "first_running_at": window["first_running_at"],
                "last_running_at": window["last_running_at"],
            }
            for name, window in running_windows.items()
        },
        "snapshots": snapshots,
        "timeline": timeline,
    }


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
        p.add_argument("--ready-timeout", type=float, default=60.0)

    up_p = sub.add_parser("up", help="Write configs, start supervisor in background, and wait for readiness")
    _add_common(up_p)
    up_p.add_argument("--connect-codex", metavar="MCP_NAME", help="Register the ready supervisor with Codex")

    run_p = sub.add_parser("run", help="Start supervisor, run a command with socket/state env vars, then stop")
    _add_common(run_p)
    run_p.add_argument("cmd", nargs=argparse.REMAINDER, help="Command to execute after --")

    st_p = sub.add_parser("status", help="Query running supervisor status by state_dir")
    st_p.add_argument("--state-dir", type=Path, required=True)

    stop_p = sub.add_parser("stop", help="Stop running supervisor cleanly by state_dir")
    stop_p.add_argument("--state-dir", type=Path, required=True)

    parallel_p = sub.add_parser(
        "parallel",
        help="Submit multiple tasks to one supervisor, poll until terminal, and print a JSON report",
    )
    parallel_p.add_argument(
        "--spec",
        type=Path,
        required=True,
        help='JSON task list or {"tasks": [...]} with worker, workspace, prompt, and optional name/idempotency_key',
    )
    parallel_p.add_argument(
        "--state-dir",
        type=Path,
        default=None,
        help="Running supervisor state_dir, or state_dir for a supervisor started from --workspace",
    )
    parallel_p.add_argument(
        "--workspace",
        action="append",
        default=[],
        help="Workspace mapping alias=/path; starts a supervisor for this run when provided (repeatable)",
    )
    parallel_p.add_argument("--workers-config", type=Path, default=None, help="Optional existing workers.toml")
    parallel_p.add_argument(
        "--no-guardian",
        action="store_true",
        help="Disable guardian_enabled for a supervisor started from --workspace",
    )
    parallel_p.add_argument("--heartbeat-interval", type=float, default=0.25)
    parallel_p.add_argument("--ready-timeout", type=float, default=60.0)
    parallel_p.add_argument("--poll-interval", type=float, default=5.0)
    parallel_p.add_argument("--timeout", type=float, default=1800.0, help="Overall wait timeout in seconds")
    parallel_p.add_argument("--output", type=Path, default=None, help="Also write the JSON report to this path")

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
        report = {
            "state_dir": str(state_dir),
            "socket_path": str(socket_path),
            "config_path": str(cfg_path),
            "workers_config": str(workers_path),
            "workspaces": {alias: str(root) for alias, root in workspaces.items()},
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
        }
        if args.connect_codex:
            from ..codex_connection import register_codex_mcp
            try:
                report["mcp_registration"] = register_codex_mcp(
                    args.connect_codex, state_dir, socket_path,
                )
            except (OSError, RuntimeError, ValueError) as exc:
                report["mcp_registration_error"] = str(exc)
                print(json.dumps(report, indent=2))
                print("Supervisor remains running; inspect the registration before retrying.", file=sys.stderr)
                return 1
        print(json.dumps(report, indent=2))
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

    if args.command == "parallel":
        if args.state_dir is None and not args.workspace:
            raise SystemExit("parallel requires --state-dir or at least one --workspace")
        tasks = load_parallel_spec(args.spec)
        if args.workspace:
            workspaces = dict(parse_workspace_arg(item) for item in args.workspace)
            with LocalSupervisorSession(
                workspaces,
                state_dir=args.state_dir,
                workers_config=args.workers_config,
                guardian_enabled=not args.no_guardian,
                heartbeat_interval=args.heartbeat_interval,
                ready_timeout=args.ready_timeout,
            ) as session:
                assert session.client is not None
                report = run_parallel_tasks(
                    session.client,
                    tasks,
                    poll_interval=args.poll_interval,
                    timeout=args.timeout,
                )
                report["state_dir"] = str(session.state_dir)
        else:
            state_dir = args.state_dir.expanduser().resolve()
            cfg = load_config(state_dir / "supervisor.toml")
            client = SupervisorClient(cfg.socket_path, state_dir)
            report = run_parallel_tasks(
                client,
                tasks,
                poll_interval=args.poll_interval,
                timeout=args.timeout,
            )
            report["state_dir"] = str(state_dir)
        if args.output is not None:
            output_path = args.output.expanduser()
            output_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(report, indent=2))
        return 0 if report["verdict"] == "PASS" else 1

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
