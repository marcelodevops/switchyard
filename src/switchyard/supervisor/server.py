"""Production persistent local supervisor foundation (P1.4a).

Establishes a single authoritative owner of ``switchyard.job_store.JobStore``
with UDS health/inspection endpoints, exclusive ownership, graceful shutdown,
and preserved P0 quarantine and reconciliation semantics.
"""
from __future__ import annotations

import argparse
import asyncio
from dataclasses import dataclass
import fcntl
import hmac
import json
import math
import os
from pathlib import Path
import platform
import secrets
import shutil
import signal
import socket
import sqlite3
import stat
import struct
import subprocess
import sys
import time
import tomllib
import uuid

from ..agy_worker import AgyWorker
from ..config import build_registry_from_config
from ..copilot_worker import CopilotWorker
from ..idempotency import (
    IdempotencyConflictError, request_fingerprint, validate_idempotency_key,
)
from ..job_store import JobStore, UNRESOLVED_STATES
from ..json_cli_worker import CodexWorker, OpenCodeWorker
from ..qoder_worker import QoderWorker
from ..registry import WorkerRegistry
from ..workspace_lock import (
    WorkspaceBusyError,
    WorkspaceLockError,
    WorkspaceLockStore,
    canonical_workspace_root,
)
from . import collector, execution_evidence, guardian, identity, receipt, recovery
from .output_store import (
    DEFAULT_MAX_JOB_BYTES, DEFAULT_MAX_READ_BYTES, DEFAULT_READ_BYTES,
    OutputStorageError, OutputStore, OutputValidationError, validate_job_id,
)
from .protocol import (
    ProtocolError, decode_request, encode_error, encode_ok,
    require_bool, require_float, require_int, require_optional_int,
    require_optional_str, require_str,
)

CLI_WORKERS = (AgyWorker, CopilotWorker, QoderWorker, CodexWorker, OpenCodeWorker)
SOCKET_PATH_LIMIT = 100  # macOS sun_path is 104 bytes including NUL
MAX_PROMPT_BYTES = 32 * 1024
RECEIPT_WAIT = 5.0
COLLECTOR_READY_WAIT = 5.0
TERM_GRACE_SECONDS = 2.0
KILL_GRACE_SECONDS = 2.0
TERMINATION_WAIT = 2.0
ORPHAN_DRAIN_SECONDS = 2.0


def _worker_command(worker, root: Path, prompt: str) -> tuple[list[str], bytes | None]:
    resolved_bin = shutil.which(worker.bin_path) or worker.bin_path
    if isinstance(worker, AgyWorker):
        cmd = [resolved_bin, "--no-server", "-p", prompt, "--output-format", "json"]
        if worker.effort:
            cmd.extend(["--effort", worker.effort])
        if worker.model:
            cmd.extend(["--model", worker.model])
        return cmd, None
    if isinstance(worker, CopilotWorker):
        cmd = [resolved_bin, "-p", prompt, "--silent", "--allow-all-tools"]
        if worker.model:
            cmd.extend(["--model", worker.model])
        return cmd, None
    if isinstance(worker, QoderWorker):
        cmd = [
            resolved_bin, "-p", prompt,
            "--output-format", "json", "--no-session-persistence",
        ]
        if worker.model:
            cmd.extend(["--model", worker.model])
        return cmd, None
    if isinstance(worker, CodexWorker):
        cmd = [
            resolved_bin, "exec", "--json", "--ephemeral", "--sandbox", "workspace-write",
            "-c", "mcp_servers.switchyard-dispatch.enabled=false", "--cd", str(root),
        ]
        if worker.model:
            cmd.extend(["--model", worker.model])
        cmd.append("-")
        return cmd, prompt.encode("utf-8")
    if isinstance(worker, OpenCodeWorker):
        cmd = [resolved_bin, "run", "--standalone", "--format", "json"]
        if worker.model:
            cmd.extend(["--model", worker.model])
        cmd.extend(["--", prompt])
        return cmd, None
    raise ProtocolError("unknown_worker", "worker is not a supported CLI worker")


def _group_exists(pgid: int) -> bool:
    if pgid <= 0:
        return False
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _terminate_group(
    pgid: int,
    *,
    term_grace: float = TERM_GRACE_SECONDS,
    kill_grace: float = KILL_GRACE_SECONDS,
    verify=None,
    reap=None,
) -> bool:
    if reap is not None:
        reap()
    if not _group_exists(pgid):
        return True
    if verify is not None:
        verified = False
        for attempt in range(5):
            if verify():
                verified = True
                break
            if reap is not None:
                reap()
            if not _group_exists(pgid):
                return True
            if attempt < 4:
                time.sleep(0.02)
        if not verified:
            return False
    for sig, grace in ((signal.SIGTERM, term_grace), (signal.SIGKILL, kill_grace)):
        try:
            os.killpg(pgid, sig)
        except ProcessLookupError:
            return True
        except PermissionError:
            return False
        deadline = time.monotonic() + grace
        while time.monotonic() < deadline:
            if reap is not None:
                reap()
            if not _group_exists(pgid):
                return True
            time.sleep(0.02)
    if reap is not None:
        reap()
    return not _group_exists(pgid)


async def _verify_live_identity(ident: identity.ProcessIdentity) -> bool:
    """Verify live process identity, retrying briefly across execve() /proc races."""
    for attempt in range(5):
        if await asyncio.to_thread(ident.verify):
            return True
        if not ident.is_running():
            return False
        if attempt < 4:
            await asyncio.sleep(0.02)
    return False


async def _reap(popen: subprocess.Popen) -> None:
    deadline = time.monotonic() + TERMINATION_WAIT
    while time.monotonic() < deadline:
        if popen.poll() is not None:
            return
        await asyncio.sleep(0.02)


def _supervisor_start_token(pid: int) -> str | None:
    """Return an opaque kernel start-time token for the supervisor PID."""
    if not isinstance(pid, int) or pid <= 0:
        return None
    system = platform.system()
    if system == "Darwin":
        try:
            completed = subprocess.run(
                ["ps", "-p", str(pid), "-o", "lstart="],
                capture_output=True, text=True, timeout=5, check=False,
            )
        except (OSError, subprocess.SubprocessError):
            return None
        if completed.returncode != 0 or not completed.stdout.strip():
            return None
        return " ".join(completed.stdout.strip().split())
    if system == "Linux":
        try:
            raw = open(f"/proc/{pid}/stat", "rb").read()
            fields = raw[raw.rindex(b")") + 2:].split()
        except (OSError, ValueError):
            return None
        if len(fields) < 20:
            return None
        return fields[19].decode("ascii", "replace")
    return None


def _check_private_dir(path: Path) -> None:
    if os.path.islink(path):
        raise ValueError(f"supervisor state directory must not be a symlink: {path}")
    if path.stat().st_mode & 0o077:
        raise ValueError(f"supervisor state directory must be private (chmod 700): {path}")


def _validate_socket_path(state_dir: Path, socket_path: Path) -> Path:
    if not socket_path.is_absolute():
        raise ValueError("socket must be absolute")
    if os.path.islink(socket_path):
        raise ValueError("socket path must not be a symlink")
    if socket_path.name in ("", ".", ".."):
        raise ValueError("invalid socket filename")
    resolved_dir = state_dir.resolve(strict=False)
    if socket_path.parent.resolve(strict=False) != resolved_dir:
        raise ValueError("socket must be placed directly inside state_dir")
    canonical = resolved_dir / socket_path.name
    if len(str(canonical).encode("utf-8")) > SOCKET_PATH_LIMIT:
        raise ValueError(f"socket path exceeds {SOCKET_PATH_LIMIT} bytes")
    return canonical


def _prepare_socket(socket_path: Path, *, unlink_stale: bool) -> None:
    try:
        st = os.lstat(socket_path)
    except FileNotFoundError:
        return
    if stat.S_ISLNK(st.st_mode):
        raise ValueError("socket path must not be a symlink")
    if not stat.S_ISSOCK(st.st_mode):
        raise ValueError("socket path exists and is not a socket")
    if unlink_stale:
        socket_path.unlink()


def peer_uid(sock: socket.socket) -> int | None:
    """Kernel-verified uid of the peer connected to a Unix domain socket."""
    if sys.platform == "darwin":
        try:
            raw = sock.getsockopt(0, 0x001, 84)  # SOL_LOCAL, LOCAL_PEERCRED
            return struct.unpack("=Ii", raw[:8])[1]
        except OSError:
            return None
    if sys.platform.startswith("linux"):
        try:
            _pid, uid, _gid = struct.unpack("3i", sock.getsockopt(socket.SOL_SOCKET, 17, 12))
            return uid
        except OSError:
            return None
    return None


class Heartbeat:
    """Atomic heartbeat file in the supervisor state directory."""

    def __init__(self, state_dir: Path):
        self.path = Path(state_dir) / "heartbeat.json"
        self._tmp = self.path.with_suffix(".tmp")

    def write(self, payload: dict) -> None:
        payload = {**payload, "updated_at": time.time()}
        fd = os.open(self._tmp, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(payload, stream)
        os.replace(self._tmp, self.path)

    def read(self) -> dict | None:
        try:
            return json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None


@dataclass(frozen=True)
class SupervisorConfig:
    state_dir: Path
    state_db: Path
    socket_path: Path
    workspaces: dict[str, Path]
    workers_config: Path | None = None
    heartbeat_interval: float = 0.25
    max_jobs: int = 128
    max_output_bytes: int = DEFAULT_MAX_JOB_BYTES
    default_read_bytes: int = DEFAULT_READ_BYTES
    max_read_bytes: int = DEFAULT_MAX_READ_BYTES
    guardian_enabled: bool = False
    guardian_recovery_timeout: float = 3600.0
    guardian_startup_timeout: float = 60.0


def load_config(path: Path) -> SupervisorConfig:
    with Path(path).open("rb") as stream:
        data = tomllib.load(stream)
    allowed = {"supervisor", "workspaces"}
    if set(data) - allowed:
        raise ValueError(f"unexpected config keys: {sorted(set(data) - allowed)}")
    sup = data.get("supervisor", {})
    if not isinstance(sup, dict) or "state_dir" not in sup:
        raise ValueError("[supervisor] state_dir is required")
    state_dir = Path(sup["state_dir"])
    if not state_dir.is_absolute():
        raise ValueError("state_dir must be absolute")
    state_db = Path(sup.get("state_db", state_dir / "dispatch.sqlite3"))
    if not state_db.is_absolute():
        raise ValueError("state_db must be absolute")
    socket_path = _validate_socket_path(
        state_dir,
        Path(sup.get("socket", state_dir / "supervisor.sock")),
    )
    workers_cfg = sup.get("workers_config")
    workers_path: Path | None = None
    if workers_cfg is not None:
        if not isinstance(workers_cfg, str) or not Path(workers_cfg).is_absolute():
            raise ValueError("workers_config must be an absolute path")
        workers_path = Path(workers_cfg)
    if "workspace_lock_dir" in sup:
        raise ValueError("workspace_lock_dir is not configurable; authoritative lock domain is fixed")
    heartbeat_interval = sup.get("heartbeat_interval", 0.25)
    if type(heartbeat_interval) not in (int, float) or not 0.05 <= heartbeat_interval <= 60:
        raise ValueError("heartbeat_interval must be between 0.05 and 60 seconds")
    max_jobs = sup.get("max_jobs", 128)
    if type(max_jobs) is not int or max_jobs <= 0:
        raise ValueError("max_jobs must be a positive integer")
    max_output_bytes = sup.get("max_output_bytes", DEFAULT_MAX_JOB_BYTES)
    if type(max_output_bytes) is not int or max_output_bytes <= 0:
        raise ValueError("max_output_bytes must be a positive integer")
    default_read_bytes = sup.get("default_read_bytes", DEFAULT_READ_BYTES)
    if type(default_read_bytes) is not int or default_read_bytes <= 0:
        raise ValueError("default_read_bytes must be a positive integer")
    max_read_bytes = sup.get("max_read_bytes", DEFAULT_MAX_READ_BYTES)
    if type(max_read_bytes) is not int or max_read_bytes < default_read_bytes:
        raise ValueError("max_read_bytes must be >= default_read_bytes")
    guardian_enabled = sup.get("guardian_enabled", False)
    if type(guardian_enabled) is not bool:
        raise ValueError("guardian_enabled must be a boolean")
    guardian_recovery_timeout = sup.get("guardian_recovery_timeout", 3600.0)
    if (
        type(guardian_recovery_timeout) not in (int, float)
        or guardian_recovery_timeout <= 0
    ):
        raise ValueError("guardian_recovery_timeout must be a positive number")
    guardian_startup_timeout = sup.get("guardian_startup_timeout", 60.0)
    if (type(guardian_startup_timeout) not in (int, float)
            or not math.isfinite(guardian_startup_timeout) or guardian_startup_timeout <= 0):
        raise ValueError("guardian_startup_timeout must be a finite positive number")
    raw_workspaces = data.get("workspaces", {})
    if not isinstance(raw_workspaces, dict) or not raw_workspaces:
        raise ValueError("at least one workspace must be configured")
    workspaces: dict[str, Path] = {}
    for name, value in raw_workspaces.items():
        if not isinstance(name, str) or not name or not isinstance(value, str):
            raise ValueError("workspace aliases must map to absolute paths")
        root = Path(value)
        if not root.is_absolute():
            raise ValueError("workspace paths must be absolute")
        resolved = root.resolve(strict=True)
        if not resolved.is_dir() or not (resolved / ".git").exists():
            raise ValueError(f"workspace {name!r} is not an existing Git checkout or worktree")
        workspaces[name] = resolved
    return SupervisorConfig(
        state_dir=state_dir.resolve(),
        state_db=state_db.expanduser().resolve(),
        socket_path=socket_path,
        workspaces=workspaces,
        workers_config=workers_path,
        heartbeat_interval=float(heartbeat_interval),
        max_jobs=max_jobs,
        max_output_bytes=max_output_bytes,
        default_read_bytes=default_read_bytes,
        max_read_bytes=max_read_bytes,
        guardian_enabled=guardian_enabled,
        guardian_recovery_timeout=float(guardian_recovery_timeout),
        guardian_startup_timeout=float(guardian_startup_timeout),
    )


class Supervisor:
    """Single authoritative owner of the durable JobStore."""

    def __init__(self, config: SupervisorConfig):
        self.config = config
        self.generation = uuid.uuid4().hex
        self.start_token = identity.start_token(os.getpid())
        self._closed = False
        self._state_lock = None
        self.store = None
        if os.path.islink(self.config.state_dir):
            raise ValueError(f"supervisor state directory must not be a symlink: {self.config.state_dir}")
        self.config.state_dir.mkdir(parents=True, mode=0o700, exist_ok=True)
        _check_private_dir(self.config.state_dir)
        _validate_socket_path(self.config.state_dir, self.config.socket_path)

        lock_path = self.config.state_dir / "supervisor.lock"
        if os.path.islink(lock_path):
            raise ValueError("supervisor state lock must not be a symlink")
        inherited_raw = os.environ.pop("SWITCHYARD_SUPERVISOR_LOCK_FD", None)
        if inherited_raw is not None:
            try:
                inherited_fd = int(inherited_raw)
            except ValueError as exc:
                raise ValueError("invalid inherited supervisor lock fd") from exc
            if inherited_fd < 3 or not lock_path.exists():
                raise ValueError("invalid inherited supervisor lock fd")
            fd_stat = os.fstat(inherited_fd)
            path_stat = os.lstat(lock_path)
            if (fd_stat.st_dev, fd_stat.st_ino) != (path_stat.st_dev, path_stat.st_ino):
                raise ValueError("inherited supervisor lock fd does not match supervisor.lock")
            os.set_inheritable(inherited_fd, False)
            self._state_lock = os.fdopen(inherited_fd, "r+b")
        else:
            self._state_lock = os.fdopen(
                os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600), "r+b"
            )
        try:
            if os.fstat(self._state_lock.fileno()).st_mode & 0o077:
                raise ValueError("supervisor state lock must be private (chmod 600)")
            try:
                fcntl.flock(self._state_lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise ValueError("another supervisor owns this state directory") from exc
            _prepare_socket(self.config.socket_path, unlink_stale=False)
            self.registry = (
                build_registry_from_config(config.workers_config)
                if config.workers_config is not None else WorkerRegistry()
            )
            # Reuses JobStore directly: enforces single-owner flock on <state_db>.lock
            # + legacy DB lock probe; Supervisor runs receipt-aware startup recovery.
            self.store = JobStore(config.state_db, recover_on_open=False)
            self.workspace_locks = WorkspaceLockStore()
            self.output_store = OutputStore(
                self.config.state_dir / "logs",
                max_job_bytes=config.max_output_bytes,
                default_read_bytes=config.default_read_bytes,
                max_read_bytes=config.max_read_bytes,
            )
            self.heartbeat = Heartbeat(config.state_dir)
            self.token = secrets.token_hex(32)
            self.reservations: dict[Path, set[str]] = {}
            self._monitor_tasks: dict[str, asyncio.Task] = {}
            self._reader_tasks: dict[str, asyncio.Task] = {}
            self._stdin_tasks: dict[str, asyncio.Task] = {}
            self._output_failures: set[str] = set()
            self.unpersisted_jobs: set[str] = set()
            self.journal_healthy = True
            self.output_healthy = True
            self.started_monotonic = time.monotonic()
            self.stop_event = asyncio.Event()
            self._heartbeat_task: asyncio.Task | None = None
            self._guardian_recovery_task: asyncio.Task | None = None
            self._pending_guardian_jobs: dict[str, Path] = {}
            self._pending_guardian_deadlines: dict[str, float] = {}
            self._pending_legacy_drains: dict[str, dict] = {}
            self._drain_deadlines: dict[tuple[str, str], float] = {}
            self._server: asyncio.AbstractServer | None = None
            self._recover_on_startup()
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self.store is not None:
            try:
                self.store.close()
            except Exception:
                pass
        if self._state_lock is not None:
            try:
                self._state_lock.close()
            except Exception:
                pass

    def _launch_evidence(self, row, *, live: bool = True) -> tuple[receipt.Verdict, identity.ProcessIdentity | None]:
        job_id = row["job_id"]
        launch_tag = row["launch_tag"]
        launch_gen = row["launch_generation"]
        has_partial_ident = any(
            row[col] is not None for col in ("worker_pid", "worker_start", "worker_tag")
        )
        ident = identity.identity_from_row(
            row["worker_pid"], row["worker_start"], row["worker_tag"]
        )
        if has_partial_ident and ident is None:
            return receipt.Verdict(
                receipt.MISMATCHED, "incomplete recorded worker identity in journal"
            ), None
        if not isinstance(launch_tag, str) or not launch_tag:
            return receipt.Verdict(
                receipt.MISMATCHED, "job has no persisted pre-launch tag"
            ), ident
        if not isinstance(launch_gen, str) or not launch_gen:
            return receipt.Verdict(
                receipt.MISMATCHED, "job has no persisted launch generation"
            ), ident
        if ident is not None and ident.tag != launch_tag:
            return receipt.Verdict(
                receipt.MISMATCHED, "recorded worker tag differs from launch tag"
            ), ident
        try:
            path = receipt.path_for(self.config.state_dir, job_id)
        except ValueError as exc:
            return receipt.Verdict(receipt.MISMATCHED, str(exc)), ident
        verdict = receipt.validate(
            path, job_id=job_id, tag=launch_tag, generation=launch_gen, live=live
        )
        if ident is not None and verdict.ok and not receipt.matches(
            verdict, pid=ident.pid, start_token=ident.start_token, tag=ident.tag
        ):
            return receipt.Verdict(
                receipt.MISMATCHED,
                "launch receipt pid/start_token/tag contradicts journal worker identity",
                verdict.receipt,
            ), ident
        if ident is None and verdict.ok and verdict.receipt is not None:
            ident = identity.ProcessIdentity(
                verdict.receipt.pid, verdict.receipt.start_token, verdict.receipt.tag
            )
        return verdict, ident

    def _drain_state(self, job_id: str, role: str, pgid: int) -> str:
        """Nonblocking process-group drain check driven by the recovery loop.

        A just-exited worker can still have a short-lived helper child inside
        its process group.  Record a deadline on first observation and let the
        periodic recovery loop recheck until the group drains or the grace
        expires; descendants that remain past the deadline keep quarantine.
        """
        if not _group_exists(pgid):
            self._drain_deadlines.pop((job_id, role), None)
            return "drained"
        key = (job_id, role)
        now = time.monotonic()
        deadline = self._drain_deadlines.get(key)
        if deadline is None:
            self._drain_deadlines[key] = now + ORPHAN_DRAIN_SECONDS
            return "pending"
        if now < deadline:
            return "pending"
        self._drain_deadlines.pop(key, None)
        return "expired"

    def _clear_drain_deadlines(self, job_id: str) -> None:
        for key in [k for k in self._drain_deadlines if k[0] == job_id]:
            self._drain_deadlines.pop(key, None)

    def _recover_guardian_job(self, row, root: Path) -> bool:
        """Recover a guardian-backed job from persisted execution evidence.

        Returns True if the job is guardian-backed (handled here), False if it
        has no guardian expectation and should use legacy receipt recovery.
        """
        return self._recover_guardian_job_status(row, root) != "not_guardian"

    def _recover_guardian_job_status(self, row, root: Path) -> str:
        """Recover a guardian-backed job and classify whether rechecking may continue.

        Returns one of:
        - ``"not_guardian"``: no guardian expectation exists.
        - ``"done"``: transitioned to a terminal/orphaned state (or journal failed).
        - ``"retry"``: pending guardian or active collector finalization; safe to recheck.
        - ``"quarantined"``: permanently inconclusive/mismatched; keep quarantined without polling.
        """
        job_id = row["job_id"]
        exp_path = execution_evidence.expectation_path(self.config.state_dir, job_id)
        if not os.path.lexists(exp_path):
            return "not_guardian"

        state = row["state"]

        def _ensure_unknown(reason: str) -> None:
            if state != "unknown":
                self._persist_transition(
                    job_id,
                    "unknown",
                    row["output"],
                    bool(row["truncated"]),
                    reason,
                )

        rec = recovery.classify(self.config.state_dir, job_id)
        binding = rec.evidence.binding
        journal_tag = row["launch_tag"] if "launch_tag" in row.keys() else None
        journal_gen = row["launch_generation"] if "launch_generation" in row.keys() else None
        if (
            not isinstance(journal_tag, str)
            or not journal_tag
            or not isinstance(journal_gen, str)
            or not journal_gen
            or binding.get("job_id") != job_id
            or binding.get("launch_tag") != journal_tag
            or binding.get("launch_generation") != journal_gen
        ):
            _ensure_unknown(
                "guardian execution evidence launch identity does not match journal;"
                " outcome unknown, not replayed, workspace quarantined"
            )
            return "quarantined"

        if rec.pending:
            _ensure_unknown(
                f"guardian still active ({rec.guardian_liveness}); outcome unknown,"
                " not replayed, workspace reserved"
            )
            return "retry"

        if not rec.resolved or (
            rec.outcome == execution_evidence.SUCCEEDED and not rec.evidence.execution_confirmed
        ):
            _ensure_unknown(
                f"guardian recovery inconclusive ({rec.verdict}): {rec.detail};"
                " outcome unknown, not replayed, workspace quarantined"
            )
            records = rec.evidence.records.values()
            if (
                not rec.resolved
                and any(r.state == execution_evidence.UNCONFIRMED for r in records)
                and not any(
                    r.state in (execution_evidence.CORRUPT, execution_evidence.MISMATCHED)
                    for r in records
                )
            ):
                return "retry"
            return "quarantined"

        if rec.outcome in (
            execution_evidence.SUCCEEDED,
            execution_evidence.FAILED,
            execution_evidence.SIGNALLED,
        ):
            exit_rec = rec.evidence.record(execution_evidence.EXIT)
            worker_ident = (exit_rec.payload or {}).get("worker") if exit_rec.ok else None
            worker_pid = worker_ident.get("pid") if isinstance(worker_ident, dict) else None
            if not isinstance(worker_pid, int) or isinstance(worker_pid, bool) or worker_pid <= 0:
                _ensure_unknown(
                    "worker process group could not be identified from recovered execution"
                    " evidence; outcome unknown, not replayed, workspace quarantined"
                )
                return "quarantined"
            drain = self._drain_state(job_id, "worker", worker_pid)
            if drain == "pending":
                return "retry"
            if drain == "expired":
                exit_code = (
                    rec.evidence.termination.get("exit_code")
                    if isinstance(rec.evidence.termination, dict)
                    else None
                )
                self._persist_transition(
                    job_id,
                    "orphaned",
                    row["output"],
                    bool(row["truncated"]),
                    f"worker exited ({rec.outcome}) while descendants remain active in its"
                    f" process group {worker_pid}; workspace quarantined, not replayed",
                    exit_code=exit_code,
                )
                return "done"

        g_pid = rec.guardian.get("pid") if isinstance(rec.guardian, dict) else None
        if isinstance(g_pid, int) and not isinstance(g_pid, bool) and g_pid > 0:
            drain = self._drain_state(job_id, "guardian", g_pid)
            if drain == "pending":
                return "retry"
            if drain == "expired":
                _ensure_unknown(
                    f"guardian process group {g_pid} still exists after drain grace;"
                    " outcome unknown, not replayed, workspace quarantined"
                )
                return "quarantined"

        c_rec = collector.read_collector_record(
            self.output_store.output_dir, job_id, require_confirmed=True
        )
        c_status = (c_rec or {}).get("status")
        try:
            meta = self.output_store.metadata(job_id)
        except OutputStorageError:
            meta = None

        if (
            c_status != "exited_ok"
            or meta is None
            or not meta["finalized"]
        ):
            _ensure_unknown(
                f"output collector incomplete ({c_status or 'missing'});"
                " outcome unknown, not replayed, workspace quarantined"
            )
            if c_status in (None, "running", "ready"):
                return "retry"
            return "quarantined"

        if rec.outcome == execution_evidence.SUCCEEDED:
            target_state = "succeeded"
            exit_code = (
                rec.evidence.termination.get("exit_code")
                if isinstance(rec.evidence.termination, dict)
                else 0
            )
            reason = (
                f"recovered confirmed guardian success ({rec.detail});"
                " output is an unverified worker report"
            )
        else:
            target_state = "failed"
            exit_code = (
                rec.evidence.termination.get("exit_code")
                if isinstance(rec.evidence.termination, dict)
                else None
            )
            reason = (
                f"recovered confirmed guardian {rec.outcome} ({rec.detail});"
                " output is an unverified worker report"
            )

        if self._persist_transition(
            job_id,
            target_state,
            row["output"],
            bool(meta["truncated"]),
            reason,
            exit_code=exit_code,
            collector_state="exited_ok",
        ):
            self._release(root, job_id)
        return "done"

    def _recover_on_startup(self) -> None:
        """Fail-closed startup recovery using persisted launch expectations and receipts."""
        for row in self.store.visible():
            job_id = row["job_id"]
            root = Path(row["root"])
            state = row["state"]
            if state in ("queued", "running", *UNRESOLVED_STATES):
                self._reserve(root, job_id, recover=True)
            elif state in ("succeeded", "failed", "reconciled"):
                try:
                    self.workspace_locks.release(
                        root,
                        job_id,
                        state_db=self.config.state_db,
                        workspace_id=row["workspace_id"] if "workspace_id" in row.keys() else None,
                    )
                except WorkspaceLockError:
                    pass
            if state in ("queued", "running", "unknown"):
                status = self._recover_guardian_job_status(row, root)
                if status != "not_guardian":
                    if status == "retry" and self.journal_healthy and job_id not in self.unpersisted_jobs:
                        self._pending_guardian_jobs[job_id] = root
                        self._pending_guardian_deadlines[job_id] = (
                            time.monotonic() + self.config.guardian_recovery_timeout
                        )
                    continue
            if state not in ("queued", "running"):
                continue
            verdict, ident = self._launch_evidence(row, live=True)
            verified = ident is not None and ident.verify()
            corroborated = verified and receipt.matches(
                verdict, pid=ident.pid, start_token=ident.start_token, tag=ident.tag
            )
            evidence_json = verdict.receipt.to_json() if verdict.receipt is not None else None
            if corroborated:
                reason = (
                    "launch receipt and process identity verified after restart;"
                    " worker outcome unknown without active supervision, not replayed"
                )
                extra = {
                    "worker_pid": ident.pid,
                    "worker_start": ident.start_token,
                    "worker_tag": ident.tag,
                    "receipt_state": receipt.OK,
                    "receipt": evidence_json,
                }
            else:
                reason = (
                    f"launch receipt rejected ({verdict.state}): {verdict.detail};"
                    " outcome unknown, not replayed, workspace quarantined"
                )
                extra = {
                    "receipt_state": verdict.state,
                    "receipt": evidence_json,
                }
            self._persist_transition(
                job_id,
                "unknown",
                row["output"],
                bool(row["truncated"]),
                reason,
                **extra,
            )

        for ack_row in self.store.acknowledged_jobs():
            try:
                self._release_for_job(
                    ack_row,
                    audit_evidence="supervisor startup recovery",
                    audit_reason="resuming interrupted workspace ownership release for acknowledged job",
                )
            except (WorkspaceLockError, OSError, sqlite3.Error):
                pass

    def prepare_launch(
        self,
        job_id: str,
        worker: str,
        workspace: str,
        root: Path,
        prompt: str,
        *,
        idempotency_key: str | None = None,
        exclusive: bool = False,
    ) -> dict:
        """Atomically persist launch tag and generation before any process is spawned."""
        launch_tag = secrets.token_hex(16)
        launch_generation = self.generation
        receipt_path = receipt.path_for(self.config.state_dir, job_id)
        canonical = canonical_workspace_root(root)
        owner_rec = self.workspace_locks.acquire(
            canonical,
            job_id,
            state_dir=self.config.state_dir,
            state_db=self.config.state_db,
            supervisor_generation=self.generation,
            exclusive_same_db=exclusive,
        )
        try:
            create_res = self.store.create(
                job_id,
                worker,
                workspace,
                canonical,
                prompt,
                launch_tag=launch_tag,
                launch_generation=launch_generation,
                generation=self.generation,
                idempotency_key=idempotency_key,
                workspace_id=owner_rec.workspace_id,
                workspace_lock_domain=owner_rec.lock_domain,
            )
        except (OSError, sqlite3.Error):
            self.journal_healthy = False
            try:
                self.workspace_locks.release(canonical, job_id, state_db=self.config.state_db)
            except WorkspaceLockError:
                pass
            raise
        if create_res is not None and create_res.replayed:
            try:
                self.workspace_locks.release(canonical, job_id, state_db=self.config.state_db)
            except WorkspaceLockError:
                pass
            return {
                "job_id": create_res.job_id,
                "created": False,
                "replayed": True,
                "job": create_res.job,
            }
        self.reservations.setdefault(canonical, set()).add(job_id)
        return {
            "job_id": job_id,
            "created": True,
            "replayed": False,
            "launch_tag": launch_tag,
            "launch_generation": launch_generation,
            "receipt_path": receipt_path,
            "env": {
                identity.TAG_ENV: launch_tag,
                receipt.GENERATION_ENV: launch_generation,
                receipt.PATH_ENV: str(receipt_path),
                "SWITCHYARD_JOB_ID": job_id,
            },
        }

    def verify_launch_receipt(self, job_id: str, *, live: bool = True) -> receipt.Verdict:
        """Validate a job's receipt against its persisted launch tag and generation."""
        row = self.store.get(job_id)
        if row is None:
            raise ValueError(f"unknown job: {job_id}")
        verdict, _ = self._launch_evidence(row, live=live)
        return verdict

    def _reserve(self, root: Path, job_id: str, *, recover: bool = False) -> None:
        canonical = Path(root).expanduser().resolve(strict=False)
        try:
            resolved = canonical_workspace_root(canonical)
            self.workspace_locks.acquire(
                resolved,
                job_id,
                state_dir=self.config.state_dir,
                state_db=self.config.state_db,
                supervisor_generation=self.generation,
                exclusive_same_db=not recover,
            )
            canonical = resolved
        except (WorkspaceBusyError, WorkspaceLockError):
            if not recover:
                raise
        self.reservations.setdefault(canonical, set()).add(job_id)

    def _release(
        self,
        root: Path,
        job_id: str,
        *,
        expected_lock_domain: str | None = None,
        workspace_id: str | None = None,
    ) -> bool:
        canonical = Path(root).expanduser().resolve(strict=False)
        owners = self.reservations.get(canonical)
        if owners is not None:
            owners.discard(job_id)
            if not owners:
                self.reservations.pop(canonical, None)
        return self.workspace_locks.release(
            canonical,
            job_id,
            state_db=self.config.state_db,
            workspace_id=workspace_id,
            expected_lock_domain=expected_lock_domain,
        )

    def _matching_owner(self, row: dict) -> dict | None:
        job_id = row["job_id"]
        root = Path(row["root"])
        expected_domain = row["workspace_lock_domain"] if "workspace_lock_domain" in row else None
        expected_ws_id = row["workspace_id"] if "workspace_id" in row else None
        if not (root / ".git").exists() and expected_domain is None:
            return None
        owner_rec = self.workspace_locks.owner(
            root, expected_lock_domain=expected_domain if (root / ".git").exists() else expected_domain
        )
        if owner_rec is None:
            return None
        resolved_db = str(Path(self.config.state_db).expanduser().resolve(strict=False))
        owner_ids = list(owner_rec.get("job_ids") or [owner_rec.get("job_id")])
        if owner_rec.get("state_db") != resolved_db or job_id not in owner_ids:
            return None
        if expected_ws_id is not None and owner_rec.get("workspace_id") != expected_ws_id:
            raise WorkspaceLockError(
                f"persisted workspace_id {expected_ws_id!r} does not match owner record {owner_rec.get('workspace_id')!r}"
            )
        return owner_rec

    def _release_for_job(
        self,
        row: dict,
        *,
        audit_evidence: str | None = None,
        audit_reason: str | None = None,
    ) -> bool:
        job_id = row["job_id"]
        owner_rec = self._matching_owner(row)
        if owner_rec is None:
            canonical = Path(row["root"]).expanduser().resolve(strict=False)
            owners = self.reservations.get(canonical)
            if owners is not None:
                owners.discard(job_id)
                if not owners:
                    self.reservations.pop(canonical, None)
            return False
        ws_id = str(owner_rec["workspace_id"])
        domain = str(owner_rec["lock_domain"])
        if audit_evidence is not None and audit_reason is not None:
            existing_audits = self.store.ownership_recoveries(job_id)
            if not any(
                a.get("workspace_id") == ws_id and a.get("lock_domain") == domain
                for a in existing_audits
            ):
                self.store.record_ownership_recovery(
                    job_id,
                    workspace_id=ws_id,
                    lock_domain=domain,
                    prior_state=row["state"],
                    evidence=audit_evidence,
                    reason=audit_reason,
                )
        return self._release(
            Path(row["root"]),
            job_id,
            expected_lock_domain=domain,
            workspace_id=ws_id,
        )

    def _holders(self, root: Path, *, expected_lock_domain: str | None = None) -> frozenset[str]:
        canonical = Path(root).expanduser().resolve(strict=False)
        owners = set(self.reservations.get(canonical, ()))
        if (not canonical.exists() or not (canonical / ".git").exists()) and expected_lock_domain is None:
            return frozenset(owners)
        ext_owner = self.workspace_locks.owner(canonical, expected_lock_domain=expected_lock_domain)
        if ext_owner is not None:
            for jid in ext_owner.get("job_ids") or [ext_owner["job_id"]]:
                if isinstance(jid, str) and jid:
                    owners.add(jid)
        return frozenset(owners)

    def _write_token(self) -> None:
        path = self.config.state_dir / "token"
        fd = os.open(path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(self.token + "\n")
        os.chmod(path, 0o600)

    def _write_heartbeat(self, state: str) -> None:
        self.heartbeat.write({
            "generation": self.generation,
            "pid": os.getpid(),
            "start_token": self.start_token,
            "state": state,
            "state_db": str(self.config.state_db),
            "uptime_seconds": round(time.monotonic() - self.started_monotonic, 3),
            "journal_healthy": self.journal_healthy,
            "output_healthy": self.output_healthy,
        })

    async def _beat(self) -> None:
        while True:
            self._write_heartbeat("running")
            await asyncio.sleep(self.config.heartbeat_interval)

    def _ensure_recovery_loop(self) -> None:
        if not (self._pending_guardian_jobs or self._pending_legacy_drains):
            return
        if self._guardian_recovery_task is not None and not self._guardian_recovery_task.done():
            return
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return
        self._guardian_recovery_task = asyncio.create_task(self._guardian_recovery_loop())

    def _defer_guardian_drain(self, job_id: str, root: Path) -> None:
        if job_id not in self._pending_guardian_jobs:
            self._pending_guardian_jobs[job_id] = root
            self._pending_guardian_deadlines.setdefault(
                job_id, time.monotonic() + self.config.guardian_recovery_timeout
            )
        self._ensure_recovery_loop()

    def _defer_legacy_drain(
        self,
        job_id: str,
        root: Path,
        pgid: int,
        collector_proc: subprocess.Popen,
        exit_code: int,
    ) -> None:
        self._pending_legacy_drains[job_id] = {
            "root": root,
            "pgid": pgid,
            "collector_proc": collector_proc,
            "exit_code": exit_code,
        }
        self._ensure_recovery_loop()

    def _recheck_legacy_drains_once(self) -> None:
        for job_id, entry in list(self._pending_legacy_drains.items()):
            if not self.journal_healthy or job_id in self.unpersisted_jobs:
                self._pending_legacy_drains.pop(job_id, None)
                self._clear_drain_deadlines(job_id)
                continue
            row = self.store.get(job_id)
            if (
                row is None
                or row["forgotten"]
                or row["state"] not in ("queued", "running", "unknown")
            ):
                self._pending_legacy_drains.pop(job_id, None)
                self._clear_drain_deadlines(job_id)
                continue
            drain = self._drain_state(job_id, "worker", entry["pgid"])
            if drain == "pending":
                continue
            self._pending_legacy_drains.pop(job_id, None)
            self._clear_drain_deadlines(job_id)
            exit_code = entry["exit_code"]
            if drain == "expired":
                self._persist_transition(
                    job_id,
                    "orphaned",
                    "",
                    False,
                    f"worker exited with code {exit_code} while descendants remain"
                    " active in its process group; workspace quarantined, not replayed",
                    exit_code=exit_code,
                )
                continue
            collector_proc = entry["collector_proc"]
            if collector_proc.poll() is None:
                current = self.store.get(job_id)
                if current is None or current["state"] not in UNRESOLVED_STATES:
                    self._persist_transition(
                        job_id,
                        "unknown",
                        "",
                        False,
                        "worker exited while output collector had not yet observed EOF;"
                        " output not finalized and workspace quarantined",
                        exit_code=exit_code,
                    )
                continue
            c_rec = collector.read_collector_record(self.output_store.output_dir, job_id)
            c_status = (c_rec or {}).get("status")
            try:
                meta = self.output_store.metadata(job_id)
            except OutputStorageError:
                meta = None
            if (
                collector_proc.returncode != collector.EXIT_OK
                or (c_status is not None and c_status != "exited_ok")
                or meta is None
                or not meta["finalized"]
            ):
                self.output_healthy = False
                self._output_failures.add(job_id)
                current = self.store.get(job_id)
                if current is None or current["state"] not in UNRESOLVED_STATES:
                    self._persist_transition(
                        job_id,
                        "unknown",
                        "",
                        False,
                        f"output collector failed or output incomplete ({c_status or collector_proc.returncode});"
                        " worker outcome unconfirmed",
                        exit_code=exit_code,
                        collector_state=c_status or "failed",
                    )
                continue
            current = self.store.get(job_id)
            if current is not None and current["state"] in UNRESOLVED_STATES:
                continue
            state = "succeeded" if exit_code == 0 else "failed"
            reason = (
                f"worker exited with code {exit_code};"
                " output is an unverified worker report"
            )
            if self._persist_transition(
                job_id,
                state,
                "",
                bool(meta["truncated"]),
                reason,
                exit_code=exit_code,
                collector_state="exited_ok",
            ):
                self._release(entry["root"], job_id)

    def _recheck_guardian_jobs_once(self) -> int:
        if not self.journal_healthy or not (
            self._pending_guardian_jobs or self._pending_legacy_drains
        ):
            return 0
        now = time.monotonic()
        for job_id, root in list(self._pending_guardian_jobs.items()):
            if not self.journal_healthy or job_id in self.unpersisted_jobs:
                self._pending_guardian_jobs.pop(job_id, None)
                self._pending_guardian_deadlines.pop(job_id, None)
                self._clear_drain_deadlines(job_id)
                continue
            deadline = self._pending_guardian_deadlines.get(job_id)
            if deadline is not None and now >= deadline:
                self._pending_guardian_jobs.pop(job_id, None)
                self._pending_guardian_deadlines.pop(job_id, None)
                self._clear_drain_deadlines(job_id)
                continue
            row = self.store.get(job_id)
            if (
                row is None
                or row["forgotten"]
                or row["state"] not in ("queued", "running", "unknown")
            ):
                self._pending_guardian_jobs.pop(job_id, None)
                self._pending_guardian_deadlines.pop(job_id, None)
                self._clear_drain_deadlines(job_id)
                continue
            status = self._recover_guardian_job_status(row, root)
            if status != "retry":
                self._pending_guardian_jobs.pop(job_id, None)
                self._pending_guardian_deadlines.pop(job_id, None)
                self._clear_drain_deadlines(job_id)
        self._recheck_legacy_drains_once()
        return len(self._pending_guardian_jobs) + len(self._pending_legacy_drains)

    async def _guardian_recovery_loop(self) -> None:
        while (
            (self._pending_guardian_jobs or self._pending_legacy_drains)
            and self.journal_healthy
            and not self.stop_event.is_set()
        ):
            await asyncio.sleep(self.config.heartbeat_interval)
            if self.stop_event.is_set():
                break
            remaining = self._recheck_guardian_jobs_once()
            if remaining == 0:
                break

    async def serve(self) -> None:
        socket_path = self.config.socket_path
        try:
            self._write_token()
            _prepare_socket(socket_path, unlink_stale=True)
            self._server = await asyncio.start_unix_server(
                self._handle, path=str(socket_path), backlog=64
            )
            os.chmod(socket_path, 0o600)
            self._write_heartbeat("running")
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGTERM, signal.SIGINT):
                try:
                    loop.add_signal_handler(sig, self.stop_event.set)
                except NotImplementedError:  # pragma: no cover
                    pass
            self._heartbeat_task = asyncio.create_task(self._beat())
            if self._pending_guardian_jobs:
                self._guardian_recovery_task = asyncio.create_task(self._guardian_recovery_loop())
            print(f"supervisor {self.generation} listening on {socket_path}", flush=True)
            await self.stop_event.wait()
        finally:
            await self._shutdown()

    async def _shutdown(self) -> None:
        bound = self._server is not None
        if bound:
            self._server.close()
            await self._server.wait_closed()
        if self._heartbeat_task is not None:
            self._heartbeat_task.cancel()
            try:
                await self._heartbeat_task
            except (asyncio.CancelledError, Exception):
                pass
        if self._guardian_recovery_task is not None:
            self._guardian_recovery_task.cancel()
            try:
                await self._guardian_recovery_task
            except (asyncio.CancelledError, Exception):
                pass
        for task in (
            *self._monitor_tasks.values(),
            *self._reader_tasks.values(),
            *self._stdin_tasks.values(),
        ):
            task.cancel()
        for task in (
            *self._monitor_tasks.values(),
            *self._reader_tasks.values(),
            *self._stdin_tasks.values(),
        ):
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
        if bound:
            self.config.socket_path.unlink(missing_ok=True)
            self._write_heartbeat("stopped")
        self.close()

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            raw_socket = writer.get_extra_info("socket")
            uid = peer_uid(raw_socket) if raw_socket is not None else None
            if uid is None or uid != os.getuid():
                raise ProtocolError("unauthorized", "peer credentials unavailable or uid mismatch")
            line = await asyncio.wait_for(reader.readline(), timeout=10)
            request = decode_request(line)
            result = await self._dispatch(request)
            writer.write(encode_ok(result))
        except ProtocolError as exc:
            writer.write(encode_error(exc.code, exc.message))
        except asyncio.TimeoutError:
            writer.write(encode_error("timeout", "request read timed out"))
        except (ConnectionResetError, BrokenPipeError):
            return
        except Exception:
            writer.write(encode_error("internal", "supervisor error; inspect supervisor logs"))
        finally:
            try:
                await writer.drain()
            except (ConnectionResetError, BrokenPipeError):
                pass
            writer.close()

    async def _dispatch(self, request: dict) -> dict:
        if not hmac.compare_digest(request["token"], self.token):
            raise ProtocolError("unauthorized", "invalid supervisor token")
        op = request["op"]
        args = request["args"]
        if op == "ping":
            return self._ping()
        if op == "targets":
            return {
                "workers": [
                    {"name": w.name, "available": bool(w.is_available()),
                     "capabilities": sorted(w.capabilities)}
                    for w in self.registry.list_workers() if isinstance(w, CLI_WORKERS)
                ],
                "workspaces": sorted(self.config.workspaces),
                "execution_boundary": "working directory only; not a sandbox",
                "supervisor_generation": self.generation,
            }
        if op == "list":
            return self._list()
        if op == "result":
            return self._result(args)
        if op == "acknowledge":
            return self._acknowledge(args)
        if op == "submit":
            return await self._submit(args)
        if op == "wait":
            return await self._wait(args)
        if op == "stop":
            asyncio.get_running_loop().call_later(0.05, self.stop_event.set)
            return {"generation": self.generation, "stopping": True}
        raise ProtocolError("unknown_op", "unknown operation")

    def _ping(self) -> dict:
        return {
            "supervisor_pid": os.getpid(),
            "supervisor_start_token": self.start_token,
            "supervisor_generation": self.generation,
            "state_dir": str(self.config.state_dir),
            "state_db": str(self.config.state_db),
            "socket_path": str(self.config.socket_path),
            "heartbeat_interval": self.config.heartbeat_interval,
            "uptime_seconds": round(time.monotonic() - self.started_monotonic, 3),
            "journal_healthy": self.journal_healthy,
            "output_healthy": self.output_healthy,
            "max_output_bytes": self.config.max_output_bytes,
            "quarantined_workspaces": sorted(str(p) for p in self.reservations),
            "platform": sys.platform,
        }

    def _persist_transition(
        self,
        job_id: str,
        state: str,
        output: str = "",
        truncated: bool = False,
        reason: str = "",
        **extra,
    ) -> bool:
        try:
            self.store.transition(job_id, state, output, truncated, reason, **extra)
        except (OSError, sqlite3.Error):
            self.journal_healthy = False
            self.unpersisted_jobs.add(job_id)
            return False
        self.unpersisted_jobs.discard(job_id)
        return True

    def _effective_job_state(self, row) -> tuple[str, bool, str]:
        last_durable_state = row["state"]
        state_persisted = row["job_id"] not in self.unpersisted_jobs
        effective_state = "unknown" if not state_persisted else last_durable_state
        return effective_state, state_persisted, last_durable_state

    def _list(self) -> dict:
        jobs = []
        for row in self.store.visible():
            effective_state, state_persisted, last_durable_state = self._effective_job_state(row)
            expected_domain = row["workspace_lock_domain"] if "workspace_lock_domain" in row.keys() else None
            try:
                quarantined = row["job_id"] in self._holders(
                    Path(row["root"]),
                    expected_lock_domain=expected_domain if (Path(row["root"]) / ".git").exists() else None,
                )
            except WorkspaceLockError:
                quarantined = True
            jobs.append({
                "job_id": row["job_id"],
                "worker": row["worker"],
                "workspace": row["workspace"],
                "state": effective_state,
                "state_persisted": state_persisted,
                "last_durable_state": last_durable_state,
                "quarantined": quarantined,
                "created_at": row["created_at"],
                "updated_at": row["updated_at"],
            })
        return {
            "jobs": jobs,
            "journal_healthy": self.journal_healthy,
            "supervisor_generation": self.generation,
        }

    def record_output(self, job_id: str, data: bytes | str):
        """Append output for ``job_id``, degrading conservatively on storage failure."""
        try:
            return self.output_store.append(job_id, data)
        except OutputStorageError:
            self.output_healthy = False
            self._output_failures.add(job_id)
            row = self.store.get(job_id)
            if row is not None:
                self._reserve(Path(row["root"]), job_id)
                if row["state"] not in UNRESOLVED_STATES:
                    self._persist_transition(
                        job_id, "unknown", "", False,
                        "output storage failed; worker outcome unconfirmed",
                    )
            raise

    async def _await_receipt(
        self, path: Path, *, job_id: str, tag: str, generation: str
    ) -> receipt.Verdict:
        deadline = time.monotonic() + RECEIPT_WAIT
        while True:
            verdict = receipt.validate(
                path, job_id=job_id, tag=tag, generation=generation, live=True
            )
            transient = verdict.state in (receipt.MISSING, receipt.UNCONFIRMED)
            if not transient or time.monotonic() >= deadline:
                return verdict
            await asyncio.sleep(0.005)

    async def _await_collector_ready(
        self, collector_proc: subprocess.Popen, job_id: str
    ) -> tuple[int, str] | None:
        deadline = time.monotonic() + COLLECTOR_READY_WAIT
        while True:
            if collector_proc.poll() is not None:
                return None
            rec = collector.read_collector_record(
                self.output_store.output_dir, job_id, require_confirmed=True
            )
            if (
                rec is not None
                and rec.get("status") == "ready"
                and rec.get("job_id") == job_id
                and rec.get("collector_pid") == collector_proc.pid
                and isinstance(rec.get("collector_start_token"), str)
                and rec["collector_start_token"]
            ):
                observed = await asyncio.to_thread(identity.start_token, collector_proc.pid)
                if observed == rec["collector_start_token"]:
                    return collector_proc.pid, rec["collector_start_token"]
            if time.monotonic() >= deadline:
                return None
            await asyncio.sleep(0.005)

    async def _deliver_stdin(self, job_id: str, pipe, data: bytes) -> None:
        def _write() -> None:
            try:
                pipe.write(data)
                pipe.flush()
            except OSError:
                pass
            finally:
                try:
                    pipe.close()
                except OSError:
                    pass

        try:
            await asyncio.to_thread(_write)
        finally:
            self._stdin_tasks.pop(job_id, None)

    async def _reap_when_exited(self, job_id: str, popen: subprocess.Popen) -> None:
        """Non-blocking background reaper for a still-alive direct child; sends no signals."""
        try:
            while popen.poll() is None:
                await asyncio.sleep(0.02)
        finally:
            self._monitor_tasks.pop(job_id, None)

    async def _reap_or_track(self, job_id: str, popen: subprocess.Popen) -> None:
        """Reap an exited direct child now, or track a non-blocking reaper until it exits."""
        if popen.poll() is not None:
            await _reap(popen)
            return
        self._monitor_tasks[job_id] = asyncio.create_task(
            self._reap_when_exited(job_id, popen)
        )

    async def _abandon_launch(
        self,
        job_id: str,
        root: Path,
        popen: subprocess.Popen,
        tag: str,
        *,
        verdict: receipt.Verdict,
    ) -> None:
        ident = identity.capture(popen.pid, tag)
        if ident is not None and await _verify_live_identity(ident):
            gone = await asyncio.to_thread(
                _terminate_group, popen.pid, verify=ident.verify, reap=popen.poll
            )
            if gone:
                await _reap(popen)
                status = "the launched group was terminated after a verified identity check"
            else:
                await self._reap_or_track(job_id, popen)
                status = "termination of the launched group could not be established"
        elif popen.poll() is not None:
            await _reap(popen)
            status = f"the launched process had already exited with code {popen.returncode}"
        else:
            await self._reap_or_track(job_id, popen)
            status = "the launched process could not be verified, so no signal was sent"

        reason = (
            f"launch receipt rejected ({verdict.state}): {verdict.detail};"
            f" {status}; launch not adopted, not replayed, workspace quarantined"
        )
        current = self.store.get(job_id)
        if current is None or current["state"] not in UNRESOLVED_STATES:
            self._persist_transition(
                job_id,
                "unknown",
                "",
                False,
                reason,
                exit_code=popen.poll(),
                receipt_state=verdict.state,
                receipt=verdict.receipt.to_json() if verdict.receipt else None,
            )
        raise ProtocolError("launch_unverified", reason)

    def _replay_submit_response(self, job_row: dict) -> dict:
        effective_state, state_persisted, last_durable_state = self._effective_job_state(job_row)
        return {
            "job_id": job_row["job_id"],
            "state": effective_state,
            "state_persisted": state_persisted,
            "last_durable_state": last_durable_state,
            "created": False,
            "replayed": True,
            "forgotten": bool(job_row["forgotten"]),
        }

    async def _submit(self, args: dict) -> dict:
        worker = require_str(args, "worker")
        workspace = require_str(args, "workspace")
        prompt = require_str(args, "prompt", max_bytes=MAX_PROMPT_BYTES)
        raw_key = require_optional_str(args, "idempotency_key")
        if raw_key is not None:
            try:
                raw_key = validate_idempotency_key(raw_key)
            except ValueError as exc:
                raise ProtocolError("bad_request", str(exc)) from exc
        if not self.journal_healthy:
            raise ProtocolError(
                "journal_unavailable",
                "journal write failed earlier; refusing new dispatch until restart",
            )

        # Resolve idempotent duplicates/conflicts BEFORE worker availability,
        # workspace validation, workspace_busy, and capacity checks that apply
        # only to new execution.
        if raw_key is not None:
            try:
                existing = self.store.idempotency_record(raw_key)
            except (OSError, sqlite3.Error) as exc:
                self.journal_healthy = False
                raise ProtocolError("journal_unavailable", f"journal read failed: {exc}") from exc
            if existing is not None:
                try:
                    job_row = self.store.get(existing["job_id"])
                except (OSError, sqlite3.Error) as exc:
                    self.journal_healthy = False
                    raise ProtocolError("journal_unavailable", f"journal read failed: {exc}") from exc
                if job_row is None:
                    self.journal_healthy = False
                    raise ProtocolError(
                        "journal_unavailable",
                        f"idempotency record references missing job {existing['job_id']!r}",
                    )
                configured_root = self.config.workspaces.get(workspace)
                if configured_root is not None:
                    # If the workspace alias was remapped to a different root,
                    # configured_root != job_row["root"] so fingerprint mismatches
                    # and raises idempotency_conflict (never silently starting new work).
                    replay_root: Path | str = configured_root
                elif workspace == job_row["workspace"]:
                    # Workspace alias was removed from config: preserve historical
                    # replay for the exact original request.
                    replay_root = job_row["root"]
                else:
                    replay_root = ""
                fp = request_fingerprint(
                    worker=worker, workspace=workspace, root=replay_root, prompt=prompt
                )
                if existing["request_fingerprint"] != fp:
                    raise ProtocolError(
                        "idempotency_conflict",
                        f"idempotency_key {raw_key!r} already used with a different request",
                    )
                return self._replay_submit_response(job_row)

        selected = self.registry.get(worker)
        if not isinstance(selected, CLI_WORKERS) or not selected.is_available():
            raise ProtocolError("unknown_worker", "worker is not an available configured CLI worker")
        root = self.config.workspaces.get(workspace)
        if root is None:
            raise ProtocolError("unknown_workspace", "workspace is not configured")
        if not root.is_dir() or not (root / ".git").exists():
            raise ProtocolError("invalid_workspace", "configured workspace is no longer valid")
        try:
            root = canonical_workspace_root(root)
            holders = self._holders(root)
        except WorkspaceLockError as exc:
            raise ProtocolError("workspace_unavailable", str(exc)) from exc
        if holders:
            raise ProtocolError(
                "workspace_busy",
                "workspace reserved by unresolved or active job(s): "
                + ", ".join(sorted(holders)),
            )
        if len(self.store.visible()) >= self.config.max_jobs:
            raise ProtocolError("capacity", "job capacity reached; forget terminal results")

        cmd, stdin_bytes = _worker_command(selected, root, prompt)
        job_id = uuid.uuid4().hex
        try:
            prep = self.prepare_launch(
                job_id, worker, workspace, root, prompt, idempotency_key=raw_key, exclusive=True
            )
        except WorkspaceBusyError as exc:
            raise ProtocolError("workspace_busy", str(exc)) from exc
        except WorkspaceLockError as exc:
            raise ProtocolError("workspace_unavailable", str(exc)) from exc
        except IdempotencyConflictError as exc:
            raise ProtocolError("idempotency_conflict", str(exc)) from exc
        except (OSError, sqlite3.Error) as exc:
            self.journal_healthy = False
            raise ProtocolError("journal_unavailable", f"journal write failed: {exc}") from exc
        if prep.get("replayed"):
            return self._replay_submit_response(prep["job"])

        receipt_path = Path(prep["receipt_path"])
        receipt_path.unlink(missing_ok=True)
        env = {**os.environ, **prep["env"], "PWD": str(root)}

        collector_log_path = self.output_store.output_dir / f"{job_id}.collector.log"
        read_fd, write_fd = os.pipe()
        collector_proc = None
        try:
            log_fd = os.open(
                collector_log_path,
                os.O_CREAT | os.O_WRONLY | os.O_APPEND | getattr(os, "O_NOFOLLOW", 0),
                0o600,
            )
            try:
                collector_proc = subprocess.Popen(
                    collector.collector_argv(
                        self.output_store.output_dir, job_id, self.config.max_output_bytes
                    ),
                    cwd=str(self.config.state_dir),
                    stdin=read_fd,
                    stdout=subprocess.DEVNULL,
                    stderr=log_fd,
                    start_new_session=True,
                    close_fds=True,
                    env=os.environ,
                )
            finally:
                os.close(log_fd)
        except (OSError, ValueError) as exc:
            os.close(write_fd)
            self.output_healthy = False
            self._output_failures.add(job_id)
            if self._persist_transition(
                job_id,
                "failed",
                "",
                False,
                f"output collector failed to start: {exc}",
                collector_state="spawn_failed",
            ):
                self._release(root, job_id)
            raise ProtocolError("collector_failed", f"output collector could not be started: {exc}") from exc
        finally:
            os.close(read_fd)

        ready = await self._await_collector_ready(collector_proc, job_id)
        if ready is None:
            os.close(write_fd)
            if collector_proc.poll() is not None:
                await _reap(collector_proc)
                c_detail = f"collector exited with code {collector_proc.returncode}"
            else:
                c_detail = "collector readiness handshake timed out"
            self.output_healthy = False
            self._output_failures.add(job_id)
            self._persist_transition(
                job_id,
                "unknown",
                "",
                False,
                f"output collector failed readiness handshake ({c_detail}); worker not launched",
                collector_state="failed",
            )
            raise ProtocolError(
                "collector_failed",
                f"output collector failed readiness handshake ({c_detail}); worker not launched (workspace quarantined)",
            )
        collector_pid, collector_start = ready

        async def _refuse_before_spawn(code: str, message: str) -> None:
            try:
                os.close(write_fd)
            except OSError:
                pass
            deadline = time.monotonic() + 2.0
            while collector_proc.poll() is None and time.monotonic() < deadline:
                await asyncio.sleep(0.02)
            if collector_proc.poll() is None:
                try:
                    collector_proc.terminate()
                except OSError:
                    pass
            await _reap(collector_proc)
            raise ProtocolError(code, message)

        if (not self.journal_healthy) or (job_id in self.unpersisted_jobs):
            self.unpersisted_jobs.add(job_id)
            await _refuse_before_spawn(
                "journal_unavailable",
                f"journal became unhealthy during collector readiness; worker {job_id}"
                " not launched (workspace quarantined)",
            )

        try:
            current = self.store.get(job_id)
            holders = self._holders(root)
        except (OSError, sqlite3.Error) as exc:
            self.journal_healthy = False
            self.unpersisted_jobs.add(job_id)
            await _refuse_before_spawn(
                "journal_unavailable",
                f"journal read failed before worker spawn: {exc}",
            )

        if current is None:
            self.journal_healthy = False
            self.unpersisted_jobs.add(job_id)
            await _refuse_before_spawn(
                "journal_unavailable",
                f"job {job_id} missing from journal before worker spawn (workspace quarantined)",
            )

        effective_state, state_persisted, _ = self._effective_job_state(current)
        if not state_persisted or effective_state != "queued" or job_id not in holders:
            self.unpersisted_jobs.add(job_id)
            await _refuse_before_spawn(
                "journal_unavailable" if not state_persisted else "unresolved_job",
                f"job {job_id} is not eligible for launch (state={effective_state},"
                f" quarantined={job_id in holders}); worker not launched",
            )

        if not self._persist_transition(
            job_id,
            "queued",
            "",
            False,
            "output collector ready and identity corroborated",
            collector_pid=collector_pid,
            collector_start=collector_start,
            collector_state="ready",
        ):
            await _refuse_before_spawn(
                "journal_unavailable",
                f"failed to persist collector identity for {job_id}; worker not launched"
                " (workspace quarantined)",
            )

        if self.config.guardian_enabled:
            return await self._submit_guardian(
                job_id=job_id,
                root=root,
                cmd=cmd,
                execution_timeout=selected.timeout,
                env=env,
                stdin_bytes=stdin_bytes,
                prep=prep,
                collector_proc=collector_proc,
                collector_pid=collector_pid,
                collector_start=collector_start,
                write_fd=write_fd,
                refuse_before_spawn=_refuse_before_spawn,
            )

        try:
            popen = subprocess.Popen(
                [*receipt.launcher_argv(), *cmd],
                cwd=str(root),
                stdin=subprocess.PIPE if stdin_bytes is not None else subprocess.DEVNULL,
                stdout=write_fd,
                stderr=subprocess.STDOUT,
                start_new_session=True,
                close_fds=True,
                env=env,
            )
        except (OSError, ValueError) as exc:
            if self._persist_transition(
                job_id,
                "failed",
                "",
                False,
                f"worker failed to start: {exc}",
                collector_pid=collector_pid,
                collector_start=collector_start,
                collector_state="ready",
            ):
                self._release(root, job_id)
            raise ProtocolError("spawn_failed", f"worker could not be started: {exc}") from exc
        finally:
            os.close(write_fd)

        if stdin_bytes is not None and popen.stdin is not None:
            self._stdin_tasks[job_id] = asyncio.create_task(
                self._deliver_stdin(job_id, popen.stdin, stdin_bytes)
            )

        verdict = await self._await_receipt(
            receipt_path,
            job_id=job_id,
            tag=prep["launch_tag"],
            generation=prep["launch_generation"],
        )
        if not verdict.ok:
            await self._abandon_launch(
                job_id,
                root,
                popen,
                prep["launch_tag"],
                verdict=verdict,
            )

        ident = identity.capture(popen.pid, prep["launch_tag"])
        live_verified = ident is not None and await _verify_live_identity(ident)
        if not live_verified and popen.poll() is not None:
            # Fast-exiting worker completed after writing a confirmed receipt;
            # use the confirmed receipt's identity so _monitor can finalize exit.
            if ident is None and verdict.receipt is not None and verdict.receipt.pid == popen.pid:
                ident = identity.ProcessIdentity(
                    verdict.receipt.pid, verdict.receipt.start_token, verdict.receipt.tag
                )
            live_verified = ident is not None
        corroborated = (
            live_verified
            and ident is not None
            and receipt.matches(
                verdict, pid=ident.pid, start_token=ident.start_token, tag=ident.tag
            )
        )
        if not corroborated:
            detail = (
                "missing or unverified launch tag/start token"
                if not live_verified
                else "the running process is not the process the receipt recorded"
            )
            current = self.store.get(job_id)
            if current is None or current["state"] not in UNRESOLVED_STATES:
                self._persist_transition(
                    job_id,
                    "unknown",
                    "",
                    False,
                    f"worker identity incomplete ({detail}); termination unverified,"
                    " launch not adopted and not replayed",
                    receipt_state=(receipt.OK if ident is None else receipt.MISMATCHED),
                    receipt=verdict.receipt.to_json() if verdict.receipt else None,
                )
            await self._reap_or_track(job_id, popen)
            raise ProtocolError(
                "identity_unverified",
                f"worker {job_id} could not be identified; termination unverified"
                " and its launch state is unknown (workspace quarantined)",
            )

        current = self.store.get(job_id)
        if (not self.journal_healthy) or (job_id in self.unpersisted_jobs):
            self.unpersisted_jobs.add(job_id)
            gone = await asyncio.to_thread(
                _terminate_group, popen.pid, verify=ident.verify, reap=popen.poll
            )
            if gone:
                await _reap(popen)
                status = "was terminated"
            else:
                await self._reap_or_track(job_id, popen)
                status = "termination could not be established"
            raise ProtocolError(
                "journal_unavailable",
                f"journal became unhealthy during launch; worker {job_id}"
                f" {status} and its launch state is unknown (workspace quarantined)",
            )
        c_rec = collector.read_collector_record(self.output_store.output_dir, job_id)
        if c_rec is not None and c_rec.get("status") in ("storage_failed", "failed"):
            self.output_healthy = False
            self._output_failures.add(job_id)
            if current is None or current["state"] not in UNRESOLVED_STATES:
                self._persist_transition(
                    job_id,
                    "unknown",
                    "",
                    False,
                    f"output collector failed during launch ({c_rec.get('status')});"
                    " worker outcome unconfirmed",
                    collector_pid=collector_pid,
                    collector_start=collector_start,
                    collector_state=c_rec.get("status"),
                )
        if (not self.journal_healthy) or (job_id in self.unpersisted_jobs):
            await self._reap_or_track(job_id, popen)
            raise ProtocolError(
                "journal_unavailable",
                f"journal became unhealthy during launch; worker {job_id}"
                " outcome unconfirmed (workspace quarantined)",
            )
        current = self.store.get(job_id)
        if job_id in self._output_failures or (current is not None and current["state"] in UNRESOLVED_STATES):
            raise ProtocolError(
                "storage_unavailable",
                f"worker {job_id} experienced output or state degradation during launch;"
                " remaining in unresolved quarantined state",
            )

        if not self._persist_transition(
            job_id,
            "running",
            "",
            False,
            "launched in a new session; launch receipt, collector, and identity corroborated",
            worker_pid=ident.pid,
            worker_start=ident.start_token,
            worker_tag=ident.tag,
            receipt_state=receipt.OK,
            receipt=verdict.receipt.to_json() if verdict.receipt else None,
            collector_pid=collector_pid,
            collector_start=collector_start,
            collector_state="ready",
        ):
            gone = await asyncio.to_thread(
                _terminate_group, popen.pid, verify=ident.verify, reap=popen.poll
            )
            if gone:
                await _reap(popen)
                status = "was terminated"
            else:
                await self._reap_or_track(job_id, popen)
                status = "termination could not be established"
            raise ProtocolError(
                "journal_unavailable",
                f"journal write failed after launch; worker {job_id}"
                f" {status} and its launch state is unknown (workspace quarantined)",
            )

        monitor_task = asyncio.create_task(
            self._monitor(job_id, root, popen, ident, collector_proc)
        )
        self._monitor_tasks[job_id] = monitor_task
        return {
            "job_id": job_id,
            "state": "running",
            "created": True,
            "replayed": False,
            "collector_pid": collector_pid,
        }

    async def _submit_guardian(
        self,
        *,
        job_id: str,
        root: Path,
        cmd: list[str],
        execution_timeout: float,
        env: dict[str, str],
        stdin_bytes: bytes | None,
        prep: dict,
        collector_proc: subprocess.Popen,
        collector_pid: int,
        collector_start: str,
        write_fd: int,
        refuse_before_spawn,
    ) -> dict:
        try:
            execution_evidence.write_expectation(
                self.config.state_dir,
                job_id=job_id,
                launch_tag=prep["launch_tag"],
                launch_generation=prep["launch_generation"],
                worker_argv=cmd,
            )
        except (OSError, execution_evidence.EvidenceError) as exc:
            self._persist_transition(
                job_id,
                "unknown",
                "",
                False,
                f"failed to persist guardian launch expectation: {exc}; worker not launched",
                collector_pid=collector_pid,
                collector_start=collector_start,
                collector_state="ready",
            )
            await refuse_before_spawn(
                "evidence_unavailable",
                f"failed to persist launch expectation for {job_id}: {exc};"
                " worker not launched (workspace quarantined)",
            )

        g_config = guardian.Config(
            state_dir=self.config.state_dir,
            job_id=job_id,
            launch_tag=prep["launch_tag"],
            launch_generation=prep["launch_generation"],
            worker_log=None,
            worker_argv=tuple(cmd),
            execution_timeout=execution_timeout,
            startup_timeout=self.config.guardian_startup_timeout,
        )
        try:
            popen = guardian.spawn(
                g_config,
                worker_stdout=write_fd,
                cwd=root,
                stdin=subprocess.PIPE if stdin_bytes is not None else subprocess.DEVNULL,
                env=env,
            )
        except (OSError, ValueError) as exc:
            if self._persist_transition(
                job_id,
                "failed",
                "",
                False,
                f"execution guardian failed to start: {exc}",
                collector_pid=collector_pid,
                collector_start=collector_start,
                collector_state="ready",
            ):
                self._release(root, job_id)
            raise ProtocolError("spawn_failed", f"execution guardian could not be started: {exc}") from exc
        finally:
            os.close(write_fd)

        if stdin_bytes is not None and popen.stdin is not None:
            self._stdin_tasks[job_id] = asyncio.create_task(
                self._deliver_stdin(job_id, popen.stdin, stdin_bytes)
            )

        if (not self.journal_healthy) or (job_id in self.unpersisted_jobs):
            self.unpersisted_jobs.add(job_id)
            await self._reap_or_track(job_id, popen)
            raise ProtocolError(
                "journal_unavailable",
                f"journal became unhealthy during guardian launch; worker {job_id}"
                " termination unverified and its launch state is unknown (workspace quarantined)",
            )

        if not self._persist_transition(
            job_id,
            "running",
            "",
            False,
            "launched via execution guardian; expectation recorded before spawn",
            collector_pid=collector_pid,
            collector_start=collector_start,
            collector_state="ready",
        ):
            await self._reap_or_track(job_id, popen)
            raise ProtocolError(
                "journal_unavailable",
                f"journal write failed after guardian launch; worker {job_id}"
                " termination unverified and its launch state is unknown (workspace quarantined)",
            )

        monitor_task = asyncio.create_task(
            self._monitor_guardian(job_id, root, popen, collector_proc)
        )
        self._monitor_tasks[job_id] = monitor_task
        return {
            "job_id": job_id,
            "state": "running",
            "created": True,
            "replayed": False,
            "collector_pid": collector_pid,
            "guardian_pid": popen.pid,
        }

    async def _await_exit_and_collector(
        self,
        job_id: str,
        popen: subprocess.Popen,
        collector_proc: subprocess.Popen,
        *,
        subject: str,
    ) -> tuple[str, int, dict | None, str | None] | None:
        collector_death_handled = False
        while True:
            exit_code = popen.poll()
            if exit_code is not None:
                break
            if not collector_death_handled:
                c_exit = collector_proc.poll()
                if c_exit is not None:
                    c_rec = collector.read_collector_record(
                        self.output_store.output_dir, job_id, require_confirmed=True
                    )
                    c_status = (c_rec or {}).get("status")
                    try:
                        meta_now = await asyncio.to_thread(self.output_store.metadata, job_id)
                    except OutputStorageError:
                        meta_now = None
                    if (
                        c_exit != collector.EXIT_OK
                        or c_status != "exited_ok"
                        or meta_now is None
                        or not meta_now["finalized"]
                    ):
                        collector_death_handled = True
                        self.output_healthy = False
                        self._output_failures.add(job_id)
                        current = self.store.get(job_id)
                        if current is None or current["state"] not in UNRESOLVED_STATES:
                            self._persist_transition(
                                job_id,
                                "unknown",
                                "",
                                False,
                                f"output collector died unexpectedly (code {c_exit}) while"
                                f" {subject} was active; output incomplete and workspace quarantined",
                                collector_state=(
                                    c_status
                                    if c_status in ("storage_failed", "failed")
                                    else "dead"
                                ),
                            )
            await asyncio.sleep(0.02)

        collector_deadline = time.monotonic() + 2.0
        while collector_proc.poll() is None and time.monotonic() < collector_deadline:
            await asyncio.sleep(0.02)

        if _group_exists(popen.pid):
            # Nonblocking: a short-lived descendant may still be draining inside
            # the group.  Hand the group to the periodic recovery loop, which
            # rechecks it until the drain deadline and keeps quarantine if any
            # descendant remains afterwards.
            return "drain_pending", exit_code, None, None

        if collector_proc.poll() is None:
            current = self.store.get(job_id)
            if current is None or current["state"] not in UNRESOLVED_STATES:
                self._persist_transition(
                    job_id,
                    "unknown",
                    "",
                    False,
                    f"{subject} exited while output collector had not yet observed EOF;"
                    " output not finalized and workspace quarantined",
                    exit_code=exit_code,
                )
            return None

        c_rec = collector.read_collector_record(self.output_store.output_dir, job_id)
        c_status = (c_rec or {}).get("status")
        try:
            meta = await asyncio.to_thread(self.output_store.metadata, job_id)
        except OutputStorageError:
            meta = None

        if (
            collector_proc.returncode != collector.EXIT_OK
            or (c_status is not None and c_status != "exited_ok")
            or meta is None
            or not meta["finalized"]
        ):
            self.output_healthy = False
            self._output_failures.add(job_id)
            current = self.store.get(job_id)
            if current is None or current["state"] not in UNRESOLVED_STATES:
                self._persist_transition(
                    job_id,
                    "unknown",
                    "",
                    False,
                    f"output collector failed or output incomplete ({c_status or collector_proc.returncode});"
                    " worker outcome unconfirmed",
                    exit_code=exit_code,
                    collector_state=c_status or "failed",
                )
            return None
        return "ready", exit_code, meta, c_status

    async def _monitor_guardian(
        self,
        job_id: str,
        root: Path,
        popen: subprocess.Popen,
        collector_proc: subprocess.Popen,
    ) -> None:
        try:
            awaited = await self._await_exit_and_collector(
                job_id, popen, collector_proc, subject="guardian"
            )
            if awaited is None:
                return
            kind, _guardian_exit, meta, _c_status = awaited
            if kind == "drain_pending":
                self._defer_guardian_drain(job_id, root)
                return

            ev = await asyncio.to_thread(
                execution_evidence.inspect, self.config.state_dir, job_id
            )
            if not ev.resolved or (
                ev.outcome == execution_evidence.SUCCEEDED and not ev.execution_confirmed
            ):
                current = self.store.get(job_id)
                if current is None or current["state"] not in UNRESOLVED_STATES:
                    self._persist_transition(
                        job_id,
                        "unknown",
                        "",
                        bool(meta["truncated"]),
                        f"guardian execution evidence insufficient ({ev.outcome}): {ev.detail};"
                        " workspace quarantined, not replayed",
                        collector_state="exited_ok",
                    )
                return

            current = self.store.get(job_id)
            if current is not None and current["state"] in UNRESOLVED_STATES:
                return

            if ev.outcome in (
                execution_evidence.SUCCEEDED,
                execution_evidence.FAILED,
                execution_evidence.SIGNALLED,
            ):
                exit_rec = ev.record(execution_evidence.EXIT)
                worker_ident = (exit_rec.payload or {}).get("worker") if exit_rec.ok else None
                worker_pid = worker_ident.get("pid") if isinstance(worker_ident, dict) else None
                if not isinstance(worker_pid, int) or isinstance(worker_pid, bool) or worker_pid <= 0:
                    self._persist_transition(
                        job_id,
                        "unknown",
                        "",
                        bool(meta["truncated"]),
                        "worker process group could not be identified from execution evidence;"
                        " workspace quarantined, not replayed",
                        collector_state="exited_ok",
                    )
                    return
                drain = self._drain_state(job_id, "worker", worker_pid)
                if drain == "pending":
                    self._defer_guardian_drain(job_id, root)
                    return
                if drain == "expired":
                    exit_code = (
                        ev.termination.get("exit_code")
                        if isinstance(ev.termination, dict)
                        else None
                    )
                    self._persist_transition(
                        job_id,
                        "orphaned",
                        "",
                        bool(meta["truncated"]),
                        f"worker exited ({ev.outcome}) while descendants remain active in its"
                        f" process group {worker_pid}; workspace quarantined, not replayed",
                        exit_code=exit_code,
                        collector_state="exited_ok",
                    )
                    return

            if ev.outcome == execution_evidence.SUCCEEDED:
                state = "succeeded"
                exit_code = (
                    ev.termination.get("exit_code")
                    if isinstance(ev.termination, dict)
                    else 0
                )
                reason = (
                    f"execution evidence confirmed worker success ({ev.detail});"
                    " output is an unverified worker report"
                )
            else:
                state = "failed"
                exit_code = (
                    ev.termination.get("exit_code")
                    if isinstance(ev.termination, dict)
                    else None
                )
                reason = (
                    f"execution evidence recorded {ev.outcome} ({ev.detail});"
                    " output is an unverified worker report"
                )

            if not self._persist_transition(
                job_id,
                state,
                "",
                bool(meta["truncated"]),
                reason,
                exit_code=exit_code,
                collector_state="exited_ok",
            ):
                return
            self._release(root, job_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            self._persist_transition(
                job_id,
                "unknown",
                "",
                False,
                "supervisor failed while monitoring guardian",
            )
        finally:
            self._monitor_tasks.pop(job_id, None)

    async def _monitor(
        self,
        job_id: str,
        root: Path,
        popen: subprocess.Popen,
        ident: identity.ProcessIdentity,
        collector_proc: subprocess.Popen,
    ) -> None:
        try:
            awaited = await self._await_exit_and_collector(
                job_id, popen, collector_proc, subject="worker"
            )
            if awaited is None:
                return
            kind, exit_code, meta, _c_status = awaited
            if kind == "drain_pending":
                self._defer_legacy_drain(job_id, root, popen.pid, collector_proc, exit_code)
                return

            current = self.store.get(job_id)
            if current is not None and current["state"] in UNRESOLVED_STATES:
                return

            state = "succeeded" if exit_code == 0 else "failed"
            reason = (
                f"worker exited with code {exit_code};"
                " output is an unverified worker report"
            )
            truncated = bool(meta["truncated"])
            if not self._persist_transition(
                job_id,
                state,
                "",
                truncated,
                reason,
                exit_code=exit_code,
                collector_state="exited_ok",
            ):
                return
            self._release(root, job_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            self._persist_transition(
                job_id,
                "unknown",
                "",
                False,
                "supervisor failed while monitoring worker",
            )
        finally:
            self._monitor_tasks.pop(job_id, None)

    async def _wait(self, args: dict) -> dict:
        job_id = require_str(args, "job_id")
        timeout_seconds = require_float(
            args, "timeout_seconds", default=30.0, min_value=0.05, max_value=300.0
        )
        deadline = time.monotonic() + timeout_seconds
        while True:
            row = self.store.get(job_id)
            if row is None or row["forgotten"]:
                raise ProtocolError("unknown_job", "unknown job or invalid request")
            effective_state, _, _ = self._effective_job_state(row)
            if effective_state not in ("queued", "running"):
                break
            task = self._monitor_tasks.get(job_id)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            if task is not None and not task.done():
                try:
                    await asyncio.wait_for(asyncio.shield(task), timeout=remaining)
                except asyncio.TimeoutError:
                    break
            else:
                await asyncio.sleep(min(0.02, remaining))
        return self._result({"job_id": job_id})

    def _acknowledge(self, args: dict) -> dict:
        job_id = require_str(args, "job_id")
        if not self.journal_healthy:
            raise ProtocolError("journal_unavailable", "journal is unhealthy; refusing acknowledgement")
        row = self.store.get(job_id)
        if row is None:
            raise ProtocolError("unknown_job", "unknown job or invalid request")
        effective_state, state_persisted, _ = self._effective_job_state(row)
        if not state_persisted or effective_state not in ("succeeded", "failed", "reconciled"):
            raise ProtocolError("unresolved_job", "cannot acknowledge an active or unresolved job")
        if row["forgotten"]:
            try:
                released = self._release_for_job(
                    row,
                    audit_evidence="idempotent acknowledgement retry",
                    audit_reason="resuming interrupted workspace ownership release after durable acknowledgement",
                )
            except (OSError, sqlite3.Error) as exc:
                self.journal_healthy = False
                raise ProtocolError("journal_unavailable", f"recovery audit write failed: {exc}") from exc
            except WorkspaceLockError as exc:
                raise ProtocolError("workspace_unavailable", f"workspace ownership release failed: {exc}") from exc
            return {
                "job_id": job_id,
                "acknowledged": True,
                "already_acknowledged": True,
                "forgotten": True,
                "ownership_released": released,
                "state": effective_state,
                "acknowledged_at": row["acknowledged_at"] if "acknowledged_at" in row else None,
            }
        try:
            ack = self.store.acknowledge(job_id)
        except (OSError, sqlite3.Error) as exc:
            self.journal_healthy = False
            raise ProtocolError("journal_unavailable", f"journal write failed: {exc}") from exc
        try:
            released = self._release_for_job(row) if not ack["already_acknowledged"] else False
        except WorkspaceLockError as exc:
            raise ProtocolError(
                "workspace_unavailable",
                f"workspace ownership release failed after acknowledgement: {exc}",
            ) from exc
        return {
            "job_id": job_id,
            "acknowledged": True,
            "already_acknowledged": ack["already_acknowledged"],
            "forgotten": True,
            "ownership_released": released,
            "state": effective_state,
            "acknowledged_at": ack["acknowledged_at"],
        }

    def _result(self, args: dict) -> dict:
        job_id = require_str(args, "job_id")
        forget = require_bool(args, "forget", default=False)
        offset = require_int(args, "offset", default=0, min_value=0)
        limit = require_optional_int(
            args, "limit", min_value=1, max_value=self.config.max_read_bytes
        )
        row = self.store.get(job_id)
        if row is None or row["forgotten"]:
            raise ProtocolError("unknown_job", "unknown job or invalid request")
        if forget and not self.journal_healthy:
            raise ProtocolError("journal_unavailable", "journal is unhealthy; refusing forget")
        if forget and (
            row["job_id"] in self.unpersisted_jobs
            or row["state"] not in ("succeeded", "failed", "reconciled")
        ):
            raise ProtocolError("unresolved_job", "cannot forget an active or unresolved job")
        try:
            validate_job_id(job_id)
        except OutputValidationError as exc:
            raise ProtocolError("bad_request", str(exc)) from exc
        storage_read_failed = False
        has_file = False
        has_meta = False
        try:
            has_file = self.output_store.exists(job_id)
            has_meta = self.output_store._meta_path(job_id).exists()
        except (OutputStorageError, OutputValidationError) as exc:
            self.output_healthy = False
            self._output_failures.add(job_id)
            storage_read_failed = True
            if offset > 0 or limit is not None:
                raise ProtocolError("storage_unavailable", str(exc)) from exc

        if not storage_read_failed and (has_file or has_meta or offset > 0 or limit is not None):
            try:
                chunk = self.output_store.read(job_id, offset=offset, limit=limit)
                output_text = chunk.text
                next_offset = chunk.next_offset
                total_bytes = chunk.total_bytes
                has_more = chunk.has_more
                truncated = bool(row["truncated"]) or chunk.truncated
                dropped_bytes = chunk.dropped_bytes
                invalid_utf8_bytes = chunk.invalid_utf8_bytes
                finalized = chunk.finalized
            except OutputValidationError as exc:
                raise ProtocolError("bad_request", str(exc)) from exc
            except OutputStorageError as exc:
                self.output_healthy = False
                self._output_failures.add(job_id)
                if offset > 0 or limit is not None:
                    raise ProtocolError("storage_unavailable", str(exc)) from exc
                output_text = row["output"]
                total_bytes = len(output_text.encode("utf-8"))
                next_offset = total_bytes
                has_more = False
                truncated = bool(row["truncated"])
                dropped_bytes = 0
                invalid_utf8_bytes = 0
                finalized = False
        else:
            output_text = row["output"]
            total_bytes = len(output_text.encode("utf-8"))
            next_offset = total_bytes
            has_more = False
            truncated = bool(row["truncated"])
            dropped_bytes = 0
            invalid_utf8_bytes = 0
            finalized = False

        if forget and storage_read_failed:
            raise ProtocolError(
                "storage_unavailable",
                "cannot forget job when output retrieval failed",
            )
        if forget and (offset > 0 or has_more):
            raise ProtocolError(
                "incomplete_read",
                "cannot forget job through partial or incomplete output retrieval",
            )

        verdict, ident = self._launch_evidence(row, live=True)
        if verdict.ok and ident is not None:
            if not ident.is_running():
                worker_alive: bool | str = False
                identity_verified = True
            else:
                observed_token = identity.start_token(ident.pid)
                if observed_token is None:
                    worker_alive = "unknown"
                    identity_verified = False
                elif observed_token != ident.start_token:
                    worker_alive = False
                    identity_verified = True
                elif identity.environment_tag(ident.pid) == ident.tag:
                    worker_alive = True
                    identity_verified = True
                else:
                    worker_alive = "unknown"
                    identity_verified = False
        else:
            worker_alive = "unknown"
            identity_verified = False

        if row["exit_code"] is None:
            pre_exec_refusal: bool | str = "unknown"
        elif verdict.ok:
            pre_exec_refusal = False
        else:
            pre_exec_refusal = "unknown"

        historical_state = row["receipt_state"]
        effective_state, state_persisted, last_durable_state = self._effective_job_state(row)
        c_rec = collector.read_collector_record(
            self.output_store.output_dir, job_id, require_confirmed=True
        )
        historical_collector_state = (
            c_rec.get("status") if c_rec is not None else None
        ) or row["collector_state"]
        c_pid = row["collector_pid"] if row["collector_pid"] is not None else (
            c_rec.get("collector_pid") if c_rec is not None else None
        )
        c_start = row["collector_start"] if row["collector_start"] is not None else (
            c_rec.get("collector_start_token") if c_rec is not None else None
        )
        if c_pid is None or not c_start:
            collector_alive: bool | str = (
                False
                if historical_collector_state in ("spawn_failed", "failed", "exited_ok", "storage_failed", "dead")
                else "unknown"
            )
        elif not identity.ProcessIdentity(c_pid, c_start).is_running():
            collector_alive = False
        else:
            observed_c_token = identity.start_token(c_pid)
            if observed_c_token is None:
                collector_alive = "unknown"
            elif observed_c_token != c_start:
                collector_alive = False
            else:
                collector_alive = True
        collector_ready = bool(historical_collector_state == "ready" and collector_alive is True)
        if historical_collector_state == "ready" and collector_alive is False:
            current_collector_state = "dead"
        else:
            current_collector_state = historical_collector_state
        output_incomplete = (
            (job_id in self._output_failures)
            or (current_collector_state in ("storage_failed", "failed", "spawn_failed", "dead"))
            or (historical_collector_state == "ready" and collector_alive is False)
        )
        try:
            expected_domain = row["workspace_lock_domain"] if "workspace_lock_domain" in row.keys() else None
            quarantined = row["job_id"] in self._holders(
                Path(row["root"]),
                expected_lock_domain=expected_domain if (Path(row["root"]) / ".git").exists() else None,
            )
        except WorkspaceLockError:
            quarantined = True

        payload = {
            "job_id": row["job_id"],
            "worker": row["worker"],
            "workspace": row["workspace"],
            "state": effective_state,
            "last_durable_state": last_durable_state,
            "output": output_text,
            "output_chunk": output_text,
            "offset": offset,
            "next_offset": next_offset,
            "total_bytes": total_bytes,
            "has_more": has_more,
            "truncated": truncated,
            "dropped_bytes": dropped_bytes,
            "invalid_utf8_bytes": invalid_utf8_bytes,
            "finalized": finalized,
            "output_incomplete": output_incomplete,
            "quarantined": quarantined,
            "reconciliation": self.store.reconciliation(job_id),
            "history": self.store.history(job_id),
            "worker_alive": worker_alive,
            "identity_verified": identity_verified,
            "collector": {
                "pid": c_pid,
                "start_token": c_start,
                "state": current_collector_state,
                "historical_state": historical_collector_state,
                "alive": collector_alive,
                "ready": collector_ready,
            },
            "launch_receipt": {
                "state": verdict.state,
                "durable": verdict.state in receipt.CONFIRMED,
                "proves_identity": verdict.ok,
                "proves_execve": False,
                "launch_generation": row["launch_generation"],
            },
            "historical_receipt": {
                "state": historical_state,
                "durable": historical_state in receipt.CONFIRMED if historical_state is not None else False,
            },
            "execution_evidence": {
                "exit_code": row["exit_code"],
                "pre_exec_refusal": pre_exec_refusal,
            },
            "verified": False,
            "state_persisted": state_persisted,
            "journal_healthy": self.journal_healthy,
            "output_healthy": self.output_healthy and not output_incomplete,
            "degraded": (
                (not self.journal_healthy)
                or (not self.output_healthy)
                or output_incomplete
                or (not state_persisted)
            ),
            "supervisor_generation": self.generation,
        }
        if forget:
            try:
                ack = self.store.acknowledge(job_id)
            except (OSError, sqlite3.Error) as exc:
                self.journal_healthy = False
                raise ProtocolError("journal_unavailable", f"journal write failed: {exc}") from exc
            try:
                if not ack["already_acknowledged"]:
                    self._release_for_job(row)
            except WorkspaceLockError as exc:
                raise ProtocolError(
                    "workspace_unavailable",
                    f"workspace ownership release failed after acknowledgement: {exc}",
                ) from exc
            payload["acknowledged"] = True
            payload["acknowledged_at"] = ack["acknowledged_at"]
            payload["quarantined"] = False
        return payload


def cmd_run(config_path: Path) -> int:
    config = load_config(config_path)
    try:
        supervisor = Supervisor(config)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    try:
        asyncio.run(supervisor.serve())
    except KeyboardInterrupt:
        pass
    finally:
        supervisor.close()
    return 0


def cmd_stop(config_path: Path) -> int:
    from .client import SupervisorClient, SupervisorUnavailable

    config = load_config(config_path)
    try:
        print(json.dumps(SupervisorClient(config.socket_path, config.state_dir).stop()))
        return 0
    except (SupervisorUnavailable, ProtocolError) as exc:
        print(f"not running: {exc}", file=sys.stderr)
        return 1


def cmd_status(config_path: Path) -> int:
    from .client import SupervisorClient, SupervisorUnavailable

    config = load_config(config_path)
    try:
        print(json.dumps(SupervisorClient(config.socket_path, config.state_dir).ping()))
        return 0
    except (SupervisorUnavailable, ProtocolError) as exc:
        print(f"unreachable: {exc}", file=sys.stderr)
        return 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("run", "stop", "status"):
        child = sub.add_parser(name)
        child.add_argument("--config", type=Path, required=True)
    args = parser.parse_args(argv)
    return {"run": cmd_run, "stop": cmd_stop, "status": cmd_status}[args.command](args.config)


if __name__ == "__main__":
    raise SystemExit(main())
