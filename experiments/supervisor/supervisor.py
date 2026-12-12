"""Persistent local worker supervisor (research prototype, P1).

Lifetime model:

* The supervisor is a single long-lived process per state directory.  It owns
  the journal (``flock``), the Unix socket, the client token and the heartbeat.
* Workers are started in their own POSIX session with stdout/stderr redirected
  to a per-job log file, so they outlive both the MCP client that submitted
  them and the supervisor itself.
* Clients are stateless: connect, one JSON line, one JSON response, disconnect.
  Any number of them may talk to the same supervisor at the same time.

Nothing here is imported by the ``switchyard`` package and no production
dispatch, job storage or reconciliation code is touched.
"""
from __future__ import annotations

import argparse
import asyncio
from dataclasses import dataclass
import hmac
import os
from pathlib import Path
import secrets
import signal
import socket
import sqlite3
import struct
import subprocess
import sys
import time
import tomllib
import uuid

from . import identity, receipt
from .journal import Journal, JournalError, Heartbeat, TERMINAL, UNRESOLVED
from .protocol import (
    MAX_PROMPT_BYTES, ProtocolError, decode_request, encode_error, encode_ok,
    require_bool, require_float, require_int, require_str,
)
from .runtime import (
    WorkerSpec, build_argv, group_exists, log_size, spawn, terminate_group,
)

MAX_CHUNK = 65_536
MAX_WAIT = 30.0
#: Upper bound for reaping a child that has already been signalled.
TERMINATION_WAIT = 5.0
#: Upper bound for the child to publish its launch receipt.  The receipt is
#: written by a fresh Python process, so this covers interpreter start-up plus a
#: loaded machine, not slow work.
RECEIPT_WAIT = 5.0
SOCKET_PATH_LIMIT = 100  # macOS sun_path is 104 bytes including NUL


# --------------------------------------------------------------------------
# configuration
# --------------------------------------------------------------------------
@dataclass(frozen=True)
class Config:
    state_dir: Path
    socket_path: Path
    workers: dict[str, WorkerSpec]
    workspaces: dict[str, Path]
    max_jobs: int
    heartbeat_interval: float
    default_timeout: float


def load_config(path: Path) -> Config:
    with Path(path).open("rb") as stream:
        data = tomllib.load(stream)
    allowed = {"supervisor", "workers", "workspaces"}
    if set(data) - allowed:
        raise ValueError(f"unexpected config keys: {sorted(set(data) - allowed)}")
    supervisor = data.get("supervisor", {})
    if not isinstance(supervisor, dict) or "state_dir" not in supervisor:
        raise ValueError("[supervisor] state_dir is required")
    state_dir = Path(supervisor["state_dir"])
    if not state_dir.is_absolute():
        raise ValueError("state_dir must be absolute")
    socket_path = Path(supervisor.get("socket", state_dir / "supervisor.sock"))
    if not socket_path.is_absolute():
        raise ValueError("socket must be absolute")
    if len(str(socket_path).encode()) > SOCKET_PATH_LIMIT:
        raise ValueError(
            f"socket path exceeds {SOCKET_PATH_LIMIT} bytes; choose a shorter state_dir"
        )
    workspaces: dict[str, Path] = {}
    for name, value in data.get("workspaces", {}).items():
        if not isinstance(name, str) or not name or not isinstance(value, str):
            raise ValueError("workspace aliases must map to absolute paths")
        root = Path(value)
        if not root.is_absolute():
            raise ValueError("workspace paths must be absolute")
        resolved = root.resolve(strict=True)
        if not resolved.is_dir() or not (resolved / ".git").exists():
            raise ValueError(f"workspace {name!r} is not an existing Git checkout")
        workspaces[name] = resolved
    if not workspaces:
        raise ValueError("at least one workspace must be configured")
    workers: dict[str, WorkerSpec] = {}
    for entry in data.get("workers", []):
        if not isinstance(entry, dict):
            raise ValueError("each [[workers]] entry must be a table")
        name = entry.get("name")
        argv = entry.get("argv")
        timeout = entry.get("timeout", 60.0)
        if not isinstance(name, str) or not name or name in workers:
            raise ValueError("worker names must be unique nonempty strings")
        if (not isinstance(argv, list) or not argv
                or not all(isinstance(item, str) and item for item in argv)):
            raise ValueError(f"worker {name!r} needs a nonempty argv list of strings")
        build_argv(WorkerSpec(name, tuple(argv), 1.0), "probe")  # placeholder check
        if type(timeout) not in (int, float) or timeout <= 0:
            raise ValueError(f"worker {name!r} timeout must be positive")
        workers[name] = WorkerSpec(name, tuple(argv), float(timeout))
    if not workers:
        raise ValueError("at least one worker must be configured")
    max_jobs = supervisor.get("max_jobs", 128)
    heartbeat_interval = supervisor.get("heartbeat_interval", 0.25)
    if type(max_jobs) is not int or max_jobs <= 0:
        raise ValueError("max_jobs must be a positive integer")
    if type(heartbeat_interval) not in (int, float) or not 0.05 <= heartbeat_interval <= 60:
        raise ValueError("heartbeat_interval must be between 0.05 and 60 seconds")
    return Config(
        state_dir=state_dir.resolve(),
        socket_path=socket_path,
        workers=workers,
        workspaces=workspaces,
        max_jobs=max_jobs,
        heartbeat_interval=float(heartbeat_interval),
        default_timeout=float(supervisor.get("default_timeout", 300.0)),
    )


def peer_uid(sock: socket.socket) -> int | None:
    """Kernel-verified uid of the process on the other end of the socket."""
    if sys.platform == "darwin":
        try:
            raw = sock.getsockopt(0, 0x001, 84)  # SOL_LOCAL, LOCAL_PEERCRED
            return struct.unpack("=Ii", raw[:8])[1]
        except OSError:
            return None
    if sys.platform.startswith("linux"):
        try:
            pid, uid, _gid = struct.unpack("3i", sock.getsockopt(socket.SOL_SOCKET, 17, 12))
            return uid
        except OSError:
            return None
    return None


# --------------------------------------------------------------------------
# supervisor
# --------------------------------------------------------------------------
class Supervisor:
    def __init__(self, config: Config):
        self.config = config
        self.generation = uuid.uuid4().hex
        self.start_token = identity.start_token(os.getpid())
        if self.start_token is None:
            raise JournalError("cannot determine this supervisor's own process identity")
        self.journal = Journal(config.state_dir)
        self.heartbeat = Heartbeat(config.state_dir)
        self.token = secrets.token_hex(32)
        # root -> job ids that still own a reservation.  A set, not a single id:
        # two unresolved jobs from different generations may share a workspace.
        self.reservations: dict[Path, set[str]] = {}
        self.monitors: dict[str, asyncio.Task] = {}
        self.unpersisted_jobs: set[str] = set()
        self.journal_healthy = True
        self.started_monotonic = time.monotonic()
        self.stop_event = asyncio.Event()
        self._heartbeat_task: asyncio.Task | None = None
        self._server: asyncio.AbstractServer | None = None
        self.log_dir = config.state_dir / "logs"

    # -- lifecycle ---------------------------------------------------------
    async def serve(self) -> None:
        self.log_dir.mkdir(parents=True, mode=0o700, exist_ok=True)
        self._write_token()
        self.journal.register_generation(self.generation, os.getpid(), self.start_token)
        await self._recover()
        socket_path = self.config.socket_path
        if socket_path.exists() or socket_path.is_socket():
            socket_path.unlink(missing_ok=True)
        self._server = await asyncio.start_unix_server(
            self._handle, path=str(socket_path), backlog=64
        )
        os.chmod(socket_path, 0o600)
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, self.stop_event.set)
            except NotImplementedError:  # pragma: no cover - non-POSIX event loops
                pass
        self._heartbeat_task = asyncio.create_task(self._beat())
        print(f"supervisor {self.generation} listening on {socket_path}", flush=True)
        try:
            await self.stop_event.wait()
        finally:
            await self._shutdown()

    async def _shutdown(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
        for job_id, task in list(self.monitors.items()):
            task.cancel()
        if self.monitors:
            await asyncio.gather(*self.monitors.values(), return_exceptions=True)
        if self._heartbeat_task is not None:
            self._heartbeat_task.cancel()
            try:
                await self._heartbeat_task
            except (asyncio.CancelledError, Exception):
                pass
        self.config.socket_path.unlink(missing_ok=True)
        try:
            self.journal.close_generation(self.generation, "supervisor stopped; workers left running")
        except sqlite3.Error:
            self.journal_healthy = False
        # Written last: the operator CLI refuses journal operations when the last
        # supervisor could not write, so this must report the final health.
        self.heartbeat.write({
            "generation": self.generation, "pid": os.getpid(),
            "start_token": self.start_token, "state": "stopped",
            "journal_healthy": self.journal_healthy,
        })
        self.journal.close()

    def _write_token(self) -> None:
        path = self.config.state_dir / "token"
        fd = os.open(path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as stream:
            stream.write(self.token + "\n")
        os.chmod(path, 0o600)

    async def _beat(self) -> None:
        interval = self.config.heartbeat_interval
        while True:
            self.heartbeat.write({
                "generation": self.generation,
                "pid": os.getpid(),
                "start_token": self.start_token,
                "state": "running",
                "jobs_active": sum(
                    1 for job_id in self.monitors
                ),
                "uptime_seconds": round(time.monotonic() - self.started_monotonic, 3),
                "journal_healthy": self.journal_healthy,
            })
            await asyncio.sleep(interval)

    # -- workspace reservations --------------------------------------------
    def _reserve(self, root: Path, job_id: str) -> None:
        self.reservations.setdefault(root, set()).add(job_id)

    def _release(self, root: Path, job_id: str) -> None:
        """Drop exactly this job's claim; another owner keeps the workspace."""
        owners = self.reservations.get(root)
        if owners is None:
            return
        owners.discard(job_id)
        if not owners:
            self.reservations.pop(root, None)

    def _holders(self, root: Path) -> frozenset[str]:
        return frozenset(self.reservations.get(root, ()))

    # -- recovery ----------------------------------------------------------
    async def _recover(self) -> None:
        """Never replay.  Adopt only what identity verification proves.

        Rules:
        * every row is judged against the launch tag and the *original* launch
          generation persisted with the queued job before the spawn.  A row
          that has no such expectations (a journal from before P1.4b) or whose
          receipt disagrees with them is unverifiable: ``unknown``, even if the
          referenced process is genuinely alive.
        * ``queued`` at startup: the crash may have happened between journal
          create and launch, or after launch but before the identity commit.
          Only a receipt that agrees with those expectations, whose writer
          confirmed it is on disk, and still matches the live process separates
          them; otherwise the job becomes ``unknown``.
        * ``running`` with a verified identity and a corroborating receipt: the
          same worker is still alive -> adopt (keep monitoring, keep the
          workspace quarantined).
        * ``running`` without that corroboration: ``unknown``, workspace
          quarantined, output preserved.  No new worker is started.
        * ``unknown``/``interrupted``/``orphaned`` from an earlier generation:
          already unresolved, so only the reservation is rebuilt.  Quarantine
          must survive every restart, not just the first one after the crash
          that produced it, and an interrupted or orphaned job is never released
          without operator reconciliation.

        Reservations are reconstructed from the journal, never from in-memory
        state, and each one stays bound to the job id that owns it.
        """
        for row in self.journal.reservations():
            job_id = row["job_id"]
            root = Path(row["root"])
            # Reserve before anything else can fail: an unresolved workspace is
            # never silently freed by a recovery error.
            self._reserve(root, job_id)
            state = row["state"]
            if state in UNRESOLVED:
                # Settled but unproven.  No transition, no signal, no replay;
                # only an operator reconciliation releases the reservation.
                continue
            if state == "queued":
                self._recover_queued(row)
                continue
            verdict, ident = self._launch_evidence(row)
            verified = ident is not None and ident.verify()
            corroborated = verified and receipt.matches(
                verdict, pid=ident.pid, start_token=ident.start_token, tag=ident.tag
            )
            if corroborated:
                if not self._recover_transition(
                    job_id, "running",
                    "adopted after supervisor restart; worker identity verified and"
                    " launch receipt matched",
                    generation=self.generation,
                ):
                    continue  # unrecorded adoption: keep the quarantine, do nothing
                deadline_at = row["deadline_at"] or (
                    time.time() + self.config.default_timeout
                )
                self._track(job_id, asyncio.create_task(
                    self._adopt(job_id, root, ident, deadline_at)
                ))
            else:
                problems = []
                if not verified:
                    problems.append("worker identity unverified")
                if not verdict.ok:
                    problems.append(
                        f"launch receipt rejected ({verdict.state}): {verdict.detail}"
                    )
                elif verified:
                    problems.append(
                        "launch receipt does not describe the running process"
                    )
                self._recover_transition(
                    job_id, "unknown",
                    "; ".join(problems)
                    + "; outcome unknown, not replayed, workspace quarantined",
                    receipt_state=verdict.state,
                    receipt=verdict.receipt.to_json() if verdict.receipt else None,
                )

    def _recover_queued(self, row) -> None:
        """Resolve a launch that never committed its identity, using the receipt.

        The receipt is written by the child before the worker task runs, so it
        is the only durable evidence that separates "the worker is running but
        the supervisor died before committing its identity" (adopt it) from
        "the launch was never recorded" (unresolved).  It only counts when the
        writer confirmed that the file reached the disk, and when it agrees with
        the launch tag and launch generation this job was created with, so a
        receipt can never authenticate itself.
        """
        job_id = row["job_id"]
        root = Path(row["root"])
        # Judged against the tag and generation persisted *before* the spawn, so
        # a receipt cannot authenticate itself.
        verdict, _ = self._launch_evidence(row)
        recorded = verdict.receipt
        evidence = recorded.to_json() if recorded is not None else None
        if verdict.ok:
            ident = identity.ProcessIdentity(
                recorded.pid, recorded.start_token, recorded.tag
            )
            if ident.verify():
                if not self._recover_transition(
                    job_id, "running",
                    "adopted after supervisor restart; launch receipt verified the"
                    " identity recorded before the worker task ran",
                    generation=self.generation, pgid=ident.pid,
                    worker_pid=ident.pid, worker_start=ident.start_token,
                    worker_tag=ident.tag, receipt_state=receipt.OK,
                    receipt=evidence,
                ):
                    return
                deadline_at = row["deadline_at"] or (
                    time.time() + self.config.default_timeout
                )
                self._track(job_id, asyncio.create_task(
                    self._adopt(job_id, root, ident, deadline_at)
                ))
                return
            self._recover_transition(
                job_id, "unknown",
                "launch receipt verified, but the recorded process is no longer"
                " running; exit status unknowable, not replayed",
                receipt_state=receipt.OK, receipt=evidence,
            )
            return
        self._recover_transition(
            job_id, "unknown",
            f"launch receipt rejected ({verdict.state}): {verdict.detail};"
            " launch state ambiguous, not replayed, workspace quarantined",
            receipt_state=verdict.state, receipt=evidence,
        )

    def _receipt_verdict(self, job_id: str, *, tag: str | None = None,
                         generation: str | None = None):
        """Classify this job's receipt, including pid-reuse detection."""
        try:
            path = receipt.path_for(self.config.state_dir, job_id)
        except ValueError as exc:
            return receipt.Verdict(receipt.MISMATCHED, str(exc))
        return receipt.validate(
            path, job_id=job_id, tag=tag, generation=generation, live=True
        )

    def _launch_evidence(
        self, row
    ) -> tuple[receipt.Verdict, identity.ProcessIdentity | None]:
        """The receipt verdict and the recorded identity, judged against the journal.

        The launch tag and the original launch generation are the authority,
        because they were persisted before the spawn.  A record that has no
        such expectations (a journal written before P1.4b) cannot be compared to
        anything, and one whose recorded worker tag contradicts the launch it
        ordered is self-contradictory: both are refused rather than adopted,
        even when the referenced process is genuinely alive.
        """
        tag, generation = row["launch_tag"], row["launch_generation"]
        if not tag or not generation:
            return receipt.Verdict(
                receipt.MISMATCHED,
                "this record predates a persisted launch identity (launch tag and"
                " launch generation), so its launch cannot be verified",
            ), None
        verdict = self._receipt_verdict(row["job_id"], tag=tag, generation=generation)
        ident = identity.identity_from_row(
            row["worker_pid"], row["worker_start"], row["worker_tag"]
        )
        if ident is not None and ident.tag != tag:
            return receipt.Verdict(
                receipt.MISMATCHED,
                "the recorded worker tag differs from the launch tag this job"
                " ordered",
            ), None
        return verdict, ident

    def _recover_transition(self, job_id, state, reason, **extra) -> bool:
        """Persist a recovery transition; False when the journal cannot record it.

        A failed write leaves the reservation in place: an unrecorded transition
        is not evidence that anything was adopted or completed.
        """
        try:
            self.journal.transition(job_id, state, reason=reason, **extra)
        except sqlite3.Error:
            self.journal_healthy = False
            self.unpersisted_jobs.add(job_id)
            return False
        return True

    async def _adopt(self, job_id: str, root: Path, ident, deadline_at: float) -> None:
        """Watch a worker we did not start.  Exit status is unknowable (no waitpid)."""
        while True:
            await asyncio.sleep(0.2)
            if time.time() > deadline_at:
                gone = await asyncio.to_thread(
                    terminate_group, ident.pid, verify=ident.verify
                )
                self._finish(
                    job_id, root, "unknown",
                    reason="deadline exceeded while adopted; "
                           f"process group terminated={gone}; exit status unverifiable",
                )
                return
            if not ident.verify():
                self._finish(
                    job_id, root, "unknown",
                    reason="adopted worker exited; exit status unverifiable, not replayed",
                )
                return

    def _track(self, job_id: str, task: asyncio.Task) -> None:
        self.monitors[job_id] = task

        def done(_task: asyncio.Task) -> None:
            self.monitors.pop(job_id, None)

        task.add_done_callback(done)

    # -- request handling --------------------------------------------------
    async def _handle(self, reader: asyncio.StreamReader,
                      writer: asyncio.StreamWriter) -> None:
        try:
            raw_socket = writer.get_extra_info("socket")
            uid = peer_uid(raw_socket) if raw_socket is not None else None
            if uid is None or uid != os.getuid():
                raise ProtocolError(
                    "unauthorized",
                    "peer credentials unavailable or peer uid differs from supervisor uid",
                )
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
        except Exception:  # keep the supervisor alive; the client is untrusted
            writer.write(encode_error(
                "internal", "supervisor error; inspect the supervisor log"
            ))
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
                    {"name": spec.name, "timeout": spec.timeout, "available": True}
                    for spec in self.config.workers.values()
                ],
                "workspaces": sorted(self.config.workspaces),
                "execution_boundary": "working directory only; not a sandbox",
                "supervisor_generation": self.generation,
            }
        if op == "submit":
            return await self._submit(args)
        if op == "result":
            return self._result(args)
        if op == "list":
            return self._list()
        if op == "wait":
            return await self._wait(args)
        if op == "stop":
            asyncio.get_running_loop().call_later(0.05, self.stop_event.set)
            return {"generation": self.generation, "stopping": True}
        raise ProtocolError("unknown_op", "unknown operation")

    def _ping(self) -> dict:
        heartbeat = self.heartbeat.read() or {}
        return {
            "supervisor_pid": os.getpid(),
            "supervisor_start_token": self.start_token,
            "supervisor_generation": self.generation,
            "started_at": heartbeat.get("updated_at"),
            "uptime_seconds": round(time.monotonic() - self.started_monotonic, 3),
            "state_dir": str(self.config.state_dir),
            "socket_path": str(self.config.socket_path),
            "heartbeat_interval": self.config.heartbeat_interval,
            "journal_healthy": self.journal_healthy,
            "platform": sys.platform,
        }

    async def _submit(self, args: dict) -> dict:
        worker = require_str(args, "worker")
        workspace = require_str(args, "workspace")
        prompt = require_str(args, "prompt", max_bytes=MAX_PROMPT_BYTES)
        spec = self.config.workers.get(worker)
        if spec is None:
            raise ProtocolError("unknown_worker", "worker is not configured")
        root = self.config.workspaces.get(workspace)
        if root is None:
            raise ProtocolError("unknown_workspace", "workspace is not configured")
        if not self.journal_healthy:
            raise ProtocolError(
                "journal_unavailable",
                "journal write failed earlier; refusing new dispatch until restart",
            )
        if not root.is_dir() or not (root / ".git").exists():
            raise ProtocolError("invalid_workspace", "configured workspace is no longer valid")
        holders = self._holders(root)
        if holders:
            raise ProtocolError(
                "workspace_busy",
                "workspace reserved by unresolved job(s): "
                + ", ".join(sorted(holders)),
            )
        if self.journal.count_live() >= self.config.max_jobs:
            raise ProtocolError("capacity", "job capacity reached; forget terminal results")
        job_id = uuid.uuid4().hex
        log_path = self.log_dir / f"{job_id}.log"
        deadline_at = time.time() + spec.timeout
        argv = build_argv(spec, prompt)
        # The launch identity is decided *before* the row exists, so the queued
        # job and the expectations it will be held to are one transaction.  The
        # original launch generation is kept separate from the current one: it
        # must survive any number of restarts, while ``self.generation`` changes
        # at every start.
        tag = secrets.token_hex(16)
        launch_generation = self.generation
        try:
            self.journal.create(
                job_id=job_id, worker=worker, workspace=workspace, root=root,
                prompt=prompt, argv=argv, log_path=log_path,
                deadline_at=deadline_at, generation=self.generation,
                launch_tag=tag, launch_generation=launch_generation,
            )
        except sqlite3.Error as exc:
            self.journal_healthy = False
            raise ProtocolError("journal_unavailable", f"journal write failed: {exc}") from exc
        self._reserve(root, job_id)
        try:
            receipt_path = receipt.path_for(self.config.state_dir, job_id)
        except ValueError as exc:  # pragma: no cover - job ids are uuid4 hex
            raise ProtocolError("internal", str(exc)) from exc
        # A job id is never reused, so a leftover file at this path is not ours.
        receipt_path.unlink(missing_ok=True)
        environment = {
            **os.environ,
            identity.TAG_ENV: tag,
            "SWITCHYARD_JOB_ID": job_id,
            receipt.PATH_ENV: str(receipt_path),
            receipt.GENERATION_ENV: launch_generation,
        }
        try:
            # The launcher records a durable receipt and only then execs the
            # worker argv, so the launch is evidence before the worker task runs.
            process = await spawn(
                [*receipt.launcher_argv(), *argv],
                root=root, log_path=log_path, env=environment,
            )
        except (OSError, ValueError) as exc:
            self._finish(job_id, root, "failed", reason=f"worker failed to start: {exc}")
            raise ProtocolError("spawn_failed", f"worker could not be started: {exc}") from exc
        # The receipt must exist before the supervisor claims the launch is
        # running; otherwise the crash window is simply moved, not closed.
        verdict = await self._await_receipt(
            receipt_path, job_id=job_id, tag=tag, generation=launch_generation
        )
        if not verdict.ok:
            await self._abandon_launch(job_id, root, process, tag, verdict=verdict)
        ident = identity.capture(process.pid, tag)
        if ident is None or not receipt.matches(
            verdict, pid=ident.pid, start_token=ident.start_token, tag=ident.tag
        ):
            # Without a complete, receipt-backed identity the launch cannot be
            # verified, so we must never signal the process group.  Report
            # uncertainty and keep the workspace quarantined.
            detail = (
                "missing launch tag or start token" if ident is None
                else "the running process is not the process the receipt recorded"
            )
            self._finish(
                job_id, root, "unknown",
                reason=f"worker identity incomplete ({detail}); termination unverified,"
                       " launch not adopted and not replayed",
                receipt_state=(receipt.OK if ident is None else receipt.MISMATCHED),
                receipt_record=verdict.receipt.to_json() if verdict.receipt else None,
            )
            raise ProtocolError(
                "identity_unverified",
                f"worker {job_id} could not be identified; termination unverified"
                " and its launch state is unknown (workspace quarantined)",
            )
        try:
            self.journal.transition(
                job_id, "running", pgid=ident.pid, worker_pid=ident.pid,
                worker_start=ident.start_token,
                worker_tag=ident.tag, generation=self.generation,
                receipt_state=receipt.OK, receipt=verdict.receipt.to_json(),
                reason="launched in a new session; launch receipt recorded before"
                       " the worker task ran; supervisor monitoring",
            )
        except sqlite3.Error as exc:
            # Never advertise a running job that the journal does not contain.
            self.journal_healthy = False
            self.unpersisted_jobs.add(job_id)
            gone = await asyncio.to_thread(
                terminate_group, process.pid, verify=ident.verify, reap=process.poll
            )
            if gone:
                await self._reap(process)
                status = "was terminated"
            else:
                await self._reap_or_track(job_id, process)
                status = "termination could not be established"
            raise ProtocolError(
                "journal_unavailable",
                f"journal write failed after launch: {exc}; worker {job_id}"
                f" {status} and its launch state is unknown (workspace quarantined)",
            ) from exc
        self._track(job_id, asyncio.create_task(
            self._monitor(job_id, root, process, ident, deadline_at)
        ))
        return {"job_id": job_id, "state": "running", "deadline_at": deadline_at}

    async def _reap(self, process) -> None:
        """Bounded wait for an already-signalled child; never block forever."""
        try:
            await asyncio.wait_for(process.wait(), timeout=TERMINATION_WAIT)
        except Exception:
            pass

    async def _reap_when_exited(self, process) -> None:
        """Non-blocking background reaper for a still-alive child; sends no signals."""
        await process.wait()

    async def _reap_or_track(self, job_id: str, process) -> None:
        """Reap an exited child now, or track a non-blocking reaper until it exits."""
        if process.poll() is not None:
            await self._reap(process)
            return
        self._track(job_id, asyncio.create_task(self._reap_when_exited(process)))

    async def _await_receipt(self, path: Path, *, job_id: str, tag: str,
                            generation: str):
        """Wait a bounded time for the child's *confirmed* receipt.

        The receipt is renamed into place atomically, so a partially written
        file never becomes visible; visibility alone is not durability, though.
        A receipt whose writer has not yet confirmed that its directory entry
        reached the disk is not an answer either - it may still be revoked - so
        both ``missing`` and ``unconfirmed`` are retried until the deadline.  It
        is compared against the tag and launch generation persisted before the
        spawn.
        """
        deadline = time.monotonic() + RECEIPT_WAIT
        while True:
            verdict = receipt.validate(
                path, job_id=job_id, tag=tag, generation=generation
            )
            transient = verdict.state in (receipt.MISSING, receipt.UNCONFIRMED)
            if not transient or time.monotonic() >= deadline:
                return verdict
            await asyncio.sleep(0.005)

    async def _abandon_launch(self, job_id: str, root: Path, process, tag: str,
                              *, verdict) -> None:
        """Refuse a launch whose receipt is unusable, without watching it blindly.

        The launch is never adopted and never replayed.  The group is signalled
        only if the *live* process still proves it is ours (pid + start token +
        launch tag); otherwise it is left alone, because a signal without
        verified identity could hit an unrelated process.
        """
        ident = identity.capture(process.pid, tag)
        if ident is not None and ident.verify():
            gone = await asyncio.to_thread(
                terminate_group, process.pid, verify=ident.verify, reap=process.poll
            )
            if gone:
                await self._reap(process)
                status = "the launched group was terminated after a verified identity check"
            else:
                await self._reap_or_track(job_id, process)
                status = "termination of the launched group could not be established"
        elif process.poll() is not None:
            await self._reap(process)
            status = f"the launched process had already exited with code {process.returncode}"
        else:
            await self._reap_or_track(job_id, process)
            status = "the launched process could not be verified, so no signal was sent"
        reason = (
            f"launch receipt rejected ({verdict.state}): {verdict.detail};"
            f" {status}; launch not adopted, not replayed, workspace quarantined"
        )
        self._finish(
            job_id, root, "unknown", reason=reason, receipt_state=verdict.state,
            receipt_record=verdict.receipt.to_json() if verdict.receipt else None,
        )
        raise ProtocolError("launch_unverified", reason)

    async def _monitor(self, job_id: str, root: Path, process, ident, deadline_at: float) -> None:
        timed_out = False
        try:
            remaining = max(0.0, deadline_at - time.time())
            try:
                await asyncio.wait_for(process.wait(), timeout=remaining)
            except asyncio.TimeoutError:
                timed_out = True
        except asyncio.CancelledError:
            raise
        except Exception:
            self._finish(job_id, root, "unknown",
                         reason="supervisor failed while waiting for the worker")
            return
        if timed_out:
            # Only kill a group whose leader still verifies: a reused pgid must
            # never be signalled by accident.  Every wait below is bounded.
            gone = (
                await asyncio.to_thread(
                    terminate_group, process.pid, verify=ident.verify, reap=process.poll
                )
                if ident is not None else False
            )
            await self._reap(process)
            self._finish(
                job_id, root, "failed" if gone else "unknown", exit_code=process.returncode,
                reason=("execution deadline exceeded; process group terminated"
                        if gone else
                        "execution deadline exceeded; group termination unverified"),
            )
            return
        exit_code = process.returncode
        state = "succeeded" if exit_code == 0 else "failed"
        if group_exists(process.pid):
            # The leader exited but its group did not: descendants can still be
            # writing.  Release nothing until an operator proves it is safe.
            self._finish(
                job_id, root, "orphaned", exit_code=exit_code,
                reason=f"worker exited with code {exit_code} while descendants remain"
                       " active in its process group; workspace quarantined,"
                       " not replayed",
            )
            return
        self._finish(
            job_id, root, state, exit_code=exit_code,
            reason=f"worker exited with code {exit_code};"
                   " output is an unverified worker report",
        )

    def _finish(self, job_id: str, root: Path, state: str, *, exit_code=None,
                reason: str = "", receipt_state: str | None = None,
                receipt_record: str | None = None) -> None:
        try:
            self.journal.transition(
                job_id, state, reason=reason, exit_code=exit_code,
                receipt_state=receipt_state, receipt=receipt_record,
            )
        except sqlite3.Error:
            # Never advertise a state or release a workspace without a commit.
            self.journal_healthy = False
            self.unpersisted_jobs.add(job_id)
            return
        if state in ("succeeded", "failed"):
            self._release(root, job_id)
        # unknown / interrupted / orphaned keep the workspace quarantined until an
        # operator reconciliation commit resolves them.  Never release on doubt.

    # -- read paths --------------------------------------------------------
    def _result(self, args: dict) -> dict:
        job_id = require_str(args, "job_id")
        offset = require_int(args, "offset")
        forget = require_bool(args, "forget")
        row = self.journal.get(job_id)
        if row is None or row["forgotten"]:
            raise ProtocolError(
                "unknown_job",
                "unknown job; a missing or forgotten id does not prove no work happened",
            )
        if forget:
            if row["job_id"] in self.unpersisted_jobs:
                raise ProtocolError(
                    "unresolved_job",
                    f"refusing to forget job {job_id} whose latest transition was not persisted",
                )
            # The journal enforces "resolved only"; unknown, interrupted and
            # orphaned jobs must be reconciled by an operator first.
            try:
                self.journal.forget(job_id)
            except JournalError as exc:
                raise ProtocolError("unresolved_job", str(exc)) from exc
            self._release(Path(row["root"]), job_id)
        return self._payload(row, offset)

    def _effective_job_state(self, row) -> tuple[str, bool, str]:
        last_durable_state = row["state"]
        state_persisted = row["job_id"] not in self.unpersisted_jobs
        effective_state = "unknown" if not state_persisted else last_durable_state
        return effective_state, state_persisted, last_durable_state

    def _payload(self, row, offset: int) -> dict:
        log_path = Path(row["log_path"])
        total = log_size(log_path)
        chunk = b""
        if offset < total:
            try:
                with log_path.open("rb") as stream:
                    stream.seek(offset)
                    chunk = stream.read(MAX_CHUNK)
            except OSError:
                chunk = b""
        next_offset = offset + len(chunk)
        effective_state, state_persisted, last_durable_state = self._effective_job_state(row)
        ident = identity.identity_from_row(
            row["worker_pid"], row["worker_start"], row["worker_tag"]
        )
        worker_alive = bool(
            effective_state == "running" and ident is not None and ident.verify()
        )
        return {
            "job_id": row["job_id"],
            "worker": row["worker"],
            "workspace": row["workspace"],
            "state": effective_state,
            "last_durable_state": last_durable_state,
            "output_chunk": chunk.decode("utf-8", "replace"),
            "offset": offset,
            "next_offset": next_offset,
            "total_bytes": total,
            "has_more": next_offset < total,
            "truncated": False,
            "exit_code": row["exit_code"],
            "deadline_at": row["deadline_at"],
            # Reported from the enforcement table, not derived a second time.
            "quarantined": row["job_id"] in self._holders(Path(row["root"])),
            "reconciliation": self.journal.reconciliation(row["job_id"]),
            "acknowledged": bool(row["acknowledged"]),
            "worker_alive": worker_alive,
            "worker_identity": {
                "pid": row["worker_pid"], "start_token": row["worker_start"],
            } if row["worker_pid"] else None,
            "verified": False,
            # The durable launch receipt: the only record written *before* the
            # worker task ran.  ``durable`` is the writer's confirmation that the
            # receipt reached the disk - a merely visible file is not durable and
            # is never reported as such.  Even a durable receipt proves launch
            # identity only: it is written before execve, so the worker command
            # having executed is observable only as the child's exit status (the
            # launcher exits 78 instead of exec'ing when it cannot record one).
            "launch_receipt": {
                "state": row["receipt_state"],
                "durable": row["receipt_state"] in receipt.CONFIRMED,
                "proves_identity": row["receipt_state"] == receipt.OK,
                "worker_executed": (
                    None if row["exit_code"] is None
                    else row["exit_code"] != receipt.REFUSED_EXIT
                ),
            },
            # False when this job's latest transition failed to persist:
            # effective state is reported as "unknown" alongside last_durable_state.
            "state_persisted": state_persisted,
            "journal_healthy": self.journal_healthy,
            "supervisor_generation": row["generation"],
            # The generation that ordered this launch: written with the queued
            # row and never rewritten, so it keeps identifying the launch.
            "launch_generation": row["launch_generation"],
            "current_generation": self.generation,
            "history": self.journal.history(row["job_id"]),
        }

    def _list(self) -> dict:
        jobs = []
        for row in self.journal.visible():
            effective_state, state_persisted, last_durable_state = (
                self._effective_job_state(row)
            )
            jobs.append({
                "job_id": row["job_id"],
                "worker": row["worker"],
                "workspace": row["workspace"],
                "state": effective_state,
                "state_persisted": state_persisted,
                "last_durable_state": last_durable_state,
                "acknowledged": bool(row["acknowledged"]),
                "created_at": row["created_at"],
                "updated_at": row["updated_at"],
                "total_bytes": log_size(Path(row["log_path"])),
            })
        return {
            "jobs": jobs,
            "journal_healthy": self.journal_healthy,
            "supervisor_generation": self.generation,
        }

    async def _wait(self, args: dict) -> dict:
        job_id = require_str(args, "job_id")
        offset = require_int(args, "offset")
        timeout = require_float(args, "timeout", 10.0, MAX_WAIT)
        deadline = time.monotonic() + timeout
        while True:
            row = self.journal.get(job_id)
            if row is None or row["forgotten"]:
                raise ProtocolError("unknown_job", "unknown job id")
            payload = self._payload(row, offset)
            if payload["state"] in TERMINAL or time.monotonic() >= deadline:
                return payload
            await asyncio.sleep(0.025)


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------
def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def cmd_run(config_path: Path) -> int:
    config = load_config(config_path)
    try:
        supervisor = Supervisor(config)
    except JournalError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    try:
        asyncio.run(supervisor.serve())
    except KeyboardInterrupt:
        pass
    return 0


def cmd_start(config_path: Path) -> int:
    from .client import SupervisorClient, SupervisorUnavailable

    config = load_config(config_path)
    client = SupervisorClient(config.socket_path, config.state_dir)
    try:
        client.ping(timeout=0.5)
        print(f"already running: {client.ping()['supervisor_generation']}")
        return 0
    except SupervisorUnavailable:
        pass
    config.state_dir.mkdir(parents=True, mode=0o700, exist_ok=True)
    os.chmod(config.state_dir, 0o700)
    log_path = config.state_dir / "supervisor.log"
    stream = log_path.open("ab")
    env = {**os.environ, "PYTHONPATH": str(_repo_root())}
    process = subprocess.Popen(
        [sys.executable, "-m", "experiments.supervisor.supervisor", "run",
         "--config", str(config_path)],
        cwd=str(_repo_root()), stdout=stream, stderr=stream,
        stdin=subprocess.DEVNULL, start_new_session=True, env=env,
    )
    stream.close()
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if process.poll() is not None:
            tail = log_path.read_text(errors="replace")[-2000:]
            print(f"error: supervisor exited with {process.returncode}\n{tail}", file=sys.stderr)
            return 1
        try:
            info = client.ping(timeout=0.5)
            print(f"supervisor pid={process.pid} generation={info['supervisor_generation']}")
            return 0
        except SupervisorUnavailable:
            time.sleep(0.05)
    print("error: supervisor did not become ready within 10s", file=sys.stderr)
    return 1


def cmd_stop(config_path: Path) -> int:
    from .client import SupervisorClient, SupervisorUnavailable

    config = load_config(config_path)
    try:
        print(SupervisorClient(config.socket_path, config.state_dir).stop())
        return 0
    except SupervisorUnavailable as exc:
        print(f"not running: {exc}", file=sys.stderr)
        return 1


def cmd_status(config_path: Path) -> int:
    from .client import SupervisorClient, SupervisorUnavailable

    config = load_config(config_path)
    client = SupervisorClient(config.socket_path, config.state_dir)
    try:
        print(client.ping())
        return 0
    except SupervisorUnavailable as exc:
        print(f"unreachable: {exc}", file=sys.stderr)
        return 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("run", "start", "stop", "status"):
        child = sub.add_parser(name)
        child.add_argument("--config", type=Path, required=True)
    args = parser.parse_args(argv)
    if not identity.supports_durable_identity():
        print(f"error: unsupported platform {sys.platform}", file=sys.stderr)
        return 2
    return {
        "run": cmd_run, "start": cmd_start, "stop": cmd_stop, "status": cmd_status,
    }[args.command](args.config)


if __name__ == "__main__":
    raise SystemExit(main())
