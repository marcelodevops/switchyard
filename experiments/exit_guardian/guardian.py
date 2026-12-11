#!/usr/bin/env python3
"""Per-job execution guardian: the independent owner of one worker process.

The supervisor no longer needs to be the worker's parent.  It starts this
guardian in a new session (so neither survives the other), and the guardian:

1. **preflight** - reads the expectation the supervisor persisted *before*
   spawning, and refuses when the job id, launch tag, launch generation or
   worker argv digest disagree with it.  A refusal is recorded durably when
   possible and the worker is never started;
2. records a durable **launch** record with its own ``(pid, start_token)``;
3. forks the worker in its own process group and watches an exec-status pipe
   (close-on-exec).  An errno written by the child means the worker command
   could not be executed.  EOF on its own proves nothing: a child killed
   before ``execve`` closes the pipe exactly as ``execve`` does;
4. *confirms* the exec from an independent witness - the pipe closed while the
   child was still alive (only a successful ``execve`` closes it without the
   process dying), or the child exited normally (a pre-exec child can only ever
   exit ``127``, and only after reporting an errno on the pipe).  When neither
   holds, the exec record says ``ambiguous`` rather than guessing;
5. ``waitpid``s the worker and records a durable **exit** record distinguishing
   a normal exit (with its status) from signal termination (with its signal and
   core-dump flag), plus the worker log size observed at exit.  The exit record
   is written even when the exec is ambiguous: the termination really was
   witnessed, it just cannot be attributed to a worker task.

Only the guardian ever calls ``waitpid`` for the worker, and it outlives the
supervisor, so the exit outcome is recorded even when the supervisor is
``SIGKILL``ed.  Output closure is not evidence: this process never looks at the
log to decide whether the worker succeeded; only the wait status does.

Exit codes of the guardian itself are not evidence (nobody waitpids it after a
supervisor crash); they exist for direct invocation and debugging:

* ``0``  - a terminal outcome was recorded durably;
* ``78`` - the launch was refused before a worker task could run (preflight
  refusal, or evidence that could not be recorded durably);
* ``127`` - the worker command itself could not be executed.
"""
from __future__ import annotations

from dataclasses import dataclass
import errno as errno_module
import hashlib
import json
import os
from pathlib import Path
import select
import sys
import time

# ``-P`` keeps the workspace cwd out of sys.path; add the repository root so
# this file can import the package it lives in.
ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from experiments.exit_guardian import evidence, identity  # noqa: E402

STATE_DIR_ENV = "SWITCHYARD_EXIT_STATE_DIR"
JOB_ID_ENV = "SWITCHYARD_EXIT_JOB_ID"
TAG_ENV = "SWITCHYARD_LAUNCH_TAG"
GENERATION_ENV = "SWITCHYARD_LAUNCH_GENERATION"
WORKER_LOG_ENV = "SWITCHYARD_WORKER_LOG"

#: A preflight refusal, or evidence that could not be made durable.
EXIT_REFUSED = 78
#: The worker command could not be executed (shell convention for "not found").
EXIT_EXEC_REFUSED = 127
#: How long the guardian waits for the child to exec or report an errno.  Both
#: happen in microseconds; this only bounds a pathological child.
EXEC_WAIT_SECONDS = 10.0

# What the exec-status pipe showed.  Only ``_EXEC_REFUSED`` and ``_EXEC_UNREADABLE``
# describe the child's own report; ``_EXEC_CLOSED`` is EOF and therefore needs
# corroboration from the wait status or from the child still being alive.
_EXEC_CLOSED = "closed"
_EXEC_REFUSED = "refused"
_EXEC_UNREADABLE = "unreadable"
_EXEC_TIMEOUT = "timeout"

#: Test-only: makes the forked child kill itself in the fork->execve window, so
#: the ambiguous-evidence path is exercised by a deterministic test instead of a
#: race.  Read in the child, never in the guardian; unset means no effect.
PREEXEC_KILL_ENV = "SWITCHYARD_EXIT_TEST_PREEXEC_KILL"


def argv_digest(argv: list[str]) -> str:
    """Stable digest of the exact worker argv the expectation was written for."""
    encoded = json.dumps(list(argv), separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


@dataclass(frozen=True)
class Config:
    state_dir: Path
    job_id: str
    launch_tag: str
    launch_generation: str
    worker_log: Path


def _config() -> Config | None:
    state_dir = os.environ.get(STATE_DIR_ENV)
    job_id = os.environ.get(JOB_ID_ENV)
    tag = os.environ.get(TAG_ENV)
    generation = os.environ.get(GENERATION_ENV)
    worker_log = os.environ.get(WORKER_LOG_ENV)
    missing = [
        name for name, value in (
            (STATE_DIR_ENV, state_dir), (JOB_ID_ENV, job_id), (TAG_ENV, tag),
            (GENERATION_ENV, generation), (WORKER_LOG_ENV, worker_log),
        ) if not value
    ]
    if missing:
        print(f"guardian refused: missing environment {', '.join(missing)}",
              file=sys.stderr, flush=True)
        return None
    if not evidence.valid_job_id(job_id):
        print(f"guardian refused: job id {job_id!r} cannot name evidence",
              file=sys.stderr, flush=True)
        return None
    return Config(
        state_dir=Path(state_dir), job_id=job_id, launch_tag=tag,
        launch_generation=generation, worker_log=Path(worker_log),
    )


def _envelope(config: Config, kind: str) -> dict:
    return {
        "version": evidence.VERSION,
        "kind": kind,
        "job_id": config.job_id,
        "launch_tag": config.launch_tag,
        "launch_generation": config.launch_generation,
        "recorded_at": time.time(),
    }


def _record_refusal(config: Config, reason: str, *, guardian: dict | None) -> None:
    """Best-effort durable refusal.  Failure leaves no evidence (fail closed)."""
    payload = _envelope(config, evidence.KIND_REFUSAL)
    payload.update({"guardian": guardian, "stage": "preflight", "reason": reason})
    try:
        evidence.write(evidence.refusal_path(config.state_dir, config.job_id), payload)
    except (evidence.EvidenceError, OSError) as exc:
        print(f"guardian refused: {reason} (refusal could not be recorded: {exc})",
              file=sys.stderr, flush=True)
    else:
        print(f"guardian refused: {reason}", file=sys.stderr, flush=True)


def _preflight(config: Config, digest: str) -> str | None:
    """Return a refusal reason, or None when the launch may proceed.

    The expectation was persisted by the supervisor before this process
    existed, so it - not anything this guardian writes - is the authority the
    launch is judged against.
    """
    try:
        verdict = evidence.read(
            evidence.expectation_path(config.state_dir, config.job_id),
            kind=evidence.KIND_EXPECTATION,
        )
    except ValueError as exc:
        return str(exc)
    if not verdict.ok:
        return f"job expectation is not usable ({verdict.state}): {verdict.detail}"
    expected = verdict.payload
    if expected.get("job_id") != config.job_id:
        return "the persisted expectation is for a different job"
    if expected.get("launch_tag") != config.launch_tag:
        return "the launch tag does not match the persisted expectation"
    if expected.get("launch_generation") != config.launch_generation:
        return "the launch generation does not match the persisted expectation"
    if expected.get("worker_argv_sha256") != digest:
        return "the worker command does not match the persisted expectation"
    return None


def _maybe_test_preexec_kill() -> None:
    """Simulate an external kill in the fork->execve window (tests only)."""
    raw = os.environ.get(PREEXEC_KILL_ENV)
    if not raw:
        return
    try:
        number = int(raw)
    except ValueError:
        return
    os.kill(os.getpid(), number)
    time.sleep(5)  # unreachable unless the signal is ignored or handled


def _child(argv: list[str], log_fd: int, exec_fd: int) -> None:
    """Runs in the forked child: own process group, log, then ``execve``."""
    try:
        os.setpgid(0, 0)
        os.dup2(log_fd, 1)
        os.dup2(log_fd, 2)
        if log_fd > 2:
            os.close(log_fd)
        # Last pre-exec statement: dying here closes the pipe without writing,
        # which is exactly the ambiguity the guardian must not resolve as exec.
        _maybe_test_preexec_kill()
        os.execvpe(argv[0], argv, os.environ)
    except BaseException as exc:  # only reachable before a successful exec
        code = getattr(exc, "errno", None) or 0
        try:
            os.write(exec_fd, f"{code}\n".encode("ascii"))
        except OSError:
            pass
        os._exit(EXIT_EXEC_REFUSED)
    os._exit(EXIT_EXEC_REFUSED)  # pragma: no cover - execvpe never returns


def _await_exec(exec_fd: int, timeout: float) -> tuple[str, int | None]:
    """Read the exec-status pipe without ever blocking for longer than ``timeout``.

    Both facts this can produce are ``closed`` (EOF, with or without an errno
    report) and ``timeout``.  ``closed`` is deliberately *not* called success:
    the child could have died before it ever reached ``execve``.
    """
    buffer = b""
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return _EXEC_TIMEOUT, None
        ready, _, _ = select.select([exec_fd], [], [], min(0.05, remaining))
        if not ready:
            continue
        chunk = os.read(exec_fd, 64)
        if not chunk:
            break
        buffer += chunk
        if b"\n" in buffer:
            break
    if not buffer:
        return _EXEC_CLOSED, None
    try:
        return _EXEC_REFUSED, int(buffer.split(b"\n", 1)[0])
    except ValueError:
        return _EXEC_UNREADABLE, None


def _waitpid(pid: int) -> int | None:
    while True:
        try:
            _, status = os.waitpid(pid, 0)
            return status
        except InterruptedError:
            continue
        except ChildProcessError:
            return None


def _termination(status: int | None) -> dict:
    if status is None:
        return {"outcome": "unwitnessed", "detail": "the worker could not be reaped"}
    if os.WIFEXITED(status):
        return {"outcome": "exited", "exit_code": os.WEXITSTATUS(status)}
    if os.WIFSIGNALED(status):
        return {
            "outcome": "signalled",
            "signal": os.WTERMSIG(status),
            "core_dumped": bool(os.WCOREDUMP(status)),
        }
    return {"outcome": "unwitnessed", "detail": "the wait status was not decodable"}


def _errno_name(number: int | None) -> str | None:
    if number is None:
        return None
    return errno_module.errorcode.get(number, str(number))


def _exec_record(config: Config, *, guardian: dict, execve: str, basis: str,
                 errno: int | None, worker: dict | None) -> dict:
    """The exec boundary alone: what was confirmed, and on what witness."""
    payload = _envelope(config, evidence.KIND_EXEC)
    payload.update({
        "guardian": guardian,
        "execve": execve,
        "basis": basis,
        "errno": errno,
        "errno_name": _errno_name(errno),
        "worker": worker,
    })
    return payload


def _write(config: Config, path: Path, payload: dict) -> bool:
    try:
        evidence.write(path, payload)
    except (evidence.EvidenceError, OSError) as exc:
        print(f"guardian could not record {path.name}: {exc}",
              file=sys.stderr, flush=True)
        return False
    return True


def _log_bytes(path: Path) -> int:
    try:
        return path.stat().st_size
    except OSError:
        return 0


def main(argv: list[str]) -> int:
    config = _config()
    if config is None:
        return EXIT_REFUSED
    if not argv:
        _record_refusal(config, "no worker command was supplied", guardian=None)
        return EXIT_REFUSED
    try:
        evidence.ensure_layout(config.state_dir)
    except OSError as exc:
        print(f"guardian refused: state directory unusable: {exc}",
              file=sys.stderr, flush=True)
        return EXIT_REFUSED

    guardian = identity.capture(os.getpid())
    if guardian is None:
        print("guardian refused: its own kernel start token is unreadable",
              file=sys.stderr, flush=True)
        return EXIT_REFUSED
    digest = argv_digest(argv)
    refusal = _preflight(config, digest)
    if refusal is not None:
        _record_refusal(config, refusal, guardian=guardian)
        return EXIT_REFUSED

    launch = _envelope(config, evidence.KIND_LAUNCH)
    launch.update({
        "guardian": guardian,
        "worker_argv_sha256": digest,
        "worker_log": str(config.worker_log),
    })
    try:
        evidence.write(evidence.launch_path(config.state_dir, config.job_id), launch)
    except evidence.EvidenceExists:
        # Another guardian already owns this job: never replay it.
        print("guardian refused: a launch record already exists for this job",
              file=sys.stderr, flush=True)
        return EXIT_REFUSED
    except (evidence.EvidenceError, OSError) as exc:
        # No durable launch evidence means the worker task must not run.
        print(f"guardian refused: launch evidence is not durable: {exc}",
              file=sys.stderr, flush=True)
        return EXIT_REFUSED

    try:
        config.worker_log.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        log_fd = os.open(
            config.worker_log, os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o600
        )
    except OSError as exc:
        print(f"guardian refused: worker log unusable: {exc}",
              file=sys.stderr, flush=True)
        return EXIT_REFUSED
    exec_r, exec_w = os.pipe()
    os.set_inheritable(exec_r, False)
    os.set_inheritable(exec_w, False)  # close-on-exec: survives no execve
    try:
        pid = os.fork()
    except OSError as exc:
        os.close(exec_r)
        os.close(exec_w)
        print(f"guardian refused: the worker could not be forked: {exc}",
              file=sys.stderr, flush=True)
        return EXIT_REFUSED
    if pid == 0:  # pragma: no cover - the child never returns
        _child(argv, log_fd, exec_w)
    os.close(exec_w)
    os.close(log_fd)
    observed, child_errno = _await_exec(exec_r, EXEC_WAIT_SECONDS)
    os.close(exec_r)
    worker = identity.capture(pid)
    killed_by_guardian = False
    status: int | None

    if observed in (_EXEC_REFUSED, _EXEC_UNREADABLE):
        # The child reported an error, so ``execve`` raised and the worker task
        # never began.  Its "exit" is the launcher child's and proves nothing
        # about the job: reap it silently and let the exec record be the
        # terminal evidence.  An exit record here would be a contradiction, not
        # more information.
        _waitpid(pid)
        if observed == _EXEC_REFUSED:
            execve, basis = evidence.EXECVE_REFUSED, evidence.BASIS_ERRNO_REPORTED
        else:
            execve, basis = (
                evidence.EXECVE_AMBIGUOUS,
                evidence.BASIS_UNREADABLE_EXEC_STATUS,
            )
        durable = _write(
            config,
            evidence.exec_path(config.state_dir, config.job_id),
            _exec_record(config, guardian=guardian, execve=execve, basis=basis,
                         errno=child_errno, worker=worker),
        )
        if not durable:
            return EXIT_REFUSED
        return EXIT_EXEC_REFUSED if execve == evidence.EXECVE_REFUSED else 0

    if observed == _EXEC_CLOSED and identity.is_running(pid):
        # Positive proof, not an inference from EOF: a close-on-exec pipe only
        # closes without killing the process when ``execve`` succeeded.  Record
        # it before waiting so a reader sees confirmed execution while the
        # worker still runs.
        execve, basis = evidence.EXECVE_CONFIRMED, evidence.BASIS_CHILD_ALIVE
        status = None
    else:
        # EOF with a dead child is ambiguous, and a timeout is worse.  The wait
        # status is the only other independent witness, and a child that never
        # reported anything must not be left running unowned.
        if observed == _EXEC_TIMEOUT:
            killed_by_guardian = True
            try:
                os.kill(pid, 9)
            except OSError:
                pass
        status = _waitpid(pid)
        if observed == _EXEC_CLOSED and status is not None and os.WIFEXITED(status):
            # The only pre-exec exit path reports an errno on the pipe first, so
            # a normal exit that reported nothing proves the worker image ran.
            execve, basis = evidence.EXECVE_CONFIRMED, evidence.BASIS_CHILD_EXIT
        elif observed == _EXEC_CLOSED:
            execve, basis = (
                evidence.EXECVE_AMBIGUOUS, evidence.BASIS_CHILD_SIGNALLED,
            )
        else:
            execve, basis = evidence.EXECVE_AMBIGUOUS, evidence.BASIS_TIMEOUT

    exec_durable = _write(
        config,
        evidence.exec_path(config.state_dir, config.job_id),
        _exec_record(config, guardian=guardian, execve=execve, basis=basis,
                     errno=child_errno if execve == evidence.EXECVE_REFUSED else None,
                     worker=worker),
    )
    if status is None:
        status = _waitpid(pid)
    # The termination is recorded whatever the exec evidence says: it was
    # witnessed by this process, and dropping it would be worse than keeping it
    # unattributed.  Only the resolver decides whether it may name the job.
    exit_record = _envelope(config, evidence.KIND_EXIT)
    exit_record.update({
        "guardian": guardian,
        "worker": worker,
        "termination": _termination(status),
        "worker_log_bytes": _log_bytes(config.worker_log),
        "killed_by_guardian": killed_by_guardian,
    })
    exit_durable = _write(
        config, evidence.exit_path(config.state_dir, config.job_id), exit_record
    )

    if not exec_durable or not exit_durable:
        return EXIT_REFUSED
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
