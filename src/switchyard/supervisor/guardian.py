#!/usr/bin/env python3
"""Standalone execution guardian: the independent owner of one worker (P1.6c.4b).

A supervisor cannot observe the exit of a worker its previous process launched,
and a collector's end-of-file proves output closure, not success.  This process
is the answer: one guardian per job, started in its own session, which becomes
the worker's parent and is therefore the only process entitled to its wait
status.  It outlives the supervisor, so the termination is recorded even when
the supervisor is ``SIGKILL``ed.

It uses only :mod:`switchyard.supervisor.execution_evidence` to publish, and the
ordering is the design:

1. **preflight** - read the expectation that was persisted *before* this process
   existed, and refuse when the job id, launch tag, launch generation or worker
   argv digest disagree with it.  The expectation is the authority; nothing this
   process writes can authenticate its own launch;
2. publish the durable **launch** record with its own ``(pid, start_token)``.
   Publication is create-only, so a second guardian is refused and a launch is
   never replayed.  A launch that cannot be made durable does not fork: no
   worker runs on evidence a crash could revoke;
3. fork the worker into its own process group, with its output appended to the
   worker log, and watch a close-on-exec exec-status pipe;
4. decide the **exec** record.  A closed pipe is not proof of anything - a child
   killed between ``fork`` and ``execve`` closes it exactly like ``execve``
   does - and neither is a short ``waitpid(WNOHANG)`` loop that sees no exit
   yet: that only shows the death is not *observable so far*.  The guardian
   therefore never publishes an exec verdict while the child may still be
   running; it waits for the real wait status and uses it as the witness:

   * a normal exit with no errno report confirms execution, because every
     pre-exec exit path reports its errno on the pipe first;
   * a signalled child, or a pipe that never settled, leaves the exec record
     ``ambiguous``.

   So a child killed by a signal - including "the worker ran and was killed
   immediately" - stays ``unknown``: no portable parent-side observation
   separates that from "it died before it ever ran", so the termination is
   preserved on its own record and the job is quarantined rather than
   mislabelled as a success or a failure;
5. reap the worker and publish the durable **exit** record: a normal exit with
   its status, or a signal with its number and core-dump flag.  The exit record
   is written even when the exec is ambiguous - the termination really was
   witnessed - but only the resolver decides whether it may name the job.

Observed termination and verified task completion stay separate records for a
reason: a signal says what ended the child, not that the child became the
worker.  Output is never read as success; only the wait status counts.

The guardian's own exit code is not evidence - after a supervisor crash nothing
reaps it - and exists for direct invocation and debugging only:

* ``0``   - a terminal outcome was published durably;
* ``78``  - the launch was refused before a worker task could run;
* ``127`` - the worker command itself could not be executed.

Out of scope here, deliberately: spawning a guardian from the supervisor,
job-store transitions, workspace ownership and recovery.  This module owns one
worker and records what happened to it.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
import errno as errno_module
import math
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import time
from typing import Callable, Sequence

# ``-P`` keeps the workspace cwd out of sys.path; add the package source root
# so this file can also be run from a checkout.  Same convention as launch.py.
SRC_ROOT = Path(__file__).resolve().parents[2]
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

from switchyard.supervisor import execution_evidence as evidence  # noqa: E402
from switchyard.supervisor import identity  # noqa: E402

#: Where the guardian's own stdout/stderr goes, one file per job.
GUARDIAN_DIRNAME = "guardian"
#: A terminal outcome was published durably.
EXIT_RECORDED = 0
#: The launch was refused, or evidence could not be made durable.
EXIT_REFUSED = 78
#: The worker command could not be executed (shell convention for "not found").
EXIT_EXEC_REFUSED = 127
#: How long the exec-status pipe may stay open.  ``execve`` and a pre-exec death
#: both settle it in microseconds; this only bounds a pathological child.
EXEC_WAIT_SECONDS = 60.0
DEFAULT_EXECUTION_TIMEOUT = 1800.0

# What the exec-status pipe showed.  Only ``_EXEC_ERRNO`` and
# ``_EXEC_UNREADABLE`` describe the child's own report; ``_EXEC_EOF`` is just a
# closed pipe and therefore needs corroboration from the wait status.
_EXEC_EOF = "eof"
_EXEC_ERRNO = "errno"
_EXEC_UNREADABLE = "unreadable"
_EXEC_TIMEOUT = "timeout"


@dataclass(frozen=True)
class Config:
    """Everything one guardian needs, and nothing it may infer."""

    state_dir: Path
    job_id: str
    launch_tag: str
    launch_generation: str
    worker_log: Path | None
    worker_argv: tuple[str, ...]
    execution_timeout: float = DEFAULT_EXECUTION_TIMEOUT
    startup_timeout: float = EXEC_WAIT_SECONDS

    def __post_init__(self) -> None:
        for name in ("execution_timeout", "startup_timeout"):
            value = getattr(self, name)
            if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
                raise ValueError(f"{name} must be a finite positive number")


def guardian_log_path(state_dir: Path, job_id: str) -> Path:
    """Where the guardian of ``job_id`` writes its own diagnostics."""
    return Path(state_dir) / GUARDIAN_DIRNAME / f"{job_id}.log"


def guardian_argv(config: Config) -> list[str]:
    """Command that runs one guardian for ``config``, worker argv included."""
    argv = [
        sys.executable, "-P", str(Path(__file__).resolve()),
        "--state-dir", str(Path(config.state_dir)),
        "--job-id", config.job_id,
        "--launch-tag", config.launch_tag,
        "--launch-generation", config.launch_generation,
        "--execution-timeout", str(config.execution_timeout),
        "--startup-timeout", str(config.startup_timeout),
    ]
    if config.worker_log is None:
        argv.append("--worker-stdout")
    else:
        argv.extend(("--worker-log", str(config.worker_log)))
    if config.worker_argv:
        argv.append("--")
        argv.extend(config.worker_argv)
    return argv


def spawn(
    config: Config,
    *,
    worker_stdout: int | None = None,
    cwd: Path | None = None,
    stdin: int = subprocess.DEVNULL,
    env: dict[str, str] | None = None,
) -> subprocess.Popen:
    """Start a guardian in a new session with optional worker I/O routing.

    The caller keeps no authority over the worker: this process, not the
    supervisor, is the worker's parent from here on.  ``start_new_session`` is
    what makes a supervisor ``SIGKILL`` irrelevant to the job. The caller
    retains ownership of any descriptors it passes.
    """
    if (config.worker_log is None) != (worker_stdout is not None):
        raise ValueError("choose a worker log or a worker stdout descriptor")
    log_path = guardian_log_path(config.state_dir, config.job_id)
    log_path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    with log_path.open("ab") as handle:
        return subprocess.Popen(
            guardian_argv(config),
            cwd=config.state_dir if cwd is None else cwd,
            stdin=stdin,
            stdout=handle if worker_stdout is None else worker_stdout,
            env=env,
            stderr=handle,
            start_new_session=True,
            close_fds=True,
        )


def _capture(pid: int) -> dict | None:
    """``(pid, start_token)`` for a live or still-unreaped process, or None."""
    token = identity.start_token(pid)
    if token is None:
        return None
    return {"pid": pid, "start_token": token}


def _errno_name(number: int | None) -> str | None:
    if number is None:
        return None
    return errno_module.errorcode.get(number, str(number))


def _default_sigchld() -> None:
    """Make sure our own child can actually be reaped.

    An inherited ``SIG_IGN`` for ``SIGCHLD`` would auto-reap the worker and turn
    every ``waitpid`` into ``ECHILD``: the guardian would lose the only fact it
    exists to collect.  Failing to reset it is not fatal to the launch, so the
    error is swallowed and reaping fails closed later instead.
    """
    try:
        signal.signal(signal.SIGCHLD, signal.SIG_DFL)
    except (OSError, ValueError, RuntimeError):
        pass


def _publish(config: Config, kind: str, payload: dict) -> bool:
    """Publish one record durably; a failure is reported, never swallowed."""
    path = evidence.record_path(config.state_dir, config.job_id, kind)
    try:
        evidence.write_record(path, payload)
    except (evidence.EvidenceError, OSError) as exc:
        print(
            f"guardian could not record {kind} evidence: {exc}",
            file=sys.stderr, flush=True,
        )
        return False
    return True


def _refusal_payload(config: Config, *, guardian: dict | None, reason: str) -> dict:
    payload = evidence.envelope(
        job_id=config.job_id,
        launch_tag=config.launch_tag,
        launch_generation=config.launch_generation,
        kind=evidence.REFUSAL,
    )
    payload.update({"guardian": guardian, "stage": "preflight", "reason": reason})
    return payload


def _refuse(config: Config, reason: str, *, guardian: dict | None = None) -> int:
    """Refuse before any worker task can run, recording why when possible.

    A refusal record is only ever written when no launch record exists, because
    a job that holds both would contradict itself and resolve to ``unknown``.
    """
    payload = _refusal_payload(config, guardian=guardian, reason=reason)
    try:
        evidence.write_record(
            evidence.record_path(config.state_dir, config.job_id, evidence.REFUSAL),
            payload,
        )
    except (evidence.EvidenceError, OSError) as exc:
        print(
            f"guardian refused: {reason} (the refusal could not be recorded: {exc})",
            file=sys.stderr, flush=True,
        )
    else:
        print(f"guardian refused: {reason}", file=sys.stderr, flush=True)
    return EXIT_REFUSED


def _preflight(config: Config, digest: str) -> str | None:
    """Return a refusal reason, or None when the launch may proceed."""
    path = evidence.expectation_path(config.state_dir, config.job_id)
    expected = evidence.read_record(path, kind=evidence.EXPECTATION)
    if not expected.ok:
        return (
            f"the launch expectation is not usable ({expected.state}):"
            f" {expected.detail}"
        )
    payload = expected.payload or {}
    if payload.get("job_id") != config.job_id:
        return "the persisted launch expectation is for a different job"
    if payload.get("launch_tag") != config.launch_tag:
        return "the launch tag does not match the persisted launch expectation"
    if payload.get("launch_generation") != config.launch_generation:
        return "the launch generation does not match the persisted launch expectation"
    if payload.get("worker_argv_sha256") != digest:
        return "the worker command does not match the persisted launch expectation"
    return None


def _await_exec(exec_fd: int, timeout: float) -> tuple[str, int | None]:
    """Read the exec-status pipe without blocking past ``timeout``.

    Both facts this can produce are ``eof`` (with or without an errno report)
    and ``timeout``.  ``eof`` is deliberately not called success: the child
    could have died before it ever reached ``execve``.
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
        return _EXEC_EOF, None
    try:
        return _EXEC_ERRNO, int(buffer.split(b"\n", 1)[0])
    except ValueError:
        return _EXEC_UNREADABLE, None


def _reap(pid: int) -> int | None:
    """The real wait status of our own child, or None when it is unreapable."""
    while True:
        try:
            _, status = os.waitpid(pid, 0)
        except InterruptedError:
            continue
        except ChildProcessError:
            # Nothing left to reap: the termination is unwitnessed, not zero.
            return None
        return status


def _reap_with_deadline(pid: int, deadline: float) -> tuple[int | None, bool]:
    """Wait on our own unreaped child; kill its isolated group at deadline.

    An unreaped child pins its PID, so it cannot be recycled between the
    nonblocking wait and the group signal. Never signal an unrelated group.
    """
    while True:
        try:
            waited, status = os.waitpid(pid, os.WNOHANG)
        except InterruptedError:
            continue
        except ChildProcessError:
            return None, False
        if waited:
            return status, False
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            try:
                if os.getpgid(pid) == pid:
                    os.killpg(pid, signal.SIGKILL)
                else:
                    os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                return _reap(pid), False
            return _reap(pid), True
        time.sleep(min(0.05, remaining))


def _termination(status: int | None) -> dict:
    """The observed termination, never a claim about the task."""
    if status is None:
        return {
            "outcome": "unwitnessed",
            "detail": "the worker could not be reaped",
        }
    if os.WIFEXITED(status):
        return {"outcome": "exited", "exit_code": os.WEXITSTATUS(status)}
    if os.WIFSIGNALED(status):
        return {
            "outcome": "signalled",
            "signal": os.WTERMSIG(status),
            "core_dumped": bool(os.WCOREDUMP(status)),
        }
    return {
        "outcome": "unwitnessed",
        "detail": "the wait status was not decodable",
    }


def _log_bytes(path: Path) -> int:
    try:
        return path.stat().st_size
    except OSError:
        return 0


def _child(
    argv: Sequence[str],
    log_fd: int,
    exec_read_fd: int,
    exec_fd: int,
    preexec: Callable[[], None] | None,
) -> None:  # pragma: no cover - never returns
    """Runs in the forked child: own process group, log, then ``execve``."""
    try:
        os.setpgid(0, 0)
        # The read end of the exec pipe is the guardian's; do not leak it into
        # the worker's address space.
        os.close(exec_read_fd)
        os.dup2(log_fd, 1)
        os.dup2(log_fd, 2)
        if log_fd > 2:
            os.close(log_fd)
        if preexec is not None:
            # Last pre-exec statement.  Dying here closes the pipe without
            # writing anything, which is exactly the ambiguity the guardian
            # must never resolve as a confirmed execution.
            preexec()
        os.execvpe(argv[0], list(argv), os.environ)
    except BaseException as exc:  # only reachable before a successful exec
        code = getattr(exc, "errno", None) or 0
        try:
            os.write(exec_fd, f"{code}\n".encode("ascii"))
        except OSError:
            pass
        os._exit(EXIT_EXEC_REFUSED)
    os._exit(EXIT_EXEC_REFUSED)  # unreachable: execvpe never returns


def run(config: Config, *, preexec: Callable[[], None] | None = None) -> int:
    """Own one worker, record its launch, exec boundary and wait status.

    ``preexec`` runs in the forked child immediately before ``execve``.  It is a
    seam for exercising the pre-exec death window deterministically - the one
    condition that cannot be forced portably from outside - and is ``None`` in
    every real launch.
    """
    _default_sigchld()
    argv = list(config.worker_argv)
    try:
        evidence.expectation_path(config.state_dir, config.job_id)
        digest = evidence.argv_digest(argv)
    except ValueError as exc:
        print(f"guardian refused: {exc}", file=sys.stderr, flush=True)
        return EXIT_REFUSED

    guardian = _capture(os.getpid())
    if guardian is None:
        return _refuse(
            config, "the guardian's own kernel start token is unreadable",
        )
    refusal = _preflight(config, digest)
    if refusal is not None:
        return _refuse(config, refusal, guardian=guardian)

    launch = evidence.envelope(
        job_id=config.job_id,
        launch_tag=config.launch_tag,
        launch_generation=config.launch_generation,
        kind=evidence.LAUNCH,
    )
    launch.update({
        "guardian": guardian,
        "worker_argv_sha256": digest,
        "worker_log": str(config.worker_log) if config.worker_log is not None else None,
    })
    try:
        evidence.write_record(
            evidence.record_path(config.state_dir, config.job_id, evidence.LAUNCH),
            launch,
        )
    except evidence.EvidenceExists:
        # Another guardian owns this job.  A job is launched once, ever.
        print(
            "guardian refused: a launch record already exists for this job, so"
            " it is never replayed",
            file=sys.stderr, flush=True,
        )
        return EXIT_REFUSED
    except (evidence.EvidenceError, OSError) as exc:
        # No durable launch evidence means the worker task must not run.
        print(
            f"guardian refused: launch evidence is not durable: {exc}",
            file=sys.stderr, flush=True,
        )
        return EXIT_REFUSED

    try:
        if config.worker_log is None:
            log_fd = os.dup(1)
            # The guardian must not hold an extra writer on the collector pipe.
            os.dup2(2, 1)
        else:
            config.worker_log.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
            log_fd = os.open(
                config.worker_log,
                os.O_CREAT | os.O_WRONLY | os.O_APPEND
                | getattr(os, "O_CLOEXEC", 0),
                0o600,
            )
    except OSError as exc:
        print(
            f"guardian refused: the worker output is unusable: {exc}",
            file=sys.stderr, flush=True,
        )
        return EXIT_REFUSED

    exec_r, exec_w = os.pipe()
    os.set_inheritable(exec_r, False)
    os.set_inheritable(exec_w, False)  # close-on-exec: it does not survive execve
    execution_deadline = time.monotonic() + config.execution_timeout
    try:
        pid = os.fork()
    except OSError as exc:
        os.close(exec_r)
        os.close(exec_w)
        os.close(log_fd)
        print(
            f"guardian refused: the worker could not be forked: {exc}",
            file=sys.stderr, flush=True,
        )
        return EXIT_REFUSED
    if pid == 0:
        _child(argv, log_fd, exec_r, exec_w, preexec)
        os._exit(EXIT_EXEC_REFUSED)  # pragma: no cover
    os.close(exec_w)
    os.close(log_fd)
    if config.worker_log is None:
        os.close(0)

    observed, child_errno = _await_exec(
        exec_r, min(config.startup_timeout, max(0.0, execution_deadline - time.monotonic()))
    )
    os.close(exec_r)
    worker = _capture(pid)
    killed_by_guardian = False
    execution_timed_out = False
    status: int | None

    if observed in (_EXEC_ERRNO, _EXEC_UNREADABLE):
        # The child reported a failure, so ``execve`` raised and the worker task
        # never began.  Its exit status is the launcher child's and proves
        # nothing about the job: reap it silently and let the exec record be the
        # terminal evidence.  An exit record here would be a contradiction.
        _reap(pid)
        if observed == _EXEC_ERRNO:
            execve = evidence.EXECVE_REFUSED
            basis = evidence.BASIS_ERRNO_REPORTED
        else:
            execve = evidence.EXECVE_AMBIGUOUS
            basis = evidence.BASIS_UNREADABLE_EXEC_STATUS
        durable = _publish(
            config, evidence.EXEC,
            _exec_payload(
                config, guardian=guardian, execve=execve, basis=basis,
                child_errno=child_errno, worker=worker,
            ),
        )
        if not durable:
            return EXIT_REFUSED
        if execve == evidence.EXECVE_REFUSED:
            print(
                "guardian: the worker command could not be executed"
                f" ({_errno_name(child_errno)})",
                file=sys.stderr, flush=True,
            )
            return EXIT_EXEC_REFUSED
        return EXIT_RECORDED

    if observed == _EXEC_EOF:
        # EOF says the pipe closed, nothing more.  A ``WNOHANG`` loop that sees
        # no exit yet cannot prove success: the child could be pre-exec and
        # merely dying, with its fds already closed.  Wait for the actual wait
        # status and let that decide.
        status, execution_timed_out = _reap_with_deadline(pid, execution_deadline)
        killed_by_guardian = execution_timed_out
        if execution_timed_out:
            print(f"guardian: execution deadline exceeded ({config.execution_timeout}s)", file=sys.stderr, flush=True)
        if status is not None and os.WIFEXITED(status):
            # The only pre-exec normal exit reports an errno on the pipe first,
            # so a normal exit that reported nothing proves the image was
            # entered.
            execve = evidence.EXECVE_CONFIRMED
            basis = evidence.BASIS_CHILD_EXIT
        else:
            # A signalled (or unreapable) child never proved anything.
            execve = evidence.EXECVE_AMBIGUOUS
            basis = evidence.BASIS_CHILD_SIGNALLED
    else:
        # Nothing settled the pipe.  The child is unowned from here, so it is
        # killed rather than left running; neither fact proves an execution.
        execve = evidence.EXECVE_AMBIGUOUS
        basis = evidence.BASIS_TIMEOUT
        execution_timed_out = time.monotonic() >= execution_deadline
        killed_by_guardian = _kill(pid)
        status = _reap(pid)

    # The wait status is now real.  Publish the exec verdict it supports and the
    # termination it witnessed as separate records.
    exec_durable = _publish(
        config, evidence.EXEC,
        _exec_payload(
            config, guardian=guardian, execve=execve, basis=basis,
            child_errno=None, worker=worker,
        ),
    )
    # The termination is recorded whatever the exec record says: it was
    # witnessed here, and dropping it would be worse than keeping it
    # unattributed.  Only the resolver decides whether it may name the job.
    exit_durable = _publish(
        config, evidence.EXIT,
        _exit_payload(
            config, guardian=guardian, worker=worker, status=status,
            killed_by_guardian=killed_by_guardian,
            execution_timed_out=execution_timed_out,
        ),
    )
    if not exec_durable or not exit_durable:
        return EXIT_REFUSED
    return EXIT_RECORDED


def _kill(pid: int) -> bool:
    """Kill a child that never settled the exec pipe; True when a signal went out."""
    try:
        os.kill(pid, signal.SIGKILL)
    except OSError:
        return False
    return True


def _exec_payload(
    config: Config,
    *,
    guardian: dict,
    execve: str,
    basis: str,
    child_errno: int | None,
    worker: dict | None,
) -> dict:
    """The exec boundary alone: what was confirmed, and on what witness."""
    payload = evidence.envelope(
        job_id=config.job_id,
        launch_tag=config.launch_tag,
        launch_generation=config.launch_generation,
        kind=evidence.EXEC,
    )
    payload.update({
        "guardian": guardian,
        "execve": execve,
        "basis": basis,
        "errno": child_errno,
        "errno_name": _errno_name(child_errno),
        "worker": worker,
    })
    return payload


def _exit_payload(
    config: Config,
    *,
    guardian: dict,
    worker: dict | None,
    status: int | None,
    killed_by_guardian: bool,
    execution_timed_out: bool = False,
) -> dict:
    """The witnessed termination, plus what output existed when it arose."""
    payload = evidence.envelope(
        job_id=config.job_id,
        launch_tag=config.launch_tag,
        launch_generation=config.launch_generation,
        kind=evidence.EXIT,
    )
    payload.update({
        "guardian": guardian,
        "worker": worker,
        "termination": _termination(status),
        # The exact value ``waitpid`` returned, kept beside its decoding so an
        # audit never has to reconstruct the raw witness from the verdict.
        "wait_status": status,
        "worker_log_bytes": (
            _log_bytes(config.worker_log) if config.worker_log is not None else None
        ),
        "killed_by_guardian": killed_by_guardian,
        "execution_timed_out": execution_timed_out,
    })
    return payload


def _config_from_args(argv: list[str]) -> Config:
    parser = argparse.ArgumentParser(
        prog="switchyard-guardian",
        description="Own one worker and record its execution evidence.",
    )
    parser.add_argument("--state-dir", required=True)
    parser.add_argument("--job-id", required=True)
    parser.add_argument("--launch-tag", required=True)
    parser.add_argument("--launch-generation", required=True)
    parser.add_argument("--execution-timeout", type=float, default=DEFAULT_EXECUTION_TIMEOUT)
    parser.add_argument("--startup-timeout", type=float, default=EXEC_WAIT_SECONDS)
    output = parser.add_mutually_exclusive_group(required=True)
    output.add_argument("--worker-log", type=Path)
    output.add_argument("--worker-stdout", action="store_true")
    parser.add_argument(
        "worker", nargs=argparse.REMAINDER,
        help="worker command, after --",
    )
    args = parser.parse_args(argv)
    worker = list(args.worker)
    if worker and worker[0] == "--":
        worker = worker[1:]
    return Config(
        state_dir=Path(args.state_dir),
        job_id=args.job_id,
        launch_tag=args.launch_tag,
        launch_generation=args.launch_generation,
        worker_log=args.worker_log,
        worker_argv=tuple(worker),
        execution_timeout=args.execution_timeout,
        startup_timeout=args.startup_timeout,
    )


def main(argv: list[str]) -> int:
    return run(_config_from_args(argv))


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
