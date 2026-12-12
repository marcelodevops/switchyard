"""Kernel-scoped process identity for the exit-evidence prototype.

A pid is not an identity: it is reused.  The only cheap fact that survives
``execve`` and distinguishes a live process from a later process reusing the
same number is the kernel start time (Linux field 22 of ``/proc/<pid>/stat``,
Darwin ``ps -o lstart=``).  The guardian records ``(pid, start_token)`` for
itself and for the worker it forks, and every record is bound to those pairs.

This is deliberately a *small local copy* of the idea already prototyped in
``experiments/supervisor/identity.py``: this experiment must not import another
experiment's internals, and it needs only the start token, not the env tag.
"""
from __future__ import annotations

import os
import platform
import subprocess

SYSTEM = platform.system()

#: Test-only: pretend the host will not report a process state, so the
#: fail-closed liveness path is exercised deterministically.  Read at call time;
#: unset means no effect.
UNAVAILABLE_STATE_ENV = "SWITCHYARD_EXIT_TEST_UNAVAILABLE_STATE"


class UnsupportedPlatform(RuntimeError):
    """Raised when the host cannot provide a kernel start token."""


def _ps_lstart(pid: int) -> str | None:
    try:
        completed = subprocess.run(
            ["ps", "-p", str(pid), "-o", "lstart="],
            capture_output=True, text=True, timeout=5, check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if completed.returncode != 0:
        return None
    value = " ".join(completed.stdout.split())
    return value or None


def _proc_stat_start(pid: int) -> str | None:
    try:
        raw = open(f"/proc/{pid}/stat", "rb").read()
    except OSError:
        return None
    try:
        # Fields after "pid (comm) "; comm may contain spaces and parentheses,
        # so split after the *last* ')'.
        fields = raw[raw.rindex(b")") + 2:].split()
    except ValueError:
        return None
    # Index 0 is field 3 (state); field 22 (starttime) is index 19.
    if len(fields) < 20:
        return None
    return fields[19].decode("ascii", "replace")


def start_token(pid: int, *, system: str | None = None) -> str | None:
    """Return the opaquely comparable kernel start time of ``pid``, or None.

    ``None`` means "no evidence", never "the same process".  Callers fail
    closed on it.  A zombie still has a ``/proc`` entry (the guardian has not
    reaped it yet), so an instantly-exited child remains identifiable.
    """
    if not isinstance(pid, int) or pid <= 0:
        return None
    system = system or SYSTEM
    if system == "Darwin":
        return _ps_lstart(pid)
    if system == "Linux":
        return _proc_stat_start(pid)
    raise UnsupportedPlatform(f"no start-time source for platform {system!r}")


def state(pid: int, *, system: str | None = None) -> str | None:
    """Single-letter process state (``R``, ``S``, ``Z`` ...), or None.

    ``kill(pid, 0)`` succeeds for a zombie, and a zombie is not a live
    process: its outcome has already been decided and only its parent's
    ``waitpid`` is outstanding.  Callers that ask "is this still running?"
    must not be answered yes by a zombie.  ``None`` means "the state could not be
    read", which is not a positive observation.
    """
    if not isinstance(pid, int) or pid <= 0:
        return None
    if os.environ.get(UNAVAILABLE_STATE_ENV):
        return None
    system = system or SYSTEM
    if system == "Darwin":
        try:
            completed = subprocess.run(
                ["ps", "-p", str(pid), "-o", "stat="],
                capture_output=True, text=True, timeout=5, check=False,
            )
        except (OSError, subprocess.SubprocessError):
            return None
        if completed.returncode != 0:
            return None
        value = completed.stdout.strip()
        return value[:1] or None
    if system == "Linux":
        try:
            raw = open(f"/proc/{pid}/stat", "rb").read()
        except OSError:
            return None
        try:
            fields = raw[raw.rindex(b")") + 2:].split()
        except ValueError:
            return None
        if not fields:
            return None
        return fields[0].decode("ascii", "replace")
    raise UnsupportedPlatform(f"no process state source for platform {system!r}")


_DEAD_STATES = frozenset({"Z", "X", "x"})


def is_running(pid: int) -> bool:
    """Cheap liveness probe.  Deliberately not proof of identity.

    Fails closed.  ``True`` asserts that the kernel reports the process as alive
    and not a zombie; if the state cannot be read at all - a ``ps``/``procfs``
    failure, or a process this user may not inspect - the answer is ``False``.
    "I cannot see it" is not a positive observation, and callers use this as an
    execution witness, so an unavailable state must never answer "yes".
    """
    if not isinstance(pid, int) or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except OSError:  # no such process, or one we are not allowed to inspect
        return False
    current = state(pid)
    return current is not None and current not in _DEAD_STATES


def same_process(pid: int, token: str) -> bool:
    """True only while ``pid`` is the exact process the token recorded.

    Fails closed on a missing token, a missing process, or a reused pid.
    """
    if not isinstance(token, str) or not token:
        return False
    if not is_running(pid):
        return False
    return start_token(pid) == token


def capture(pid: int) -> dict | None:
    """Record identity for a live (or still-unreaped) pid, or None."""
    token = start_token(pid)
    if token is None:
        return None
    return {"pid": pid, "start_token": token}
