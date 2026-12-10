"""Durable process identity: PID + kernel start token + per-launch env tag.

A bare PID is never sufficient evidence that "the worker we started" is still
running: PIDs are reused.  This module binds three independent facts:

1. ``pid``            - the number recorded at launch time.
2. ``start_token``    - the kernel start time of that pid (Darwin: ``ps -o lstart``,
                        Linux: field 22 of ``/proc/<pid>/stat``).  It changes when
                        a pid is reused, so a mismatch proves a different process.
3. ``tag``            - a random per-launch value passed to the child through
                        ``SWITCHYARD_SUPERVISOR_TAG``.  It changes even if a pid is
                        reused inside the start-token's clock granularity.

Verification fails closed: if any fact cannot be read (gone, zombie, permission)
the identity is *unverified*, which recovery treats as "outcome unknown", never
as "safe to replay".
"""
from __future__ import annotations

from dataclasses import dataclass
import os
import platform
import subprocess

TAG_ENV = "SWITCHYARD_SUPERVISOR_TAG"
SYSTEM = platform.system()


class UnsupportedPlatform(RuntimeError):
    """Raised when the host cannot provide a durable process identity."""


def _ps(pid: int, *args: str) -> str | None:
    try:
        completed = subprocess.run(
            ["ps", "-p", str(pid), *args],
            capture_output=True, text=True, timeout=5, check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if completed.returncode != 0:
        return None
    return completed.stdout.strip()


def start_token(pid: int) -> str | None:
    """Return the opaquely comparable kernel start time for ``pid``, or None."""
    if not isinstance(pid, int) or pid <= 0:
        return None
    if SYSTEM == "Darwin":
        value = _ps(pid, "-o", "lstart=")
        return " ".join(value.split()) if value else None
    if SYSTEM == "Linux":
        try:
            raw = open(f"/proc/{pid}/stat", "rb").read()
        except OSError:
            return None
        try:
            fields = raw[raw.rindex(b")") + 2:].split()
        except ValueError:
            return None
        # field 22 (starttime); fields[0] is field 3 (state).
        if len(fields) < 20:
            return None
        return fields[19].decode("ascii", "replace")
    raise UnsupportedPlatform(f"no start-time source for platform {SYSTEM!r}")


def environment_tag(pid: int, name: str = TAG_ENV) -> str | None:
    """Read a single environment variable from another same-uid process."""
    if not isinstance(pid, int) or pid <= 0:
        return None
    if SYSTEM == "Darwin":
        output = _ps(pid, "-Eww", "-o", "command=")
        if not output:
            return None
        prefix = f"{name}="
        for token in output.split():
            if token.startswith(prefix):
                return token[len(prefix):]
        return None
    if SYSTEM == "Linux":
        try:
            raw = open(f"/proc/{pid}/environ", "rb").read()
        except OSError:
            return None
        prefix = f"{name}=".encode()
        for entry in raw.split(b"\0"):
            if entry.startswith(prefix):
                return entry[len(prefix):].decode("utf-8", "replace")
        return None
    raise UnsupportedPlatform(f"no environment source for platform {SYSTEM!r}")


def supports_durable_identity() -> bool:
    return SYSTEM in ("Darwin", "Linux")


@dataclass(frozen=True)
class ProcessIdentity:
    """What was recorded about a launched worker; never trusted on its own."""

    pid: int
    start_token: str
    tag: str | None = None

    def to_dict(self) -> dict:
        return {"pid": self.pid, "start_token": self.start_token, "tag": self.tag}

    def is_running(self) -> bool:
        """Cheap liveness probe.  Deliberately NOT proof of identity."""
        if self.pid <= 0:
            return False
        try:
            os.kill(self.pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        return True

    def verify(self) -> bool:
        """True only if the recorded pid still refers to the recorded process.

        Fails closed on an *incomplete* identity: without a non-empty launch
        tag the pid + start token pair is the only evidence, and that pair is
        exactly what a reused pid inside the clock granularity can fake.
        """
        if self.pid <= 0:
            return False
        if not isinstance(self.tag, str) or not self.tag:
            return False
        if not self.is_running():
            return False
        if start_token(self.pid) != self.start_token:
            return False
        if environment_tag(self.pid) != self.tag:
            return False
        return True


def capture(pid: int, tag: str | None = None) -> ProcessIdentity | None:
    """Record identity for a live pid; None if it exited or the tag is unfit.

    A launch without a tag is unverifiable forever, so it is refused here rather
    than recorded as a half-identity that later looks adoptable.
    """
    if not isinstance(tag, str) or not tag:
        return None
    token = start_token(pid)
    if token is None:
        return None
    return ProcessIdentity(pid=pid, start_token=token, tag=tag)


def identity_from_row(pid, start, tag) -> ProcessIdentity | None:
    """Rebuild a recorded identity.  Any missing fact yields ``None`` (unverified)."""
    if not isinstance(pid, int) or pid <= 0:
        return None
    if not isinstance(start, str) or not start:
        return None
    if not isinstance(tag, str) or not tag:
        return None
    return ProcessIdentity(pid=pid, start_token=start, tag=tag)
