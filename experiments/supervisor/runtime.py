"""Worker launch and process-group control for the supervisor prototype."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
import os
from pathlib import Path
import signal
import subprocess
import time
from typing import Callable

PROMPT_PLACEHOLDER = "{prompt}"
TERM_GRACE_SECONDS = 2.0
KILL_GRACE_SECONDS = 2.0


@dataclass(frozen=True)
class WorkerSpec:
    name: str
    argv: tuple[str, ...]
    timeout: float


def build_argv(spec: WorkerSpec, prompt: str) -> list[str]:
    """Substitute the prompt into exactly one argv item, never through a shell."""
    placeholders = sum(item.count(PROMPT_PLACEHOLDER) for item in spec.argv)
    if placeholders != 1:
        raise ValueError(
            f"worker {spec.name!r} argv must contain exactly one {PROMPT_PLACEHOLDER}"
        )
    return [item.replace(PROMPT_PLACEHOLDER, prompt) for item in spec.argv]


def group_exists(pgid: int) -> bool:
    if pgid <= 0:
        return False
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def terminate_group(pgid: int, *, term_grace: float = TERM_GRACE_SECONDS,
                    kill_grace: float = KILL_GRACE_SECONDS,
                    verify: Callable[[], bool] | None = None,
                    reap: Callable[[], object] | None = None) -> bool:
    """SIGTERM then SIGKILL the whole process group; True when no member remains.

    Every wait is bounded by ``term_grace`` then ``kill_grace``, so a caller can
    never block forever on a worker that ignores signals.

    ``verify`` closes the identity/signal race as far as POSIX allows: it is
    called *before the first signal*, which is the only moment at which a stale
    pgid could still be reused by an unrelated process.  If it returns False
    nothing is signalled and False is returned (fail closed).  Once the group
    has been proven ours, its id cannot be recycled while any member is alive,
    so the later SIGKILL does not need to re-verify a leader that may already
    be a zombie.

    Only group members are reachable.  A descendant that called ``setsid``
    escaped the group and is not tracked (documented limitation).
    """
    if reap is not None:
        reap()
    if not group_exists(pgid):
        return True
    if verify is not None:
        verified = False
        for attempt in range(5):
            if verify():
                verified = True
                break
            if reap is not None:
                reap()
            if not group_exists(pgid):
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
            if not group_exists(pgid):
                return True
            time.sleep(0.02)
    if reap is not None:
        reap()
    return not group_exists(pgid)


class DetachedProcess:
    """Async-waitable wrapper around ``subprocess.Popen`` that never kills on GC.

    ``asyncio.create_subprocess_exec`` attaches a ``BaseSubprocessTransport``
    whose ``__del__``/``close`` sends ``SIGKILL`` if the child is still running
    when the supervisor shuts down cleanly.  Using ``subprocess.Popen`` lets a
    detached worker outlive graceful supervisor shutdown on both Linux and macOS.
    """

    def __init__(self, popen: subprocess.Popen):
        self._popen = popen
        self.pid = popen.pid

    @property
    def returncode(self) -> int | None:
        return self._popen.poll()

    def poll(self) -> int | None:
        return self._popen.poll()

    async def wait(self) -> int:
        while True:
            rc = self._popen.poll()
            if rc is not None:
                return rc
            await asyncio.sleep(0.02)


async def spawn(argv: list[str], *, root: Path, log_path: Path, env: dict) -> DetachedProcess:
    """Start a worker in its own session with output redirected straight to a file.

    File redirection (instead of pipes) is what makes output survive a supervisor
    crash and lets a restarted supervisor read everything written while it was
    gone.  The trade-off: no pipe backpressure and no hard size cap.
    """
    fd = os.open(log_path, os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o600)
    handle = os.fdopen(fd, "wb", buffering=0)
    try:
        popen = subprocess.Popen(
            argv,
            cwd=str(root),
            stdin=subprocess.DEVNULL,
            stdout=handle,
            stderr=handle,
            start_new_session=True,
            close_fds=True,
            env=env,
        )
        return DetachedProcess(popen)
    finally:
        handle.close()


def log_size(path: Path) -> int:
    try:
        return path.stat().st_size
    except OSError:
        return 0
