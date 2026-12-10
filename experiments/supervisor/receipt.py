"""Durable launch receipt: the launch is recorded on disk *before* the worker runs.

Crash window this closes.  Process identity used to be persisted only *after*
``spawn`` returned, so a crash between the fork and that commit left a ``queued``
row that was indistinguishable from "never launched".  Recovery could only call
it ambiguous.

The receipt removes the ambiguity from the child's side: ``launch.py`` writes
``job_id`` + its own pid + the kernel start token + the launch tag, atomically
renames the file into place, fsyncs it, and only then ``execve``s the worker
task.  ``execve`` preserves both the pid and the start token, so a receipt on
disk is evidence about exactly one process: the one that is now running the
worker.

A receipt is untrusted input on read.  It may be missing (the launch never
reached the write), truncated (crash or full disk), written by a different
launch (mismatched), or point at a pid that has since been reused (stale).
``validate`` classifies each of those and callers must treat anything other than
``ok`` as "identity uncertain": quarantine, never signal, never replay.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import sys
import time

from . import identity

VERSION = 1
#: Private subdirectory of the state directory holding one file per launch.
DIRNAME = "receipts"
#: Absolute path of the receipt the child must write before running the worker.
PATH_ENV = "SWITCHYARD_LAUNCH_RECEIPT"
#: The *original* launch generation: which supervisor ordered this launch.  It
#: is persisted with the job and never rewritten, so it stays comparable after
#: any number of restarts even though the current generation changes every time.
GENERATION_ENV = "SWITCHYARD_SUPERVISOR_GENERATION"
#: A receipt is a few hundred bytes; anything larger is not one of ours.
MAX_BYTES = 4096

#: Verdict values.  Only ``OK`` allows adoption or a transition to ``running``.
OK = "ok"
MISSING = "missing"
CORRUPT = "corrupt"
STALE = "stale"
MISMATCHED = "mismatched"

_JOB_ID_CHARS = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"
)


class ReceiptError(ValueError):
    """A receipt payload is not a well-formed receipt."""


@dataclass(frozen=True)
class Receipt:
    """What the child recorded about itself before it became the worker."""

    job_id: str
    pid: int
    start_token: str
    tag: str
    generation: str
    written_at: float

    def to_dict(self) -> dict:
        return {
            "version": VERSION,
            "job_id": self.job_id,
            "pid": self.pid,
            "start_token": self.start_token,
            "tag": self.tag,
            "generation": self.generation,
            "written_at": self.written_at,
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), sort_keys=True)

    @classmethod
    def from_dict(cls, data) -> "Receipt":
        if not isinstance(data, dict):
            raise ReceiptError("receipt is not a JSON object")
        if data.get("version") != VERSION:
            raise ReceiptError(f"unsupported receipt version {data.get('version')!r}")
        job_id = data.get("job_id")
        if not isinstance(job_id, str) or not _valid_job_id(job_id):
            raise ReceiptError("receipt job_id is missing or invalid")
        pid = data.get("pid")
        if type(pid) is not int or pid <= 0:
            raise ReceiptError("receipt pid is missing or not a positive integer")
        for name in ("start_token", "tag", "generation"):
            value = data.get(name)
            if not isinstance(value, str) or not value:
                raise ReceiptError(f"receipt {name} is missing or empty")
        written_at = data.get("written_at")
        if type(written_at) not in (int, float):
            raise ReceiptError("receipt written_at is missing or not a number")
        return cls(
            job_id=job_id, pid=pid, start_token=data["start_token"],
            tag=data["tag"], generation=data["generation"],
            written_at=float(written_at),
        )


@dataclass(frozen=True)
class Verdict:
    """Classification of one receipt file, with the parsed receipt when readable."""

    state: str
    detail: str = ""
    receipt: Receipt | None = None

    @property
    def ok(self) -> bool:
        return self.state == OK


def _valid_job_id(job_id: str) -> bool:
    if not job_id or job_id.startswith("."):
        return False
    return set(job_id) <= _JOB_ID_CHARS


def path_for(state_dir: Path, job_id: str) -> Path:
    """Deterministic receipt path, so recovery needs nothing but the job id."""
    if not _valid_job_id(job_id):
        raise ValueError(f"job id {job_id!r} cannot name a launch receipt")
    return Path(state_dir) / DIRNAME / f"{job_id}.json"


def launcher_argv() -> list[str]:
    """Command prefix that records the receipt and then execs the worker argv.

    ``-P`` keeps the workspace cwd out of ``sys.path``; the launcher adds the
    repository root itself so it can import this module.
    """
    return [sys.executable, "-P", str(Path(__file__).with_name("launch.py"))]


def _fsync_dir(path: Path) -> None:
    """Make the rename itself durable, not just the file contents.

    Failure is *never* ignored.  A receipt whose directory entry was not made
    durable can disappear in a crash, which would turn "this worker ran" back
    into "nothing is known" - so a directory that cannot be opened or fsynced
    makes the whole receipt untrustworthy and the launch is refused.
    """
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        raise ReceiptError(
            f"launch receipts directory {path} cannot be opened for fsync: {exc}"
        ) from exc
    try:
        os.fsync(fd)
    except OSError as exc:
        raise ReceiptError(
            f"launch receipts directory {path} cannot be fsynced: {exc}"
        ) from exc
    finally:
        os.close(fd)


def _unlink_quietly(path: Path) -> None:
    try:
        path.unlink()
    except OSError:
        pass


def _write_all(fd: int, payload: bytes) -> None:
    """A short write is not a receipt: keep writing until the payload is out."""
    view = memoryview(payload)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise ReceiptError("launch receipt write made no progress")
        view = view[written:]


def write(path: Path, *, job_id: str, pid: int, start_token: str, tag: str,
          generation: str) -> Receipt:
    """Atomically and durably create one receipt.

    Order matters: the payload is fully written and fsynced to a temporary file
    in the same directory, renamed over the final name, and the directory is
    fsynced.  A reader therefore sees either no file or a complete one, and a
    crash can only leave a stray temporary file, never a half receipt.

    Any failure - including a full disk, a short write and a directory that
    cannot be fsynced - removes what was written and raises, so a caller can
    never mistake "the file exists" for "the receipt is durable".
    """
    receipt = Receipt(
        job_id=job_id, pid=pid, start_token=start_token, tag=tag,
        generation=generation, written_at=time.time(),
    )
    if not _valid_job_id(receipt.job_id):
        raise ReceiptError(f"job id {receipt.job_id!r} cannot name a launch receipt")
    path = Path(path)
    directory_created = not path.parent.exists()
    path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    os.chmod(path.parent, 0o700)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    payload = (receipt.to_json() + "\n").encode("utf-8")
    try:
        fd = os.open(tmp, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
        try:
            _write_all(fd, payload)
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, path)
    except BaseException:
        _unlink_quietly(tmp)
        raise
    try:
        _fsync_dir(path.parent)
        if directory_created:
            # A directory created by this launch is only durable once its own
            # entry is on disk too.
            _fsync_dir(path.parent.parent)
    except BaseException:
        # The rename happened but did not reach the disk.  Leave no receipt a
        # reader could mistake for durable evidence.
        _unlink_quietly(path)
        raise
    return receipt


def validate(path: Path, *, job_id: str | None = None, tag: str | None = None,
             generation: str | None = None, live: bool = False) -> Verdict:
    """Classify one receipt file without trusting any of its contents.

    ``job_id``/``tag``/``generation`` are the expectations persisted *before* the
    spawn; a disagreement is ``mismatched``, and that verdict stands even if the
    recorded pid is a genuinely live process.  Callers pass every expectation
    they persisted; ``validate`` never infers one from the receipt itself.
    ``live`` additionally compares the kernel start token of the recorded pid,
    which is the only way to tell a receipt of a finished worker from one whose
    pid has already been reused (``stale``).
    """
    path = Path(path)
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        return Verdict(MISSING, "no launch receipt was written for this job")
    except OSError as exc:
        return Verdict(CORRUPT, f"launch receipt is unreadable: {exc}")
    if not raw:
        return Verdict(CORRUPT, "launch receipt is empty")
    if len(raw) > MAX_BYTES:
        return Verdict(CORRUPT, f"launch receipt exceeds {MAX_BYTES} bytes")
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return Verdict(CORRUPT, f"launch receipt is not valid JSON: {exc}")
    try:
        parsed = Receipt.from_dict(data)
    except ReceiptError as exc:
        return Verdict(CORRUPT, str(exc))
    if job_id is not None and parsed.job_id != job_id:
        return Verdict(
            MISMATCHED, f"launch receipt belongs to job {parsed.job_id!r}", parsed
        )
    if tag is not None and parsed.tag != tag:
        return Verdict(
            MISMATCHED, "launch receipt tag differs from the journal record", parsed
        )
    if generation is not None and parsed.generation != generation:
        return Verdict(
            MISMATCHED, "launch receipt generation differs from the journal record", parsed
        )
    if live:
        current = identity.start_token(parsed.pid)
        if current is not None and current != parsed.start_token:
            return Verdict(
                STALE,
                f"pid {parsed.pid} now belongs to a different process than the"
                " one recorded at launch",
                parsed,
            )
    return Verdict(OK, "", parsed)


def matches(verdict: Verdict, *, pid: int, start_token: str, tag: str) -> bool:
    """True only when an accepted receipt describes exactly this process."""
    if not verdict.ok or verdict.receipt is None:
        return False
    return (
        verdict.receipt.pid == pid
        and verdict.receipt.start_token == start_token
        and verdict.receipt.tag == tag
    )
