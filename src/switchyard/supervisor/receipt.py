"""Durable launch receipts: pre-exec launch identity with exclusive/shared locking and digest confirmation."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path
import stat
import sys
import time

from . import identity

VERSION = 1
DIRNAME = "receipts"
PATH_ENV = "SWITCHYARD_LAUNCH_RECEIPT"
GENERATION_ENV = "SWITCHYARD_SUPERVISOR_GENERATION"
MAX_BYTES = 4096
REFUSED_EXIT = 78
PRE_EXEC = "pre-exec"
LOCK_NAME = ".publish.lock"
READ_LOCK_TIMEOUT = 0.02
WRITE_LOCK_TIMEOUT = 2.0
_LOCK_POLL = 0.002
_O_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)

OK = "ok"
MISSING = "missing"
CORRUPT = "corrupt"
UNCONFIRMED = "unconfirmed"
STALE = "stale"
MISMATCHED = "mismatched"

CONFIRMED = frozenset({OK, STALE, MISMATCHED})

_JOB_ID_CHARS = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"
)


class ReceiptError(ValueError):
    """A receipt payload is not a well-formed receipt."""


class LockTimeout(ReceiptError):
    """The publication lock could not be acquired in time."""


@dataclass(frozen=True)
class Receipt:
    """Pre-exec launch identity recorded by the child launcher before execve."""

    job_id: str
    pid: int
    start_token: str
    tag: str
    generation: str
    written_at: float
    phase: str = PRE_EXEC

    def to_dict(self) -> dict:
        return {
            "version": VERSION,
            "phase": self.phase,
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
        phase = data.get("phase")
        if phase != PRE_EXEC:
            raise ReceiptError(f"unsupported receipt phase {phase!r}")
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
            written_at=float(written_at), phase=phase,
        )


@dataclass(frozen=True)
class Verdict:
    """Classification of one receipt file, with parsed receipt when readable."""

    state: str
    detail: str = ""
    receipt: Receipt | None = None

    @property
    def ok(self) -> bool:
        return self.state == OK

    @property
    def confirmed(self) -> bool:
        return self.state in CONFIRMED


def _valid_job_id(job_id: str) -> bool:
    if not job_id or job_id.startswith("."):
        return False
    return set(job_id) <= _JOB_ID_CHARS


def path_for(state_dir: Path, job_id: str) -> Path:
    if not _valid_job_id(job_id):
        raise ValueError(f"job id {job_id!r} cannot name a launch receipt")
    return Path(state_dir) / DIRNAME / f"{job_id}.json"


def commit_path(path: Path) -> Path:
    return Path(path).with_name(Path(path).name + ".commit")


def launcher_argv() -> list[str]:
    """Command prefix that records the receipt and then execs the worker argv."""
    return [sys.executable, "-P", str(Path(__file__).with_name("launch.py"))]


@contextmanager
def _publish_lock(directory: Path, *, exclusive: bool, timeout: float):
    directory = Path(directory)
    if os.path.islink(directory):
        raise ReceiptError("launch receipts directory must not be a symlink")
    lock_file = directory / LOCK_NAME
    if os.path.islink(lock_file):
        raise ReceiptError("launch receipt publish lock must not be a symlink")
    fd = os.open(lock_file, os.O_CREAT | os.O_RDWR | _O_NOFOLLOW, 0o600)
    mode = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
    deadline = time.monotonic() + timeout
    try:
        while True:
            try:
                fcntl.flock(fd, mode | fcntl.LOCK_NB)
                break
            except OSError as exc:
                if exc.errno not in (errno.EACCES, errno.EAGAIN):
                    raise ReceiptError(
                        f"launch receipts directory {directory} cannot be locked: {exc}"
                    ) from exc
                if time.monotonic() >= deadline:
                    raise LockTimeout(
                        f"the launch receipts directory {directory} stayed locked by"
                        f" another publisher for {timeout:.2f}s"
                    ) from exc
                time.sleep(_LOCK_POLL)
        yield
    finally:
        os.close(fd)


def _fsync_dir(path: Path) -> None:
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
    view = memoryview(payload)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise ReceiptError("launch receipt write made no progress")
        view = view[written:]


def _write_durably(path: Path, payload: bytes) -> None:
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        fd = os.open(tmp, os.O_CREAT | os.O_WRONLY | os.O_TRUNC | _O_NOFOLLOW, 0o600)
        try:
            _write_all(fd, payload)
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, path)
    except BaseException:
        _unlink_quietly(tmp)
        raise


def _confirm(path: Path, digest: str) -> None:
    marker = commit_path(path)
    try:
        _write_durably(marker, (digest + "\n").encode("ascii"))
        _fsync_dir(marker.parent)
    except BaseException:
        _unlink_quietly(marker)
        raise


def _read_regular_bytes(path: Path) -> bytes:
    fd = os.open(path, os.O_RDONLY | _O_NOFOLLOW)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise OSError(errno.EINVAL, "not a regular file")
        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = os.read(fd, MAX_BYTES + 1 - total)
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
            if total > MAX_BYTES:
                break
        return b"".join(chunks)
    finally:
        os.close(fd)


def _confirmation(path: Path) -> str | None:
    try:
        raw = _read_regular_bytes(commit_path(path))
    except OSError:
        return None
    try:
        digest = raw.decode("ascii").strip()
    except UnicodeDecodeError:
        return None
    return digest or None


def write(
    path: Path,
    *,
    job_id: str,
    pid: int,
    start_token: str,
    tag: str,
    generation: str,
) -> Receipt:
    """Atomically and durably create one receipt with digest confirmation."""
    receipt = Receipt(
        job_id=job_id, pid=pid, start_token=start_token, tag=tag,
        generation=generation, written_at=time.time(),
    )
    if not _valid_job_id(receipt.job_id):
        raise ReceiptError(f"job id {receipt.job_id!r} cannot name a launch receipt")
    path = Path(path)
    if os.path.islink(path.parent) or os.path.islink(path):
        raise ReceiptError("launch receipt path must not be a symlink")
    directory_created = not path.parent.exists()
    path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    os.chmod(path.parent, 0o700)
    payload = (receipt.to_json() + "\n").encode("utf-8")
    digest = hashlib.sha256(payload).hexdigest()
    with _publish_lock(path.parent, exclusive=True, timeout=WRITE_LOCK_TIMEOUT):
        _write_durably(path, payload)
        try:
            _fsync_dir(path.parent)
            if directory_created:
                _fsync_dir(path.parent.parent)
            _confirm(path, digest)
        except BaseException:
            _unlink_quietly(path)
            raise
    return receipt


def _classify(
    path: Path,
    *,
    job_id: str | None,
    tag: str | None,
    generation: str | None,
    live: bool,
) -> Verdict:
    try:
        raw = _read_regular_bytes(path)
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
    confirmed = _confirmation(path)
    if confirmed is None:
        return Verdict(
            UNCONFIRMED,
            "the launch receipt is visible but its writer never confirmed that"
            " its directory entry reached the disk",
            parsed,
        )
    if confirmed != hashlib.sha256(raw).hexdigest():
        return Verdict(
            UNCONFIRMED,
            "the launch receipt does not match the confirmation its writer"
            " recorded, so its durability is unproven",
            parsed,
        )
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


def validate(
    path: Path,
    *,
    job_id: str | None = None,
    tag: str | None = None,
    generation: str | None = None,
    live: bool = False,
) -> Verdict:
    """Classify one receipt file fail-closed without trusting its contents."""
    path = Path(path)
    if os.path.islink(path.parent):
        return Verdict(CORRUPT, "launch receipts directory must not be a symlink")
    if not path.parent.is_dir():
        return Verdict(MISSING, "no launch receipts directory exists for this job")
    try:
        with _publish_lock(path.parent, exclusive=False, timeout=READ_LOCK_TIMEOUT):
            verdict = _classify(
                path, job_id=job_id, tag=tag, generation=generation, live=live
            )
    except LockTimeout as exc:
        return Verdict(UNCONFIRMED, f"a launch receipt is being published: {exc}")
    except (ReceiptError, OSError) as exc:
        return Verdict(UNCONFIRMED, f"launch receipt validation failed: {exc}")
    if verdict.state == MISSING:
        return Verdict(MISSING, "no launch receipt was written for this job")
    return verdict


def matches(verdict: Verdict, *, pid: int, start_token: str, tag: str) -> bool:
    """True only when an accepted receipt describes exactly this process."""
    if not verdict.ok or verdict.receipt is None:
        return False
    return (
        verdict.receipt.pid == pid
        and verdict.receipt.start_token == start_token
        and verdict.receipt.tag == tag
    )
