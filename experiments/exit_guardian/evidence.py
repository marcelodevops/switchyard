"""Durable, append-only evidence files for one job.

Every record is a small JSON object written with the same publication protocol
as the launch receipts in ``experiments/supervisor/receipt.py`` - but simpler,
because this prototype has exactly one writer per record:

1. the payload is written to a temporary file in the same directory and
   ``fsync``ed;
2. it is hard-linked to its final name (``os.link`` fails if the name exists,
   so evidence can never be overwritten or silently replayed);
3. the directory is ``fsync``ed, so the name itself is durable;
4. only then is ``<name>.commit`` written and ``fsync``ed, holding the SHA-256
   of the exact published bytes.

A reader needs the record *and* a confirmation that describes those bytes.  A
receipt that is visible but unconfirmed is never evidence: its writer may still
be inside the publication window, or may have died between the link and the
directory fsync.  This is the same "visibility is not durability" rule the
supervisor prototype learned, reused here because exit evidence has the same
failure mode.

Confirmation alone is not enough.  Between the confirmation's own directory
fsync and the moment it finishes, a reader can see a record *and* a matching
confirmation while the writer is still able to revoke both because that fsync
fails.  Publication is therefore coordinated exactly as in
``experiments/supervisor/receipt.py``, but **per record** (a job directory holds
several independent records, and publishing one must not blind a reader to the
others):

* **writer/reader lock.**  The writer holds an exclusive ``flock`` on
  ``<directory>/.<record>.lock`` for the whole publication of that record and
  drops it only once the record *and* its confirmation are on disk, or after
  removing what it could not confirm.  Readers take a shared lock on the same
  per-record file, so they never observe a half-published record.  The kernel
  drops a lock when its holder dies, which is what makes the coordination
  crash-safe.
* **confirmation record.**  A free lock means "no publication is in flight"; it
  cannot speak for a writer that died before confirming.  The writer therefore
  records ``<name>.commit`` - the digest of the exact bytes it published -
  after the directory fsync succeeds.  A reader needs both.

The reader treats every record as untrusted input: ``missing``, ``corrupt``,
``unconfirmed`` are all normal answers and the resolver maps all of them to
"outcome not established".
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path
import time

VERSION = 1
#: A record is a few hundred bytes; anything larger is not one of ours.
MAX_BYTES = 8192
#: Private subdirectories of the state directory.
JOBS_DIR = "jobs"
EVIDENCE_DIR = "evidence"
LOGS_DIR = "logs"
GUARDIAN_DIR = "guardian"
COMMIT_SUFFIX = ".commit"
#: Publication lock suffix.  One lock per record (``.<record>.lock``) so that
#: publishing one record never blocks a reader of another; record names never
#: start with ``.``, so a lock can never collide with evidence.
LOCK_SUFFIX = ".lock"
#: How long a reader waits for an in-flight publication before calling the
#: evidence unconfirmed.  Short: resolution polls and must stay cheap.
READ_LOCK_TIMEOUT = 0.02
#: How long the writer waits for another publisher of the same directory.
WRITE_LOCK_TIMEOUT = 2.0
_LOCK_POLL = 0.002

# Record kinds.  The kind is part of the payload, so a record says what it is
# evidence for instead of being inferred from its file name alone.
KIND_EXPECTATION = "expectation"
KIND_LAUNCH = "launch"
KIND_EXEC = "exec"
KIND_EXIT = "exit"
KIND_REFUSAL = "refusal"

# How an exec record describes the fork/exec boundary.  ``confirmed`` needs
# positive evidence that the worker image was entered; a close-on-exec pipe that
# merely reached EOF is never enough, because a child killed before ``execve``
# closes it too.  The basis says which witness produced the value, and the
# reader only accepts a basis that belongs to the value (any other combination
# is a contradictory record).
EXECVE_CONFIRMED = "confirmed"
EXECVE_REFUSED = "refused"
EXECVE_AMBIGUOUS = "ambiguous"
#: The pipe closed while the child was still alive: only a successful execve
#: closes it without the process dying.
BASIS_CHILD_ALIVE = "child_alive_after_exec_close"
#: The child exited normally, and the only pre-exec normal exit reports an
#: errno on the pipe first - so no reported errno means the image was entered.
BASIS_CHILD_EXIT = "child_normal_exit"
#: The child reported an errno, so ``execve`` raised and the task never began.
BASIS_ERRNO_REPORTED = "errno_reported"
#: The child died noiselessly before it could prove anything: pre-exec death
#: remains possible, so the observed termination cannot be attributed.
BASIS_CHILD_SIGNALLED = "child_signalled_early"
#: The child never settled the pipe and was killed by the guardian's deadline.
BASIS_TIMEOUT = "exec_status_timeout"
#: The child wrote something on the exec pipe that is not an errno.
BASIS_UNREADABLE_EXEC_STATUS = "unreadable_exec_status"

#: The only basis each exec value may legitimately carry.
EXEC_BASES = {
    EXECVE_CONFIRMED: frozenset({BASIS_CHILD_ALIVE, BASIS_CHILD_EXIT}),
    EXECVE_REFUSED: frozenset({BASIS_ERRNO_REPORTED}),
    EXECVE_AMBIGUOUS: frozenset({
        BASIS_CHILD_SIGNALLED, BASIS_TIMEOUT, BASIS_UNREADABLE_EXEC_STATUS,
    }),
}

# Reader verdicts.  Only ``OK`` is evidence; everything else fails closed.
OK = "ok"
MISSING = "missing"
CORRUPT = "corrupt"
UNCONFIRMED = "unconfirmed"

_JOB_ID_CHARS = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"
)


class EvidenceError(RuntimeError):
    """A record could not be published durably."""


class EvidenceExists(EvidenceError):
    """A record with this name was already published; evidence is append-only."""


class LockTimeout(EvidenceError):
    """The publication lock was held by another process for too long."""


@dataclass(frozen=True)
class Record:
    """One classified record file, with its payload when it parsed."""

    state: str
    detail: str = ""
    payload: dict | None = None

    @property
    def ok(self) -> bool:
        return self.state == OK


def valid_job_id(job_id: str) -> bool:
    if not isinstance(job_id, str) or not job_id or job_id.startswith("."):
        return False
    return set(job_id) <= _JOB_ID_CHARS


def _job_dir(state_dir: Path, job_id: str) -> Path:
    if not valid_job_id(job_id):
        raise ValueError(f"job id {job_id!r} cannot name an evidence directory")
    return Path(state_dir) / EVIDENCE_DIR / job_id


def expectation_path(state_dir: Path, job_id: str) -> Path:
    if not valid_job_id(job_id):
        raise ValueError(f"job id {job_id!r} cannot name an expectation")
    return Path(state_dir) / JOBS_DIR / f"{job_id}.json"


def launch_path(state_dir: Path, job_id: str) -> Path:
    return _job_dir(state_dir, job_id) / "launch.json"


def exec_path(state_dir: Path, job_id: str) -> Path:
    return _job_dir(state_dir, job_id) / "exec.json"


def exit_path(state_dir: Path, job_id: str) -> Path:
    return _job_dir(state_dir, job_id) / "exit.json"


def refusal_path(state_dir: Path, job_id: str) -> Path:
    return _job_dir(state_dir, job_id) / "refusal.json"


def worker_log_path(state_dir: Path, job_id: str) -> Path:
    return Path(state_dir) / LOGS_DIR / f"{job_id}.log"


def guardian_log_path(state_dir: Path, job_id: str) -> Path:
    return Path(state_dir) / GUARDIAN_DIR / f"{job_id}.log"


def commit_path(path: Path) -> Path:
    return Path(path).with_name(Path(path).name + COMMIT_SUFFIX)


def _private_mkdir(path: Path) -> None:
    path.mkdir(parents=True, mode=0o700, exist_ok=True)
    os.chmod(path, 0o700)


def ensure_layout(state_dir: Path) -> Path:
    """Create the private state directory tree and return it."""
    state_dir = Path(state_dir).expanduser().resolve()
    _private_mkdir(state_dir)
    for name in (JOBS_DIR, EVIDENCE_DIR, LOGS_DIR, GUARDIAN_DIR):
        _private_mkdir(state_dir / name)
    return state_dir


def _write_all(fd: int, payload: bytes) -> None:
    view = memoryview(payload)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise EvidenceError("evidence write made no progress")
        view = view[written:]


def _fsync_dir(path: Path) -> None:
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    fd = os.open(path, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def lock_path(path: Path) -> Path:
    """The per-record publication lock belonging to ``path``."""
    path = Path(path)
    return path.parent / f".{path.name}{LOCK_SUFFIX}"


@contextmanager
def _publish_lock(path: Path, *, exclusive: bool, timeout: float):
    """Hold the publication lock of one record.

    Exclusion, not just ordering: the writer keeps the lock for its whole
    publication, so a reader that gets it can never observe that record between
    the link and the fsync that makes it durable.  Because ``flock`` dies with
    its holder, an acquirable lock means "this record is not being published
    right now" - the reader still has to check the confirmation to learn whether
    the last publication reached the disk.

    The lock is per record, not per directory: ``launch``, ``exec`` and ``exit``
    are independent evidence, and publishing one must never make another read as
    unconfirmed.
    """
    directory = Path(path).parent
    fd = os.open(lock_path(path), os.O_CREAT | os.O_RDWR, 0o600)
    mode = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
    deadline = time.monotonic() + timeout
    try:
        while True:
            try:
                fcntl.flock(fd, mode | fcntl.LOCK_NB)
                break
            except OSError as exc:
                if exc.errno not in (errno.EACCES, errno.EAGAIN):
                    raise EvidenceError(
                        f"evidence directory {directory} cannot be locked: {exc}"
                    ) from exc
                if time.monotonic() >= deadline:
                    raise LockTimeout(
                        f"{path.name} is held by a publisher for {timeout:.2f}s"
                    ) from exc
                time.sleep(_LOCK_POLL)
        yield
    finally:
        # Closing the descriptor releases the lock.  A process that dies instead
        # leaves the file behind but not the lock, which is the point.
        os.close(fd)


def _unlink_quietly(path: Path) -> None:
    try:
        path.unlink()
    except OSError:
        pass


def _write_durably(path: Path, payload: bytes, *, create_only: bool) -> None:
    """Publish ``payload`` at ``path`` only once it is on disk, or raise."""
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        fd = os.open(tmp, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
        try:
            _write_all(fd, payload)
            os.fsync(fd)
        finally:
            os.close(fd)
        if create_only:
            try:
                os.link(tmp, path)  # atomic create-if-absent; never overwrites
            except FileExistsError as exc:
                raise EvidenceExists(f"evidence already exists: {path}") from exc
        else:
            os.replace(tmp, path)
    finally:
        _unlink_quietly(tmp)


def write(path: Path, payload: dict) -> dict:
    """Publish one record durably and confirm its exact bytes.

    Ordering is the point: payload fsync -> link -> directory fsync -> commit
    (fsync -> link -> directory fsync).  A reader therefore never accepts a
    record whose directory entry could still vanish in a crash, and a failed
    publication removes whatever it wrote instead of leaving half evidence.

    The whole publication runs under the record's exclusive publish lock, so no
    reader can accept the record while this writer is still able to revoke it -
    which it does when either directory fsync fails.
    """
    path = Path(path)
    _private_mkdir(path.parent)
    body = json.dumps(payload, sort_keys=True).encode("utf-8") + b"\n"
    digest = hashlib.sha256(body).hexdigest()
    with _publish_lock(path, exclusive=True, timeout=WRITE_LOCK_TIMEOUT):
        created = False
        try:
            _write_durably(path, body, create_only=True)
            created = True
            _fsync_dir(path.parent)
            marker = commit_path(path)
            _write_durably(marker, (digest + "\n").encode("ascii"), create_only=True)
            _fsync_dir(marker.parent)
        except BaseException:
            # Never leave a record that this writer could not confirm.  Only
            # touch what this writer created: a refused duplicate must not
            # delete the evidence that already owned the name.
            if created:
                _unlink_quietly(commit_path(path))
                _unlink_quietly(path)
            raise
    return payload


def read(path: Path, *, kind: str) -> Record:
    """Classify one evidence file without trusting any of its contents.

    The read happens under the record's shared publish lock, so a record that is
    visible while its writer is still inside the publication window - the state
    in which a failed fsync would revoke it - is ``unconfirmed`` rather than
    evidence.  A publication in flight and a lock that cannot be taken are both
    answered the same way: not evidence.
    """
    path = Path(path)
    if not path.parent.is_dir():
        return Record(MISSING, f"no {kind} evidence was recorded")
    try:
        with _publish_lock(path, exclusive=False, timeout=READ_LOCK_TIMEOUT):
            return _classify(path, kind=kind)
    except LockTimeout as exc:
        return Record(UNCONFIRMED, f"{kind} evidence is being published: {exc}")
    except OSError as exc:
        return Record(
            UNCONFIRMED,
            f"{kind} evidence cannot be read safely: {exc}",
        )


def _classify(path: Path, *, kind: str) -> Record:
    """Classify one evidence file while the publish lock is held."""
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        return Record(MISSING, f"no {kind} evidence was recorded")
    except OSError as exc:
        return Record(CORRUPT, f"{kind} evidence is unreadable: {exc}")
    if not raw:
        return Record(CORRUPT, f"{kind} evidence is empty")
    if len(raw) > MAX_BYTES:
        return Record(CORRUPT, f"{kind} evidence exceeds {MAX_BYTES} bytes")
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return Record(CORRUPT, f"{kind} evidence is not valid JSON: {exc}")
    if not isinstance(payload, dict):
        return Record(CORRUPT, f"{kind} evidence is not a JSON object")
    if payload.get("version") != VERSION:
        return Record(CORRUPT, f"{kind} evidence has an unsupported version")
    if payload.get("kind") != kind:
        return Record(CORRUPT, f"{kind} evidence declares kind {payload.get('kind')!r}")
    try:
        marker = commit_path(path).read_text(encoding="ascii").strip()
    except (OSError, UnicodeDecodeError):
        marker = ""
    if not marker:
        return Record(
            UNCONFIRMED,
            f"{kind} evidence is visible but its writer never confirmed that it"
            " reached the disk",
        )
    if marker != hashlib.sha256(raw).hexdigest():
        return Record(
            UNCONFIRMED,
            f"{kind} evidence does not match the confirmation its writer recorded",
        )
    return Record(OK, "", payload)
