"""Durable, append-only execution evidence for one supervisor job (P1.6c.4a).

The supervisor needs two independent facts about a job, and they must never be
conflated:

* **did the worker command actually start?** - an *exec confirmation*;
* **how did the process that was forked end?** - an *observed termination*.

An exit status alone proves neither.  A child killed between ``fork`` and
``execve`` closes its close-on-exec pipe exactly like a successful ``execve``
does, and reports no errno, so "the pipe closed" and "the worker exited 0" can
both be true of a task that never ran.  This module therefore keeps the two
facts in separate records and lets a reader attribute a termination to the job
only when the exec record says ``confirmed``.  When it says ``ambiguous``, the
termination is still preserved - it really was witnessed - but the outcome stays
``unknown``.

Records live beside the launch receipts of the same supervisor state directory::

    <state_dir>/expectations/<job_id>.json          the launch expectation
    <state_dir>/evidence/<job_id>/{launch,exec,exit,refusal}.json

Publication follows the same "visibility is not durability" protocol as
``receipt.py``, but **per record**: one payload is written to a temporary file
and ``fsync``ed, hard-linked to its final name (``os.link`` fails when the name
already exists, so evidence can never be overwritten or replayed), the directory
is ``fsync``ed, and only then is ``<name>.commit`` written and ``fsync``ed with
the SHA-256 of the exact published bytes.

A record and a confirmation are still not enough on their own: a reader can see
both while the writer is inside the publication window, and that writer must
revoke them if its final ``fsync`` fails.  Each record therefore has its own
``flock`` (``.<record>.lock``) that the writer holds for the whole publication.
Readers take the shared lock, so a publication in flight is answered
``unconfirmed`` instead of being observed half-written.  ``flock`` dies with its
holder, which is what makes the coordination crash-safe.  The lock is per
record, not per directory: publishing ``exec`` must never make a reader of
``exit`` wait or fail.

Reading is bounded and untrusted.  Every record is read through ``O_NOFOLLOW``
with a size cap, and malformed, oversized, unconfirmed, mismatched or
contradictory records fail closed.  :func:`inspect` binds every record to the
launch expectation that was persisted *before* the worker was spawned and to the
``(pid, start_token)`` identities the records carry, and it never upgrades an
absence of evidence into a success.

Deliberately out of scope for this module: spawning a guardian, writing to the
job store, and recovering a job.  It publishes and validates evidence; nothing
here starts a process or decides a job's lifecycle transition.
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
import re
import signal
import stat
import time

VERSION = 1
#: Private subdirectories of the supervisor state directory.
EXPECTATIONS_DIRNAME = "expectations"
EVIDENCE_DIRNAME = "evidence"
COMMIT_SUFFIX = ".commit"
#: One lock per record (``.<record>.lock``); record names never start with
#: ``.``, so a lock can never collide with evidence.
LOCK_SUFFIX = ".lock"
#: A record is a few hundred bytes; anything larger is not one of ours.
MAX_BYTES = 8192
#: How long a reader waits for an in-flight publication before calling the
#: record unconfirmed.  Short: inspection must stay cheap.
READ_LOCK_TIMEOUT = 0.02
#: How long a writer waits for another publisher of the same record.
WRITE_LOCK_TIMEOUT = 2.0
_LOCK_POLL = 0.002
_O_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)
_DIGEST_RE = re.compile(r"[0-9a-f]{64}")

# Record kinds.  The kind is part of the payload, so a record says what it is
# evidence for instead of being inferred from its file name.
EXPECTATION = "expectation"
LAUNCH = "launch"
EXEC = "exec"
EXIT = "exit"
REFUSAL = "refusal"
RECORD_KINDS = frozenset({EXPECTATION, LAUNCH, EXEC, EXIT, REFUSAL})

# How an exec record describes the fork/exec boundary.  ``confirmed`` needs
# positive evidence that the worker image was entered; a close-on-exec pipe that
# merely reached EOF is never enough, because a child killed before ``execve``
# closes it too.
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
#: The child died noiselessly before it could prove anything.
BASIS_CHILD_SIGNALLED = "child_signalled_early"
#: The child never settled the pipe and was killed by the execution deadline.
BASIS_TIMEOUT = "exec_status_timeout"
#: The child wrote something on the exec pipe that is not an errno.
BASIS_UNREADABLE_EXEC_STATUS = "unreadable_exec_status"

#: The only basis each exec value may legitimately carry.  Any other pairing is
#: a contradictory record, not a stronger one.
EXEC_BASES = {
    EXECVE_CONFIRMED: frozenset({BASIS_CHILD_ALIVE, BASIS_CHILD_EXIT}),
    EXECVE_REFUSED: frozenset({BASIS_ERRNO_REPORTED}),
    EXECVE_AMBIGUOUS: frozenset({
        BASIS_CHILD_SIGNALLED, BASIS_TIMEOUT, BASIS_UNREADABLE_EXEC_STATUS,
    }),
}

# Reader verdicts per record.  Only ``OK`` is accepted as evidence; everything
# else fails closed.  ``MISMATCHED`` is durable but bound to a different
# expectation, so its bytes are confirmed and its claim is not.
OK = "ok"
MISSING = "missing"
CORRUPT = "corrupt"
UNCONFIRMED = "unconfirmed"
MISMATCHED = "mismatched"

# Job outcomes.  ``SUCCEEDED``/``FAILED``/``SIGNALLED`` require a confirmed
# exec; ``EXEC_REFUSED``/``REFUSED`` mean no worker task ran; ``INCOMPLETE``
# means a terminal record has not been published yet; ``UNKNOWN`` covers every
# gap and contradiction, and is never a success.
SUCCEEDED = "succeeded"
FAILED = "failed"
SIGNALLED = "signalled"
EXEC_REFUSED = "exec_refused"
REFUSED = "refused"
INCOMPLETE = "incomplete"
UNKNOWN = "unknown"

#: Outcomes backed by durable evidence.  ``INCOMPLETE`` and ``UNKNOWN`` are not.
TERMINAL_OUTCOMES = frozenset({
    SUCCEEDED, FAILED, SIGNALLED, EXEC_REFUSED, REFUSED,
})

_JOB_ID_CHARS = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"
)

#: Distinguishes "no identity was recorded" (``None``) from "an identity was
#: recorded but cannot be trusted" (this sentinel).
_MALFORMED = object()


class EvidenceError(RuntimeError):
    """A record could not be published durably, or is not a valid record."""


class EvidenceExists(EvidenceError):
    """A record with this name was already published; evidence is append-only."""


class LockTimeout(EvidenceError):
    """The publication lock was held by another process for too long."""


@dataclass(frozen=True)
class Record:
    """One classified record file, with its payload when it parsed."""

    kind: str
    state: str
    detail: str = ""
    payload: dict | None = None

    @property
    def ok(self) -> bool:
        return self.state == OK

    @property
    def confirmed(self) -> bool:
        """True when the bytes on disk match the confirmation their writer left."""
        return self.state in (OK, MISMATCHED)


@dataclass(frozen=True)
class Evidence:
    """The validated evidence set of one job, and the outcome it does support."""

    job_id: str
    expectation: Record
    records: dict[str, Record]
    outcome: str = UNKNOWN
    detail: str = ""
    execve: str | None = None
    basis: str | None = None
    termination: dict | None = None

    @property
    def resolved(self) -> bool:
        """True only for an outcome backed by durable evidence."""
        return self.outcome in TERMINAL_OUTCOMES

    @property
    def execution_confirmed(self) -> bool:
        """True only when a witness proved the worker image was entered."""
        return self.execve == EXECVE_CONFIRMED

    @property
    def binding(self) -> dict:
        payload = self.expectation.payload or {}
        return {
            "job_id": payload.get("job_id"),
            "launch_tag": payload.get("launch_tag"),
            "launch_generation": payload.get("launch_generation"),
        }

    def record(self, kind: str) -> Record:
        return self.records.get(kind, Record(kind, MISSING, "no record was read"))

    def to_dict(self) -> dict:
        return {
            "job_id": self.job_id,
            "outcome": self.outcome,
            "detail": self.detail,
            "resolved": self.resolved,
            "execution_confirmed": self.execution_confirmed,
            "execve": self.execve,
            "basis": self.basis,
            "termination": self.termination,
            "binding": self.binding,
            "expectation": {
                "state": self.expectation.state,
                "detail": self.expectation.detail,
            },
            "records": {
                kind: {"state": record.state, "detail": record.detail}
                for kind, record in self.records.items()
            },
        }


def _valid_job_id(job_id) -> bool:
    if not isinstance(job_id, str) or not job_id or job_id.startswith("."):
        return False
    return set(job_id) <= _JOB_ID_CHARS


def _job_dir(state_dir: Path, job_id: str) -> Path:
    if not _valid_job_id(job_id):
        raise ValueError(f"job id {job_id!r} cannot name execution evidence")
    return Path(state_dir) / EVIDENCE_DIRNAME / job_id


def expectation_path(state_dir: Path, job_id: str) -> Path:
    """Where the launch expectation of ``job_id`` is persisted."""
    if not _valid_job_id(job_id):
        raise ValueError(f"job id {job_id!r} cannot name a launch expectation")
    return Path(state_dir) / EXPECTATIONS_DIRNAME / f"{job_id}.json"


def record_path(state_dir: Path, job_id: str, kind: str) -> Path:
    """Where one evidence record of ``job_id`` is published."""
    if kind not in RECORD_KINDS or kind == EXPECTATION:
        raise ValueError(f"{kind!r} is not an evidence record kind")
    return _job_dir(state_dir, job_id) / f"{kind}.json"


def commit_path(path: Path) -> Path:
    """The digest confirmation belonging to ``path``."""
    path = Path(path)
    return path.with_name(path.name + COMMIT_SUFFIX)


def lock_path(path: Path) -> Path:
    """The per-record publication lock belonging to ``path``."""
    path = Path(path)
    return path.parent / f".{path.name}{LOCK_SUFFIX}"


def argv_digest(argv: list[str]) -> str:
    """Stable digest of the exact worker argv an expectation is written for."""
    if not isinstance(argv, list) or not argv:
        raise ValueError("worker argv must be a non-empty list")
    if not all(isinstance(argument, str) for argument in argv):
        raise ValueError("worker argv must contain only strings")
    encoded = json.dumps(argv, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def envelope(
    *, job_id: str, launch_tag: str, launch_generation: str, kind: str,
) -> dict:
    """The fields every record carries, before its own kind-specific content.

    The binding fields are copied from the persisted expectation by the caller,
    so a record can be compared against the authority that predates it.
    """
    return {
        "version": VERSION,
        "kind": kind,
        "job_id": job_id,
        "launch_tag": launch_tag,
        "launch_generation": launch_generation,
        "recorded_at": time.time(),
    }


def write_expectation(
    state_dir: Path,
    *,
    job_id: str,
    launch_tag: str,
    launch_generation: str,
    worker_argv: list[str],
) -> dict:
    """Persist the launch expectation before anything is spawned.

    Everything a later record is judged against lives here: the job id, the
    launch tag and generation, and the digest of the exact worker argv.  The
    expectation is append-only, so a job is never replayed under a new one.
    """
    payload = envelope(
        job_id=job_id, launch_tag=launch_tag,
        launch_generation=launch_generation, kind=EXPECTATION,
    )
    payload["worker_argv_sha256"] = argv_digest(worker_argv)
    payload["created_at"] = payload.pop("recorded_at")
    return write_record(expectation_path(state_dir, job_id), payload)


def _private_mkdir(path: Path) -> None:
    path.mkdir(parents=True, mode=0o700, exist_ok=True)
    os.chmod(path, 0o700)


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


def _unlink_quietly(path: Path) -> None:
    try:
        path.unlink()
    except OSError:
        pass


@contextmanager
def _publish_lock(
    path: Path, *, exclusive: bool, timeout: float, create: bool = True,
):
    """Hold the publication lock of one record.

    Exclusion, not just ordering: the writer keeps the lock for its whole
    publication, so a reader that gets it can never observe that record between
    the link and the ``fsync`` that makes it durable.  Because ``flock`` dies
    with its holder, an acquirable lock means "this record is not being
    published right now" - the reader still has to check the confirmation to
    learn whether the last publication reached the disk.

    Only a writer passes ``create=True``.  A reader must never add files to the
    evidence it inspects, so it opens the lock read-only and *without* creating
    it: sealed or read-only evidence directories stay readable, and a read-only
    inspection cannot be mistaken for a mutation.  A writer creates its lock
    before any of its bytes can become visible, so a lock that does not exist
    means no publication of this record has started; the reader is then handed
    ``False`` and must re-check for a publisher that began while it read.
    """
    lock = lock_path(path)
    if os.path.islink(lock):
        raise EvidenceError("the evidence publish lock must not be a symlink")
    flags = os.O_RDONLY | _O_NOFOLLOW
    if create:
        flags |= os.O_CREAT | os.O_RDWR
    try:
        fd = os.open(lock, flags, 0o600)
    except FileNotFoundError:
        if create:
            raise
        yield False
        return
    mode = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
    deadline = time.monotonic() + timeout
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise EvidenceError(f"evidence publish lock {lock} is not a file")
        while True:
            try:
                fcntl.flock(fd, mode | fcntl.LOCK_NB)
                break
            except OSError as exc:
                if exc.errno not in (errno.EACCES, errno.EAGAIN):
                    raise EvidenceError(
                        f"evidence directory {lock.parent} cannot be locked: {exc}"
                    ) from exc
                if time.monotonic() >= deadline:
                    raise LockTimeout(
                        f"{Path(path).name} is held by a publisher for"
                        f" {timeout:.2f}s"
                    ) from exc
                time.sleep(_LOCK_POLL)
        yield True
    finally:
        # Closing the descriptor releases the lock.  A process that dies instead
        # leaves the file behind but not the lock, which is the point.
        os.close(fd)


def _write_durably(path: Path, payload: bytes, *, create_only: bool) -> None:
    """Publish ``payload`` at ``path`` only once it is on disk, or raise."""
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        fd = os.open(
            tmp, os.O_CREAT | os.O_WRONLY | os.O_TRUNC | _O_NOFOLLOW, 0o600
        )
        try:
            _write_all(fd, payload)
            os.fsync(fd)
        finally:
            os.close(fd)
        if create_only:
            try:
                os.link(tmp, path)  # atomic create-if-absent; never overwrites
            except FileExistsError as exc:
                raise EvidenceExists(
                    f"evidence already exists and is append-only: {path}"
                ) from exc
        else:  # pragma: no cover - only confirmations are created, never replaced
            os.replace(tmp, path)
    finally:
        _unlink_quietly(tmp)


def _confirm(path: Path, digest: str) -> None:
    """Record the digest of the bytes that just became durable."""
    marker = commit_path(path)
    try:
        _write_durably(marker, (digest + "\n").encode("ascii"), create_only=True)
        _fsync_dir(marker.parent)
    except BaseException:
        _unlink_quietly(marker)
        raise


def _validate_payload(payload: dict) -> None:
    """Refuse to publish a record that could never be read back as evidence."""
    if not isinstance(payload, dict):
        raise EvidenceError("an evidence record must be a JSON object")
    if payload.get("version") != VERSION:
        raise EvidenceError(
            f"unsupported evidence version {payload.get('version')!r}"
        )
    kind = payload.get("kind")
    if kind not in RECORD_KINDS:
        raise EvidenceError(f"{kind!r} is not an evidence record kind")
    if not _valid_job_id(payload.get("job_id")):
        raise EvidenceError("evidence job id is missing or cannot name evidence")
    for name in ("launch_tag", "launch_generation"):
        value = payload.get(name)
        if not isinstance(value, str) or not value:
            raise EvidenceError(f"evidence {name} is missing or empty")


def write_record(path: Path, payload: dict) -> dict:
    """Publish one append-only record durably and confirm its exact bytes.

    Ordering is the point: payload ``fsync`` -> link -> directory ``fsync`` ->
    commit (``fsync`` -> link -> directory ``fsync``).  A reader therefore never
    accepts a record whose directory entry could still vanish in a crash.  On
    any failure this writer removes only what it created, so a failed
    publication leaves no half evidence behind - and a duplicate write never
    deletes the record that already owned the name.
    """
    path = Path(path)
    _validate_payload(payload)
    body = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    body += b"\n"
    if len(body) > MAX_BYTES:
        raise EvidenceError(
            f"evidence record would exceed the {MAX_BYTES} byte bound"
        )
    digest = hashlib.sha256(body).hexdigest()
    directory_created = not path.parent.exists()
    _private_mkdir(path.parent)
    with _publish_lock(path, exclusive=True, timeout=WRITE_LOCK_TIMEOUT):
        created = False
        try:
            _write_durably(path, body, create_only=True)
            created = True
            _fsync_dir(path.parent)
            if directory_created:
                _fsync_dir(path.parent.parent)
            _confirm(path, digest)
        except BaseException:
            # Never leave a record this writer could not confirm.
            if created:
                _unlink_quietly(commit_path(path))
                _unlink_quietly(path)
            raise
    return payload


def _read_regular_bytes(path: Path) -> bytes:
    """Read at most ``MAX_BYTES`` + 1 from a regular file, refusing symlinks.

    ``O_NONBLOCK`` bounds the *open*, not the read: a record path replaced by a
    FIFO would otherwise block the reader forever waiting for a writer that
    evidence never has.  With it, the open returns at once and the type check
    below still runs before a single byte is read, so a non-regular file is
    refused instead of being drained.
    """
    fd = os.open(path, os.O_RDONLY | _O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise OSError(errno.EINVAL, "not a regular file")
        chunks: list[bytes] = []
        total = 0
        while total <= MAX_BYTES:
            chunk = os.read(fd, MAX_BYTES + 1 - total)
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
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


def read_record(path: Path, *, kind: str) -> Record:
    """Classify one evidence file without trusting any of its contents.

    The read happens under the record's shared publish lock, so a record that is
    visible while its writer is still inside the publication window - the state
    in which a failed ``fsync`` would revoke it - is ``unconfirmed`` rather than
    evidence.  A publication in flight and a lock that cannot be taken are
    answered the same way: not evidence.

    Reading never creates the lock: a writer creates it before its bytes can be
    seen, so when it is absent nothing has been published yet.  The record is
    then classified without a lock and the lock is probed again - a publisher
    that started meanwhile is visible there and makes the read repeat itself
    under the shared lock.  This keeps sealed, read-only evidence readable.
    """
    if kind not in RECORD_KINDS:
        raise ValueError(f"{kind!r} is not an evidence record kind")
    path = Path(path)
    parent = path.parent
    if parent.is_symlink():
        return Record(kind, CORRUPT, f"the {kind} evidence directory is a symlink")
    if not parent.is_dir():
        return Record(kind, MISSING, f"no {kind} evidence was recorded")
    try:
        with _publish_lock(
            path, exclusive=False, timeout=READ_LOCK_TIMEOUT, create=False,
        ) as held:
            record = _classify(path, kind=kind)
        if not held and os.path.lexists(lock_path(path)):
            # A publisher started while this record was read unlocked.  Its
            # lock outlives its publication, so it is safe to repeat the read
            # under it: a revocation from that publisher cannot slip past.
            with _publish_lock(path, exclusive=False, timeout=READ_LOCK_TIMEOUT):
                record = _classify(path, kind=kind)
        return record
    except LockTimeout as exc:
        return Record(kind, UNCONFIRMED, f"{kind} evidence is being published: {exc}")
    except (EvidenceError, OSError) as exc:
        return Record(
            kind, UNCONFIRMED, f"{kind} evidence cannot be read safely: {exc}"
        )


def _classify(path: Path, *, kind: str) -> Record:
    """Classify one record while its publish lock is held."""
    try:
        raw = _read_regular_bytes(path)
    except FileNotFoundError:
        return Record(kind, MISSING, f"no {kind} evidence was recorded")
    except OSError as exc:
        return Record(kind, CORRUPT, f"{kind} evidence is unreadable: {exc}")
    if not raw:
        return Record(kind, CORRUPT, f"{kind} evidence is empty")
    if len(raw) > MAX_BYTES:
        return Record(kind, CORRUPT, f"{kind} evidence exceeds {MAX_BYTES} bytes")
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return Record(kind, CORRUPT, f"{kind} evidence is not valid JSON: {exc}")
    if not isinstance(payload, dict):
        return Record(kind, CORRUPT, f"{kind} evidence is not a JSON object")
    if payload.get("version") != VERSION:
        return Record(kind, CORRUPT, f"{kind} evidence has an unsupported version")
    if payload.get("kind") != kind:
        return Record(
            kind, CORRUPT, f"{kind} evidence declares kind {payload.get('kind')!r}"
        )
    if not _valid_job_id(payload.get("job_id")):
        return Record(kind, CORRUPT, f"{kind} evidence has no usable job id")
    for name in ("launch_tag", "launch_generation"):
        value = payload.get(name)
        if not isinstance(value, str) or not value:
            return Record(kind, CORRUPT, f"{kind} evidence has no usable {name}")
    marker = _confirmation(path)
    if marker is None:
        return Record(
            kind, UNCONFIRMED,
            f"{kind} evidence is visible but its writer never confirmed that it"
            " reached the disk",
        )
    if marker != hashlib.sha256(raw).hexdigest():
        return Record(
            kind, UNCONFIRMED,
            f"{kind} evidence does not match the confirmation its writer recorded",
        )
    return Record(kind, OK, "", payload)


def _identity(value) -> dict | None | object:
    """A normalized ``(pid, start_token)`` identity, ``None``, or ``_MALFORMED``."""
    if value is None:
        return None
    if not isinstance(value, dict):
        return _MALFORMED
    pid = value.get("pid")
    token = value.get("start_token")
    if type(pid) is not int or pid <= 0:
        return _MALFORMED
    if not isinstance(token, str) or not token:
        return _MALFORMED
    tag = value.get("tag")
    if tag is not None and not isinstance(tag, str):
        return _MALFORMED
    return {"pid": pid, "start_token": token, "tag": tag}


def _same_identity(left, right) -> bool:
    """Compare normalized identities.  Absence equals absence, nothing else."""
    if left is None or right is None:
        return left is None and right is None
    if left is _MALFORMED or right is _MALFORMED:
        return False
    return (
        left["pid"] == right["pid"]
        and left["start_token"] == right["start_token"]
    )


def _termination(value) -> dict | None:
    """The witnessed termination, or None when the claim is not decodable."""
    if not isinstance(value, dict):
        return None
    outcome = value.get("outcome")
    if outcome == "exited":
        code = value.get("exit_code")
        if type(code) is not int or not 0 <= code <= 255:
            return None
        return {"outcome": "exited", "exit_code": code}
    if outcome == "signalled":
        number = value.get("signal")
        if type(number) is not int or not 1 <= number < signal.NSIG:
            return None
        return {
            "outcome": "signalled",
            "signal": number,
            "core_dumped": bool(value.get("core_dumped")),
        }
    return None


def _binding_mismatch(record: Record, expectation: Record, kind: str) -> str | None:
    """Compare a record's envelope against the persisted launch expectation."""
    expected = expectation.payload or {}
    actual = record.payload or {}
    for key in ("job_id", "launch_tag", "launch_generation"):
        if actual.get(key) != expected.get(key):
            return (
                f"the {kind} record disagrees with the launch expectation on {key}"
            )
    return None


def _bound_record(record: Record, expectation: Record, kind: str) -> Record:
    """Refuse a durable record whose envelope belongs to another launch."""
    if not record.ok:
        return record
    mismatch = _binding_mismatch(record, expectation, kind)
    if mismatch is None:
        return record
    return Record(kind, MISMATCHED, mismatch, record.payload)


def _evidence(
    job_id: str,
    expectation: Record,
    records: dict[str, Record],
    *,
    outcome: str,
    detail: str,
    execve: str | None = None,
    basis: str | None = None,
    termination: dict | None = None,
) -> Evidence:
    return Evidence(
        job_id=job_id, expectation=expectation, records=records, outcome=outcome,
        detail=detail, execve=execve, basis=basis, termination=termination,
    )


def _observed_termination(exit_record: Record, guardian, worker) -> dict | None:
    """The witnessed termination, but only if this exit record belongs to the job."""
    if not exit_record.ok:
        return None
    payload = exit_record.payload or {}
    if not _same_identity(_identity(payload.get("guardian")), guardian):
        return None
    if not _same_identity(_identity(payload.get("worker")), worker):
        return None
    return _termination(payload.get("termination"))


def inspect(state_dir: Path, job_id: str) -> Evidence:
    """Validate the evidence of ``job_id`` and report what it actually proves.

    Nothing here is trusted on its own: every record must be durably confirmed,
    bound to the launch expectation persisted before the spawn, and consistent
    with the identities recorded by the process that witnessed it.  Gaps stay
    ``incomplete`` and contradictions or ambiguity stay ``unknown``; execution
    is only ever reported as confirmed on a positive witness.
    """
    label = job_id if isinstance(job_id, str) else repr(job_id)
    if not _valid_job_id(job_id):
        detail = f"job id {label!r} cannot name execution evidence"
        return _evidence(
            label, Record(EXPECTATION, MISSING, detail), {},
            outcome=UNKNOWN, detail=detail,
        )
    state_dir = Path(state_dir)
    expectation = read_record(expectation_path(state_dir, job_id), kind=EXPECTATION)
    records = {
        kind: read_record(record_path(state_dir, job_id, kind), kind=kind)
        for kind in RECORD_KINDS
        if kind != EXPECTATION
    }
    if not expectation.ok:
        return _evidence(
            job_id, expectation, records, outcome=UNKNOWN,
            detail="the launch expectation is not usable"
            f" ({expectation.state}): {expectation.detail}",
        )
    expectation_payload = expectation.payload or {}
    if expectation_payload.get("job_id") != job_id:
        return _evidence(
            job_id, expectation, records, outcome=UNKNOWN,
            detail="the launch expectation names a different job",
        )
    digest = expectation_payload.get("worker_argv_sha256")
    if not isinstance(digest, str) or _DIGEST_RE.fullmatch(digest) is None:
        return _evidence(
            job_id, expectation, records, outcome=UNKNOWN,
            detail="the launch expectation does not carry a usable worker command"
            " digest",
        )
    records = {
        kind: _bound_record(record, expectation, kind)
        for kind, record in records.items()
    }

    launch = records[LAUNCH]
    refusal = records[REFUSAL]
    if launch.state == MISMATCHED:
        return _evidence(
            job_id, expectation, records, outcome=UNKNOWN, detail=launch.detail
        )
    if refusal.state == MISMATCHED:
        return _evidence(
            job_id, expectation, records, outcome=UNKNOWN, detail=refusal.detail
        )
    if refusal.ok and launch.ok:
        return _evidence(
            job_id, expectation, records, outcome=UNKNOWN,
            detail="the job has both a refusal and a launch record, so its"
            " evidence contradicts itself",
        )
    if not launch.ok:
        if refusal.ok:
            return _evidence(
                job_id, expectation, records, outcome=REFUSED,
                detail="the launch was refused at preflight; no worker task ran",
            )
        if refusal.state in (MISSING, UNCONFIRMED):
            # Nothing durable has been published that would end this job yet,
            # so the absence is a gap to wait on, not a contradiction.
            unpublished = launch.state in (MISSING, UNCONFIRMED)
            return _evidence(
                job_id, expectation, records,
                outcome=INCOMPLETE if unpublished else UNKNOWN,
                detail="the launch is not established"
                f" ({launch.state}): {launch.detail}",
            )
        return _evidence(
            job_id, expectation, records, outcome=UNKNOWN,
            detail="the refusal record is not usable"
            f" ({refusal.state}): {refusal.detail}",
        )

    if (launch.payload or {}).get("worker_argv_sha256") != digest:
        return _evidence(
            job_id, expectation, records, outcome=UNKNOWN,
            detail="the launch record's worker command digest differs from the"
            " launch expectation",
        )
    guardian = _identity((launch.payload or {}).get("guardian"))
    if not isinstance(guardian, dict):
        return _evidence(
            job_id, expectation, records, outcome=UNKNOWN,
            detail="the launch record does not carry a complete guardian identity",
        )

    exec_record = records[EXEC]
    if not exec_record.ok:
        detail = (
            f"exec confirmation is not established ({exec_record.state}):"
            f" {exec_record.detail}"
        )
        outcome = INCOMPLETE if exec_record.state in (MISSING, UNCONFIRMED) else UNKNOWN
        return _evidence(
            job_id, expectation, records, outcome=outcome, detail=detail
        )
    exec_payload = exec_record.payload or {}
    if not _same_identity(_identity(exec_payload.get("guardian")), guardian):
        return _evidence(
            job_id, expectation, records, outcome=UNKNOWN,
            detail="the exec record names a different guardian than the launch"
            " record",
        )
    execve = exec_payload.get("execve")
    basis = exec_payload.get("basis")
    allowed = EXEC_BASES.get(execve) if isinstance(execve, str) else None
    if allowed is None:
        return _evidence(
            job_id, expectation, records, outcome=UNKNOWN,
            detail=f"the exec outcome {execve!r} is not a recognized value",
        )
    if not isinstance(basis, str) or basis not in allowed:
        return _evidence(
            job_id, expectation, records, outcome=UNKNOWN,
            detail=f"the exec record claims {execve!r} on a contradictory basis"
            f" {basis!r}",
        )

    worker = _identity(exec_payload.get("worker"))
    exit_record = records[EXIT]
    if execve == EXECVE_REFUSED:
        if exit_record.ok:
            return _evidence(
                job_id, expectation, records, outcome=UNKNOWN, execve=execve,
                basis=basis,
                detail="an exit record exists for a worker whose execve was"
                " refused, so its evidence contradicts itself",
            )
        return _evidence(
            job_id, expectation, records, outcome=EXEC_REFUSED, execve=execve,
            basis=basis,
            detail="the worker command could not be executed; the worker task"
            " never ran",
        )
    if execve == EXECVE_AMBIGUOUS:
        # Execution was never confirmed, so no termination may name this job's
        # outcome.  The termination itself is preserved as evidence only.
        termination = _observed_termination(exit_record, guardian, worker)
        detail = (
            f"execution is ambiguous ({basis}): the exec pipe closed without"
            " proving that the worker command was entered"
        )
        if exit_record.ok and (exit_record.payload or {}).get("execution_timed_out") is True:
            detail += "; guardian execution deadline exceeded"
        if termination is not None:
            observed = termination.get("signal") or termination.get("exit_code")
            detail += (
                f"; the observed termination ({termination.get('outcome')}"
                f" {observed}) is preserved but cannot be attributed to the"
                " worker task"
            )
        return _evidence(
            job_id, expectation, records, outcome=UNKNOWN, execve=execve,
            basis=basis, termination=termination, detail=detail,
        )

    if not isinstance(worker, dict):
        return _evidence(
            job_id, expectation, records, outcome=UNKNOWN, execve=execve,
            basis=basis,
            detail="the exec record does not carry a complete worker identity",
        )
    if not exit_record.ok:
        detail = (
            f"the worker termination is not established ({exit_record.state}):"
            f" {exit_record.detail}"
        )
        outcome = INCOMPLETE if exit_record.state in (MISSING, UNCONFIRMED) else UNKNOWN
        return _evidence(
            job_id, expectation, records, outcome=outcome, execve=execve,
            basis=basis, detail=detail,
        )
    exit_payload = exit_record.payload or {}
    if not _same_identity(_identity(exit_payload.get("guardian")), guardian):
        return _evidence(
            job_id, expectation, records, outcome=UNKNOWN, execve=execve,
            basis=basis,
            detail="the exit record names a different guardian than the launch"
            " record",
        )
    if not _same_identity(_identity(exit_payload.get("worker")), worker):
        return _evidence(
            job_id, expectation, records, outcome=UNKNOWN, execve=execve,
            basis=basis,
            detail="the exit record describes a different worker than the exec"
            " record",
        )
    termination = _termination(exit_payload.get("termination"))
    if termination is None:
        return _evidence(
            job_id, expectation, records, outcome=UNKNOWN, execve=execve,
            basis=basis,
            detail="the exit record does not contain a usable termination outcome",
        )
    if termination["outcome"] == "exited":
        code = termination["exit_code"]
        if code == 0:
            return _evidence(
                job_id, expectation, records, outcome=SUCCEEDED, execve=execve,
                basis=basis, termination=termination,
                detail="the worker executed and exited 0",
            )
        return _evidence(
            job_id, expectation, records, outcome=FAILED, execve=execve,
            basis=basis, termination=termination,
            detail=f"the worker executed and exited {code}",
        )
    number = termination["signal"]
    detail = f"the worker was terminated by signal {number}"
    if termination.get("core_dumped"):
        detail += " (core dumped)"
    return _evidence(
        job_id, expectation, records, outcome=SIGNALLED, execve=execve,
        basis=basis, termination=termination, detail=detail,
    )
