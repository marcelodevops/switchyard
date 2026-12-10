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

What a receipt proves, and what it does not.  It is written by the launcher
*before* ``execve``, so it can only ever prove **launch identity** - this
process, at this instant, claimed this job under this tag.  It cannot prove the
worker command itself executed; that is observable only from the outside, as the
child's exit status (the launcher exits ``REFUSED_EXIT`` without exec'ing when
it cannot record a durable receipt).  Callers must not turn ``ok`` into "the
worker ran".

Visibility is not durability.  ``os.replace`` publishes the receipt's name
*before* the directory entry behind it is on disk, and a writer that then fails
its directory fsync unlinks the receipt again.  A reader that equated "the file
is here" with "the launch is recorded durably" could therefore accept evidence
the writer had already revoked.  Publication is coordinated:

* **writer/reader lock.**  The writer holds an exclusive ``flock`` on the
  receipts directory for the whole publication and drops it only after the
  receipt *and* its confirmation are on disk, or after it has removed what it
  could not confirm.  Readers take a shared lock, so they never observe a
  half-published receipt.  The kernel releases a lock when its holder dies,
  which is what makes this coordination crash-safe.
* **confirmation record.**  A free lock says "no publication is in flight"; it
  cannot speak for a writer that crashed between the rename and the fsync.  The
  writer therefore records ``<job>.commit`` - the digest of the exact bytes it
  published - *after* the directory fsync succeeds.  A reader needs both: a
  receipt without a matching confirmation is ``unconfirmed`` - visible, never
  durable - and is quarantined rather than adopted.

A receipt is untrusted input on read.  It may be missing (the launch never
reached the write), truncated (crash or full disk), unconfirmed (the writer died
or failed before it could confirm durability), written by a different launch
(mismatched), or point at a pid that has since been reused (stale).  ``validate``
classifies each of those and callers must treat anything other than ``ok`` as
"identity uncertain": quarantine, never signal, never replay.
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
#: Exit status of the launcher when it refused to become the worker.
REFUSED_EXIT = 78
#: Every receipt is written before ``execve``; the phase is part of the payload
#: so the record itself says what it is evidence for.
PRE_EXEC = "pre-exec"
#: Publication lock inside the receipts directory.  Job ids may not start with
#: ``.``, so this name can never collide with a receipt.
LOCK_NAME = ".publish.lock"
#: How long a reader waits for an in-flight publication before calling the
#: evidence unconfirmed.  Short: the caller polls, and this runs on the event
#: loop.
READ_LOCK_TIMEOUT = 0.02
#: How long the writer waits for another publisher before refusing the launch.
WRITE_LOCK_TIMEOUT = 2.0
_LOCK_POLL = 0.002

#: Verdict values.  Only ``OK`` allows adoption or a transition to ``running``.
OK = "ok"
MISSING = "missing"
CORRUPT = "corrupt"
UNCONFIRMED = "unconfirmed"
STALE = "stale"
MISMATCHED = "mismatched"

#: States a receipt can only reach once the writer confirmed that its directory
#: entry is on disk.  Anything else is not evidence of a launch.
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
    """What the child recorded about itself before it became the worker."""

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
            # A record that does not say which phase it describes cannot be
            # used as launch identity evidence.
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
    """Classification of one receipt file, with the parsed receipt when readable."""

    state: str
    detail: str = ""
    receipt: Receipt | None = None

    @property
    def ok(self) -> bool:
        return self.state == OK

    @property
    def confirmed(self) -> bool:
        """True when the writer proved the evidence is on disk."""
        return self.state in CONFIRMED


def _valid_job_id(job_id: str) -> bool:
    if not job_id or job_id.startswith("."):
        return False
    return set(job_id) <= _JOB_ID_CHARS


def path_for(state_dir: Path, job_id: str) -> Path:
    """Deterministic receipt path, so recovery needs nothing but the job id."""
    if not _valid_job_id(job_id):
        raise ValueError(f"job id {job_id!r} cannot name a launch receipt")
    return Path(state_dir) / DIRNAME / f"{job_id}.json"


def commit_path(path: Path) -> Path:
    """Where the writer records that ``path``'s own directory entry is on disk."""
    return Path(path).with_name(Path(path).name + ".commit")


def launcher_argv() -> list[str]:
    """Command prefix that records the receipt and then execs the worker argv.

    ``-P`` keeps the workspace cwd out of ``sys.path``; the launcher adds the
    repository root itself so it can import this module.
    """
    return [sys.executable, "-P", str(Path(__file__).with_name("launch.py"))]


@contextmanager
def _publish_lock(directory: Path, *, exclusive: bool, timeout: float):
    """Hold the publication lock of one receipts directory.

    Exclusion, not just ordering: the writer keeps it for its whole publication,
    so a reader that gets the lock can never observe a receipt between the
    rename and the fsync that makes it durable.  Because ``flock`` dies with its
    holder, an acquirable lock means "nothing is being published right now" -
    the reader still has to check the confirmation record to learn whether the
    last publication reached the disk.
    """
    directory = Path(directory)
    fd = os.open(directory / LOCK_NAME, os.O_CREAT | os.O_RDWR, 0o600)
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
        # Closing the descriptor releases the lock.  A process that dies instead
        # leaves the file behind but not the lock, which is the point.
        os.close(fd)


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


def _write_durably(path: Path, payload: bytes) -> None:
    """Write and fsync a small file by rename, leaving nothing on failure."""
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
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


def _confirm(path: Path, digest: str) -> None:
    """Record that ``path``'s published bytes are on disk.

    Written only *after* the receipt's directory fsync, so its presence means
    the receipt survived a crash.  Its own durability failure removes both files
    and raises: an unconfirmable receipt is not evidence, and leaving it behind
    would let a later reader accept what this writer refused.
    """
    marker = commit_path(path)
    try:
        _write_durably(marker, (digest + "\n").encode("ascii"))
        _fsync_dir(marker.parent)
    except BaseException:
        _unlink_quietly(marker)
        raise


def _confirmation(path: Path) -> str | None:
    """The digest the writer confirmed for this receipt, if any."""
    try:
        raw = commit_path(path).read_bytes()
    except OSError:
        return None
    try:
        digest = raw.decode("ascii").strip()
    except UnicodeDecodeError:
        return None
    return digest or None


def write(path: Path, *, job_id: str, pid: int, start_token: str, tag: str,
          generation: str) -> Receipt:
    """Atomically and durably create one receipt.

    Order matters, and each step is only reached once the previous one is
    durable: payload fully written and fsynced to a temporary file in the same
    directory, renamed over the final name, the directory fsynced, and only then
    a confirmation record for those exact bytes.  A reader sees either no
    receipt or a confirmed one, and a crash can only leave a stray temporary
    file, never a half receipt.

    Whole publication happens under the directory's exclusive publish lock, so
    no concurrent reader can classify a receipt the writer has not yet
    confirmed.  Any failure - a full disk, a short write, a directory that
    cannot be fsynced, a lock that cannot be taken - removes what was written
    and raises, so a caller can never mistake "the file exists" for "the receipt
    is durable".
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
    payload = (receipt.to_json() + "\n").encode("utf-8")
    digest = hashlib.sha256(payload).hexdigest()
    with _publish_lock(path.parent, exclusive=True, timeout=WRITE_LOCK_TIMEOUT):
        _write_durably(path, payload)
        try:
            _fsync_dir(path.parent)
            if directory_created:
                # A directory created by this launch is only durable once its
                # own entry is on disk too.
                _fsync_dir(path.parent.parent)
            _confirm(path, digest)
        except BaseException:
            # The name is visible but its durability is not established.  Do not
            # leave it for a reader to accept: remove it before refusing.
            _unlink_quietly(path)
            raise
    return receipt


def _classify(path: Path, *, job_id: str | None, tag: str | None,
              generation: str | None, live: bool) -> Verdict:
    """Classify a receipt while the publish lock is held."""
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
    # Visibility first, durability second: the writer publishes the name before
    # the directory entry is on disk, and revokes it when the fsync fails.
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

    ``ok`` additionally requires the writer's durability confirmation, so it is
    never returned for a receipt that is merely visible.  A publication in
    flight, and a receipt whose confirmation is missing or does not describe
    these exact bytes, are ``unconfirmed``: quarantine, never adopt.
    """
    path = Path(path)
    if not path.parent.is_dir():
        return Verdict(MISSING, "no launch receipts directory exists for this job")
    try:
        with _publish_lock(path.parent, exclusive=False, timeout=READ_LOCK_TIMEOUT):
            verdict = _classify(
                path, job_id=job_id, tag=tag, generation=generation, live=live
            )
    except LockTimeout as exc:
        return Verdict(UNCONFIRMED, f"a launch receipt is being published: {exc}")
    if verdict.state == MISSING:
        # Equal entries, different reason: the directory exists, the file does
        # not.  Keep the caller-facing explanation honest either way.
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
