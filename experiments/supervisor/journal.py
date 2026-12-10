"""Private SQLite journal, supervisor lock and heartbeat, for the prototype.

This deliberately duplicates a *small* part of ``switchyard.job_store`` instead
of importing it: the research prototype must not modify or depend on the
production store that another branch owns.
"""
from __future__ import annotations

from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import sqlite3
import time

TERMINAL = frozenset({
    "succeeded", "failed", "interrupted", "unknown", "orphaned", "reconciled",
})
#: An outcome that stopped being observable but is *not* established: the
#: worker may have run, may still have descendants alive, may have half-written
#: its workspace.  Only an operator may resolve one of these.
UNRESOLVED = frozenset({"unknown", "interrupted", "orphaned"})
#: Every state that still owns its workspace reservation.  Released only by an
#: established outcome (``succeeded``/``failed``) or by operator reconciliation.
QUARANTINED = frozenset({"queued", "running"}) | UNRESOLVED
#: Only an outcome that is actually established may be dropped from the journal.
FORGETTABLE = frozenset({"succeeded", "failed", "reconciled"})
#: Operator reconciliation decisions, aligned with the production CLI (PR #4).
RECONCILIATION_DECISIONS = (
    "confirmed_stopped", "abandoned", "completed_externally",
)
MAX_EVIDENCE = 32_768
MAX_REASON = 32_768
#: SQL predicate for "this job still owns its workspace reservation".
#: Derived from ``QUARANTINED`` so the state model has one definition; state is
#: the only input, so a restarted supervisor rebuilds exactly the same set.
_QUARANTINED_SQL = ",".join(f"'{state}'" for state in sorted(QUARANTINED))
RESERVATION_SQL = f"forgotten=0 AND state IN ({_QUARANTINED_SQL})"

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    job_id TEXT PRIMARY KEY,
    worker TEXT NOT NULL,
    workspace TEXT NOT NULL,
    root TEXT NOT NULL,
    prompt TEXT NOT NULL,
    argv TEXT NOT NULL,
    state TEXT NOT NULL,
    log_path TEXT NOT NULL,
    exit_code INTEGER,
    pgid INTEGER,
    worker_pid INTEGER,
    worker_start TEXT,
    worker_tag TEXT,
    receipt TEXT,
    receipt_state TEXT,
    launch_tag TEXT,
    launch_generation TEXT,
    deadline_at REAL,
    generation TEXT NOT NULL,
    acknowledged INTEGER NOT NULL DEFAULT 0,
    forgotten INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY,
    job_id TEXT NOT NULL,
    state TEXT NOT NULL,
    timestamp TEXT NOT NULL,
    reason TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS generations (
    generation TEXT PRIMARY KEY,
    pid INTEGER NOT NULL,
    start_token TEXT NOT NULL,
    started_at TEXT NOT NULL,
    stopped_at TEXT,
    stop_reason TEXT
);
CREATE TABLE IF NOT EXISTS reconciliations (
    seq INTEGER PRIMARY KEY,
    job_id TEXT NOT NULL UNIQUE,
    prior_state TEXT NOT NULL,
    decision TEXT NOT NULL,
    evidence TEXT NOT NULL,
    reason TEXT NOT NULL,
    reconciled_at TEXT NOT NULL
);
"""


#: Columns added after the first prototype journals existed.  ``CREATE TABLE IF
#: NOT EXISTS`` does not widen an existing table, so they are added explicitly.
#: ``launch_tag``/``launch_generation`` are the *expectations* the supervisor
#: persisted before spawning.  Rows from older journals migrate with NULL here,
#: which is precisely "insufficient identity evidence": they are quarantined
#: rather than adopted.
MIGRATIONS = (
    ("receipt", "TEXT"), ("receipt_state", "TEXT"),
    ("launch_tag", "TEXT"), ("launch_generation", "TEXT"),
)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class JournalError(RuntimeError):
    pass


def _check_private_dir(path: Path) -> None:
    mode = path.stat().st_mode & 0o777
    if mode & 0o077:
        raise JournalError(f"state directory must be private (chmod 700): {path}")


def _bounded_text(value, name: str, limit: int = MAX_REASON) -> str:
    """Operator-supplied free text: non-empty, bounded, never silently trimmed."""
    if not isinstance(value, str) or not value.strip():
        raise JournalError(f"{name} must be a non-empty string")
    if len(value.encode("utf-8")) > limit:
        raise JournalError(f"{name} exceeds {limit} UTF-8 bytes")
    return value


class Journal:
    """One supervisor owns the journal; the flock makes that explicit."""

    def __init__(self, state_dir: Path, name: str = "journal.sqlite3"):
        self.state_dir = Path(state_dir).expanduser().resolve()
        self.state_dir.mkdir(parents=True, mode=0o700, exist_ok=True)
        _check_private_dir(self.state_dir)
        self.path = self.state_dir / name
        self.lock_path = self.state_dir / "supervisor.lock"
        self._lock = os.fdopen(
            os.open(self.lock_path, os.O_CREAT | os.O_RDWR, 0o600), "r+b"
        )
        try:
            fcntl.flock(self._lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            self._lock.close()
            raise JournalError(
                "another supervisor owns this state directory"
            ) from exc
        try:
            self.db = sqlite3.connect(self.path)
            os.chmod(self.path, 0o600)
            self.db.row_factory = sqlite3.Row
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute("PRAGMA synchronous=FULL")
            self.db.executescript(SCHEMA)
            self._migrate()
        except BaseException:
            self._lock.close()
            raise

    def _migrate(self) -> None:
        present = {row["name"] for row in self.db.execute("PRAGMA table_info(jobs)")}
        with self.db:
            for name, declaration in MIGRATIONS:
                if name not in present:
                    self.db.execute(
                        f"ALTER TABLE jobs ADD COLUMN {name} {declaration}"
                    )

    # -- lifecycle ---------------------------------------------------------
    def close(self) -> None:
        self.db.close()
        self._lock.close()

    def unlock_check(self) -> bool:
        """Diagnostics only: True while this process still holds the lock."""
        try:
            fcntl.flock(self._lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        return False

    def register_generation(self, generation: str, pid: int, start: str) -> None:
        with self.db:
            self.db.execute(
                "INSERT INTO generations(generation,pid,start_token,started_at)"
                " VALUES (?,?,?,?)",
                (generation, pid, start, utc_now()),
            )

    def close_generation(self, generation: str, reason: str) -> None:
        with self.db:
            self.db.execute(
                "UPDATE generations SET stopped_at=?, stop_reason=?"
                " WHERE generation=? AND stopped_at IS NULL",
                (utc_now(), reason, generation),
            )

    # -- jobs --------------------------------------------------------------
    def create(self, *, job_id, worker, workspace, root, prompt, argv,
               log_path, deadline_at, generation, launch_tag,
               launch_generation) -> None:
        """Persist the job *and* the launch it will be given, in one transaction.

        ``launch_tag``/``launch_generation`` are generated before the spawn and
        written here, so every launch has an authority that predates it: the
        receipt is compared against these values during submission and on every
        later recovery, instead of against whatever the receipt itself claims.
        ``launch_generation`` is never updated afterwards, while ``generation``
        keeps tracking the supervisor that currently owns the job.  Both may be
        ``None`` only when loading a record that predates this column; no new
        job is created that way.
        """
        timestamp = utc_now()
        with self.db:
            self.db.execute(
                """INSERT INTO jobs (job_id,worker,workspace,root,prompt,argv,state,
                       log_path,deadline_at,generation,launch_tag,
                       launch_generation,created_at,updated_at)
                   VALUES (?,?,?,?,?,?,'queued',?,?,?,?,?,?,?)""",
                (job_id, worker, workspace, str(root), prompt, json.dumps(argv),
                 str(log_path), deadline_at, generation, launch_tag,
                 launch_generation, timestamp, timestamp),
            )
            self._event(
                job_id, "queued", timestamp,
                f"accepted before launch; expected launch tag {launch_tag!r}"
                f" from generation {launch_generation!r}",
            )

    def _event(self, job_id, state, timestamp, reason):
        self.db.execute(
            "INSERT INTO events(job_id,state,timestamp,reason) VALUES (?,?,?,?)",
            (job_id, state, timestamp, reason),
        )

    def transition(self, job_id, state, *, reason="", generation=None,
                   exit_code=None, pgid=None, worker_pid=None,
                   worker_start=None, worker_tag=None, acknowledged=None,
                   receipt=None, receipt_state=None) -> None:
        timestamp = utc_now()
        assignments = ["state=?", "updated_at=?"]
        values: list = [state, timestamp]
        for column, value in (
            ("exit_code", exit_code), ("pgid", pgid), ("worker_pid", worker_pid),
            ("worker_start", worker_start), ("worker_tag", worker_tag),
            ("acknowledged", acknowledged), ("generation", generation),
            ("receipt", receipt), ("receipt_state", receipt_state),
        ):
            if value is not None:
                assignments.append(f"{column}=?")
                values.append(value)
        values.append(job_id)
        with self.db:
            self.db.execute(
                f"UPDATE jobs SET {', '.join(assignments)} WHERE job_id=?", values
            )
            self._event(job_id, state, timestamp, reason)

    def get(self, job_id) -> sqlite3.Row | None:
        return self.db.execute(
            "SELECT * FROM jobs WHERE job_id=?", (job_id,)
        ).fetchone()

    def visible(self) -> list[sqlite3.Row]:
        return self.db.execute(
            "SELECT * FROM jobs WHERE forgotten=0 ORDER BY created_at"
        ).fetchall()

    def unresolved(self) -> list[sqlite3.Row]:
        return self.db.execute(
            "SELECT * FROM jobs WHERE forgotten=0 AND state IN ('queued','running')"
            " ORDER BY created_at"
        ).fetchall()

    def reservations(self) -> list[sqlite3.Row]:
        """Every job that still owns a workspace reservation, oldest first.

        Covers ``queued``, ``running`` and every unresolved outcome
        (``unknown``, ``interrupted``, ``orphaned``).  Such a job keeps its
        reservation across any number of supervisor restarts until an operator
        reconciles it.  Several jobs may legitimately hold the same workspace,
        so callers must bind each reservation to its job id.
        """
        return self.db.execute(
            f"SELECT * FROM jobs WHERE {RESERVATION_SQL} ORDER BY created_at"
        ).fetchall()

    def history(self, job_id) -> list[dict]:
        return [
            dict(row) for row in self.db.execute(
                "SELECT state,timestamp,reason FROM events WHERE job_id=?"
                " ORDER BY seq", (job_id,),
            )
        ]

    def forget(self, job_id) -> None:
        """Hide a *resolved* job.  Unresolved jobs must be acknowledged first."""
        row = self.get(job_id)
        if row is None:
            raise JournalError(f"unknown job: {job_id}")
        if row["state"] not in FORGETTABLE:
            raise JournalError(
                f"refusing to forget job {job_id} in state {row['state']!r}:"
                " only succeeded or failed jobs can be forgotten"
            )
        with self.db:
            self.db.execute("UPDATE jobs SET forgotten=1 WHERE job_id=?", (job_id,))

    def reconcile(self, job_id: str, decision: str, evidence: str, reason: str,
                  *, confirm_worker_stopped: bool = False) -> dict:
        """Atomically record operator reconciliation of an unresolved outcome.

        Releasing a quarantined workspace is a human decision, so the caller
        must attest that the worker *and its descendants* are no longer
        executing and supply the evidence for that attestation.  The state
        becomes ``reconciled``, which is not quarantined, so the reservation is
        released by the same COMMIT that stores the audit record.  Nothing is
        replayed and no outcome (success or failure) is asserted.
        """
        if type(confirm_worker_stopped) is not bool or not confirm_worker_stopped:
            raise JournalError(
                "explicit operator attestation that the worker and its descendants"
                " have stopped is required"
            )
        if not isinstance(decision, str) or decision not in RECONCILIATION_DECISIONS:
            raise JournalError(
                "decision must be one of: " + ", ".join(RECONCILIATION_DECISIONS)
            )
        evidence = _bounded_text(evidence, "evidence", MAX_EVIDENCE)
        reason = _bounded_text(reason, "reason", MAX_REASON)
        timestamp = utc_now()
        try:
            with self.db:
                row = self.db.execute(
                    "SELECT state FROM jobs WHERE job_id=?", (job_id,)
                ).fetchone()
                if row is None:
                    raise JournalError(f"unknown job: {job_id}")
                prior_state = row["state"]
                if prior_state == "reconciled":
                    raise JournalError(f"job {job_id} is already reconciled")
                if prior_state not in UNRESOLVED:
                    raise JournalError(
                        f"job in state {prior_state!r} cannot be reconciled;"
                        " only unknown, interrupted or orphaned jobs can be"
                    )
                self.db.execute(
                    "UPDATE jobs SET state='reconciled', updated_at=? WHERE job_id=?",
                    (timestamp, job_id),
                )
                self._event(
                    job_id, "reconciled", timestamp, f"{decision}: {reason}"
                )
                self.db.execute(
                    "INSERT INTO reconciliations(job_id,prior_state,decision,"
                    "evidence,reason,reconciled_at) VALUES (?,?,?,?,?,?)",
                    (job_id, prior_state, decision, evidence, reason, timestamp),
                )
        except sqlite3.Error as exc:
            raise JournalError(f"journal write failed: {exc}") from exc
        return {
            "job_id": job_id,
            "prior_state": prior_state,
            "decision": decision,
            "evidence": evidence,
            "reason": reason,
            "reconciled_at": timestamp,
        }

    def reconciliation(self, job_id: str) -> dict | None:
        row = self.db.execute(
            "SELECT prior_state,decision,evidence,reason,reconciled_at"
            " FROM reconciliations WHERE job_id=?", (job_id,),
        ).fetchone()
        return dict(row) if row is not None else None

    def count_live(self) -> int:
        return self.db.execute(
            "SELECT COUNT(*) FROM jobs WHERE forgotten=0"
        ).fetchone()[0]


class Heartbeat:
    """Atomic heartbeat file: lets any client prove the supervisor is alive.

    The lock file already excludes a second supervisor; the heartbeat adds a
    freshness signal so a wedged supervisor is distinguishable from a busy one.
    """

    def __init__(self, state_dir: Path):
        self.path = Path(state_dir) / "heartbeat.json"
        self._tmp = self.path.with_suffix(".tmp")

    def write(self, payload: dict) -> None:
        payload = {**payload, "updated_at": time.time()}
        fd = os.open(self._tmp, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as stream:
            json.dump(payload, stream)
        os.replace(self._tmp, self.path)

    def read(self) -> dict | None:
        try:
            return json.loads(self.path.read_text())
        except (OSError, json.JSONDecodeError):
            return None

    def age(self) -> float | None:
        data = self.read()
        if not data or not isinstance(data.get("updated_at"), (int, float)):
            return None
        return max(0.0, time.time() - data["updated_at"])
