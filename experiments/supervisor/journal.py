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

TERMINAL = frozenset({"succeeded", "failed", "interrupted", "unknown"})
QUARANTINED = frozenset({"queued", "running", "unknown"})
#: Only an outcome that is actually established may be dropped from the journal.
FORGETTABLE = frozenset({"succeeded", "failed"})
#: SQL predicate for "this job still owns its workspace reservation".
#: Derived from ``QUARANTINED`` so the state model has one definition;
#: ``acknowledged`` is the only way an unresolved outcome stops owning it.
_QUARANTINED_SQL = ",".join(f"'{state}'" for state in sorted(QUARANTINED))
RESERVATION_SQL = f"forgotten=0 AND acknowledged=0 AND state IN ({_QUARANTINED_SQL})"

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
"""


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class JournalError(RuntimeError):
    pass


def _check_private_dir(path: Path) -> None:
    mode = path.stat().st_mode & 0o777
    if mode & 0o077:
        raise JournalError(f"state directory must be private (chmod 700): {path}")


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
        except BaseException:
            self._lock.close()
            raise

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
               log_path, deadline_at, generation) -> None:
        timestamp = utc_now()
        with self.db:
            self.db.execute(
                """INSERT INTO jobs (job_id,worker,workspace,root,prompt,argv,state,
                       log_path,deadline_at,generation,created_at,updated_at)
                   VALUES (?,?,?,?,?,?,'queued',?,?,?,?,?)""",
                (job_id, worker, workspace, str(root), prompt, json.dumps(argv),
                 str(log_path), deadline_at, generation, timestamp, timestamp),
            )
            self._event(job_id, "queued", timestamp, "accepted before launch")

    def _event(self, job_id, state, timestamp, reason):
        self.db.execute(
            "INSERT INTO events(job_id,state,timestamp,reason) VALUES (?,?,?,?)",
            (job_id, state, timestamp, reason),
        )

    def transition(self, job_id, state, *, reason="", generation=None,
                   exit_code=None, pgid=None, worker_pid=None,
                   worker_start=None, worker_tag=None, acknowledged=None) -> None:
        timestamp = utc_now()
        assignments = ["state=?", "updated_at=?"]
        values: list = [state, timestamp]
        for column, value in (
            ("exit_code", exit_code), ("pgid", pgid), ("worker_pid", worker_pid),
            ("worker_start", worker_start), ("worker_tag", worker_tag),
            ("acknowledged", acknowledged), ("generation", generation),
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

        Deliberately broader than :meth:`unresolved`: an ``unknown`` job keeps
        its reservation across any number of supervisor restarts until an
        operator acknowledges it.  Several jobs may legitimately hold the same
        workspace, so callers must bind each reservation to its job id.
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
