"""Durable, single-owner dispatch journal on a local POSIX filesystem."""
from __future__ import annotations

from datetime import datetime, timezone
import fcntl
import os
from pathlib import Path
import sqlite3

UNRESOLVED_STATES = ("unknown", "interrupted", "orphaned")
RECONCILIATION_DECISIONS = ("confirmed_stopped", "abandoned", "completed_externally")


def now():
    return datetime.now(timezone.utc).isoformat()


class JobStore:
    """A server holds an exclusive OS lock until it exits.

    Never infer that a previous worker stopped just because the lock is free.
    SQLite transactions commit the snapshot and transition together.
    """

    def __init__(self, path: Path):
        path = path.expanduser().resolve()
        path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        lock_path = Path(f"{path}.lock")
        self.lock = os.fdopen(os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600), "r+b")
        try:
            if os.fstat(self.lock.fileno()).st_mode & 0o077:
                raise ValueError("job database lock must be private (chmod 600)")
            try:
                fcntl.flock(self.lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise ValueError("another dispatch server owns this job database") from exc
            db_fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
            try:
                if os.fstat(db_fd).st_mode & 0o077:
                    raise ValueError("job database must be private (chmod 600)")
                # Fail closed if a legacy (PR #3) server holds flock on the DB file itself.
                # Release immediately before sqlite3.connect to avoid macOS SQLite lock conflicts.
                try:
                    fcntl.flock(db_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError as exc:
                    raise ValueError("another dispatch server owns this job database") from exc
                fcntl.flock(db_fd, fcntl.LOCK_UN)
            finally:
                os.close(db_fd)
            self.db = sqlite3.connect(path)
            self.db.row_factory = sqlite3.Row
            self.db.execute("PRAGMA synchronous=FULL")
            self.db.executescript("""
                CREATE TABLE IF NOT EXISTS jobs (
                    job_id TEXT PRIMARY KEY, worker TEXT NOT NULL,
                    workspace TEXT NOT NULL, root TEXT NOT NULL,
                    prompt TEXT NOT NULL, state TEXT NOT NULL,
                    output TEXT NOT NULL DEFAULT '', truncated INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
                    forgotten INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS transitions (
                    seq INTEGER PRIMARY KEY, job_id TEXT NOT NULL,
                    state TEXT NOT NULL, timestamp TEXT NOT NULL, reason TEXT NOT NULL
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
            """)
            with self.db:
                for row in self.db.execute(
                    "SELECT job_id FROM jobs WHERE state IN ('queued','running')"
                ).fetchall():
                    self._transition(row["job_id"], "unknown", "", False,
                                     "previous server exited; worker outcome unconfirmed")
        except BaseException:
            if hasattr(self, "db"):
                self.db.close()
            self.lock.close()
            raise

    def close(self):
        self.db.close()
        self.lock.close()

    def create(self, job_id, worker, workspace, root, prompt):
        timestamp = now()
        with self.db:
            self.db.execute(
                """INSERT INTO jobs
                   (job_id,worker,workspace,root,prompt,state,created_at,updated_at)
                   VALUES (?,?,?,?,?,'queued',?,?)""",
                (job_id, worker, workspace, str(root), prompt, timestamp, timestamp),
            )
            self.db.execute("INSERT INTO transitions(job_id,state,timestamp,reason) VALUES (?,?,?,?)",
                            (job_id, "queued", timestamp, "accepted before execution"))

    def _transition(self, job_id, state, output, truncated, reason):
        timestamp = now()
        self.db.execute(
            "UPDATE jobs SET state=?,output=?,truncated=?,updated_at=? WHERE job_id=?",
            (state, output, int(truncated), timestamp, job_id),
        )
        self.db.execute("INSERT INTO transitions(job_id,state,timestamp,reason) VALUES (?,?,?,?)",
                        (job_id, state, timestamp, reason))

    def transition(self, job_id, state, output="", truncated=False, reason=""):
        with self.db:
            self._transition(job_id, state, output, truncated, reason)

    def visible(self):
        return self.db.execute("SELECT * FROM jobs WHERE forgotten=0 ORDER BY created_at").fetchall()

    def history(self, job_id):
        return [dict(row) for row in self.db.execute(
            "SELECT state,timestamp,reason FROM transitions WHERE job_id=? ORDER BY seq", (job_id,)
        )]

    def forget(self, job_id):
        # Preserve the historical record; remove it from normal polling/listing.
        with self.db:
            self.db.execute("UPDATE jobs SET forgotten=1 WHERE job_id=?", (job_id,))

    def reconcile(
        self,
        job_id: str,
        decision: str,
        evidence: str,
        reason: str,
        *,
        confirm_worker_stopped: bool = False,
    ) -> dict:
        """Atomically record operator reconciliation without overwriting worker reports."""
        if type(confirm_worker_stopped) is not bool or not confirm_worker_stopped:
            raise ValueError("explicit operator attestation (confirm_worker_stopped=True) is required")
        timestamp = now()
        with self.db:
            row = self.db.execute("SELECT state FROM jobs WHERE job_id=?", (job_id,)).fetchone()
            if row is None:
                raise ValueError("unknown job or invalid request")
            prior_state = row["state"]
            if prior_state == "reconciled":
                raise ValueError("job is already reconciled")
            if prior_state not in UNRESOLVED_STATES:
                raise ValueError(f"job in state {prior_state!r} cannot be reconciled")
            self.db.execute(
                "UPDATE jobs SET state=?, updated_at=? WHERE job_id=?",
                ("reconciled", timestamp, job_id),
            )
            self.db.execute(
                "INSERT INTO transitions(job_id,state,timestamp,reason) VALUES (?,?,?,?)",
                (job_id, "reconciled", timestamp, f"{decision}: {reason}"),
            )
            self.db.execute(
                """INSERT INTO reconciliations
                   (job_id, prior_state, decision, evidence, reason, reconciled_at)
                   VALUES (?,?,?,?,?,?)""",
                (job_id, prior_state, decision, evidence, reason, timestamp),
            )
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
            """SELECT prior_state, decision, evidence, reason, reconciled_at
               FROM reconciliations WHERE job_id=?""",
            (job_id,),
        ).fetchone()
        return dict(row) if row is not None else None
