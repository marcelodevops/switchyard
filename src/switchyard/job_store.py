"""Durable, single-owner dispatch journal on a local POSIX filesystem."""
from __future__ import annotations

from datetime import datetime, timezone
import fcntl
import os
from pathlib import Path
import sqlite3
import threading

from .idempotency import (
    IdempotencyConflictError, IdempotentCreateResult,
    request_fingerprint, validate_idempotency_key,
)

UNRESOLVED_STATES = ("unknown", "interrupted", "orphaned")
RECONCILIATION_DECISIONS = ("confirmed_stopped", "abandoned", "completed_externally")
MIGRATIONS = (
    ("launch_tag", "TEXT"),
    ("launch_generation", "TEXT"),
    ("generation", "TEXT"),
    ("worker_pid", "INTEGER"),
    ("worker_start", "TEXT"),
    ("worker_tag", "TEXT"),
    ("receipt", "TEXT"),
    ("receipt_state", "TEXT"),
    ("exit_code", "INTEGER"),
    ("idempotency_key", "TEXT"),
    ("request_fingerprint", "TEXT"),
    ("collector_pid", "INTEGER"),
    ("collector_start", "TEXT"),
    ("collector_state", "TEXT"),
    ("workspace_id", "TEXT"),
    ("workspace_lock_domain", "TEXT"),
    ("acknowledged_at", "TEXT"),
    ("worker_reported_outcome", "TEXT"),
    ("termination_verified", "INTEGER"),
)


def now():
    return datetime.now(timezone.utc).isoformat()


class JobStore:
    """A server holds an exclusive OS lock until it exits.

    Never infer that a previous worker stopped just because the lock is free.
    SQLite transactions commit the snapshot and transition together.

    Concurrency boundary:
        All public JobStore read and write methods serialize on ``self._tx_lock``
        so concurrent threads sharing one JobStore never observe uncommitted
        writes and ``close()`` waits for in-flight operations.  Direct access
        to ``self.db`` bypasses ``self._tx_lock`` and is only safe when no
        concurrent JobStore operations are executing.
    """

    def __init__(self, path: Path, *, recover_on_open: bool = True):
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
            self._tx_lock = threading.RLock()
            self._closed = False
            self.db = sqlite3.connect(path, check_same_thread=False)
            self.db.row_factory = sqlite3.Row
            self.db.execute("PRAGMA synchronous=FULL")
            self.db.executescript("""
                CREATE TABLE IF NOT EXISTS jobs (
                    job_id TEXT PRIMARY KEY, worker TEXT NOT NULL,
                    workspace TEXT NOT NULL, root TEXT NOT NULL,
                    prompt TEXT NOT NULL, state TEXT NOT NULL,
                    output TEXT NOT NULL DEFAULT '', truncated INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
                    forgotten INTEGER NOT NULL DEFAULT 0,
                    launch_tag TEXT, launch_generation TEXT, generation TEXT,
                    worker_pid INTEGER, worker_start TEXT, worker_tag TEXT,
                    receipt TEXT, receipt_state TEXT, exit_code INTEGER,
                    idempotency_key TEXT, request_fingerprint TEXT,
                    collector_pid INTEGER, collector_start TEXT, collector_state TEXT,
                    workspace_id TEXT, workspace_lock_domain TEXT,
                    acknowledged_at TEXT,
                    worker_reported_outcome TEXT, termination_verified INTEGER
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
                CREATE TABLE IF NOT EXISTS idempotency_keys (
                    idempotency_key TEXT PRIMARY KEY,
                    request_fingerprint TEXT NOT NULL,
                    job_id TEXT NOT NULL UNIQUE,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS ownership_recoveries (
                    seq INTEGER PRIMARY KEY,
                    job_id TEXT NOT NULL,
                    workspace_id TEXT,
                    lock_domain TEXT,
                    prior_state TEXT,
                    evidence TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    recovered_at TEXT NOT NULL
                );
            """)
            self._migrate()
            if recover_on_open:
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

    def _migrate(self) -> None:
        present = {row["name"] for row in self.db.execute("PRAGMA table_info(jobs)")}
        with self.db:
            for name, declaration in MIGRATIONS:
                if name not in present:
                    self.db.execute(f"ALTER TABLE jobs ADD COLUMN {name} {declaration}")

    def _require_open(self) -> None:
        if self._closed:
            raise sqlite3.ProgrammingError("Cannot operate on a closed database.")

    def close(self):
        with self._tx_lock:
            if self._closed:
                return
            self._closed = True
            self.db.close()
            self.lock.close()

    def create(
        self,
        job_id,
        worker,
        workspace,
        root,
        prompt,
        *,
        launch_tag: str | None = None,
        launch_generation: str | None = None,
        generation: str | None = None,
        idempotency_key: str | None = None,
        workspace_id: str | None = None,
        workspace_lock_domain: str | None = None,
    ):
        if idempotency_key is not None:
            return self.create_idempotent(
                job_id,
                worker,
                workspace,
                root,
                prompt,
                idempotency_key=idempotency_key,
                launch_tag=launch_tag,
                launch_generation=launch_generation,
                generation=generation,
                workspace_id=workspace_id,
                workspace_lock_domain=workspace_lock_domain,
            )
        timestamp = now()
        with self._tx_lock:
            self._require_open()
            with self.db:
                self.db.execute(
                    """INSERT INTO jobs
                       (job_id,worker,workspace,root,prompt,state,
                        launch_tag,launch_generation,generation,
                        workspace_id,workspace_lock_domain,created_at,updated_at)
                       VALUES (?,?,?,?,?,'queued',?,?,?,?,?,?,?)""",
                    (
                        job_id, worker, workspace, str(root), prompt,
                        launch_tag, launch_generation, generation,
                        workspace_id, workspace_lock_domain, timestamp, timestamp,
                    ),
                )
                reason = (
                    f"accepted before execution; launch_tag={launch_tag!r} generation={launch_generation!r}"
                    if launch_tag is not None else "accepted before execution"
                )
                self.db.execute(
                    "INSERT INTO transitions(job_id,state,timestamp,reason) VALUES (?,?,?,?)",
                    (job_id, "queued", timestamp, reason),
                )

    def create_idempotent(
        self,
        job_id: str,
        worker: str,
        workspace: str,
        root: Path | str,
        prompt: str,
        *,
        idempotency_key: str,
        launch_tag: str | None = None,
        launch_generation: str | None = None,
        generation: str | None = None,
        workspace_id: str | None = None,
        workspace_lock_domain: str | None = None,
    ) -> IdempotentCreateResult:
        """Atomically create a job or return/reject an existing idempotent record."""
        key = validate_idempotency_key(idempotency_key)
        fingerprint = request_fingerprint(
            worker=worker, workspace=workspace, root=root, prompt=prompt
        )
        timestamp = now()
        with self._tx_lock:
            self._require_open()
            with self.db:
                existing = self.db.execute(
                    """SELECT idempotency_key, request_fingerprint, job_id
                       FROM idempotency_keys WHERE idempotency_key=?""",
                    (key,),
                ).fetchone()
                if existing is not None:
                    if existing["request_fingerprint"] != fingerprint:
                        raise IdempotencyConflictError(
                            f"idempotency_key {key!r} already used with a different request"
                        )
                    job_row = self.db.execute(
                        "SELECT * FROM jobs WHERE job_id=?",
                        (existing["job_id"],),
                    ).fetchone()
                    if job_row is None:
                        raise sqlite3.IntegrityError(
                            f"idempotency record for {key!r} references missing job {existing['job_id']!r}"
                        )
                    return IdempotentCreateResult(
                        job=dict(job_row),
                        created=False,
                        replayed=True,
                        idempotency_key=key,
                        request_fingerprint=fingerprint,
                    )

                self.db.execute(
                    """INSERT INTO jobs
                       (job_id,worker,workspace,root,prompt,state,
                        launch_tag,launch_generation,generation,
                        idempotency_key,request_fingerprint,
                        workspace_id,workspace_lock_domain,created_at,updated_at)
                       VALUES (?,?,?,?,?,'queued',?,?,?,?,?,?,?,?,?)""",
                    (
                        job_id, worker, workspace, str(root), prompt,
                        launch_tag, launch_generation, generation,
                        key, fingerprint, workspace_id, workspace_lock_domain,
                        timestamp, timestamp,
                    ),
                )
                reason = (
                    f"accepted before execution; launch_tag={launch_tag!r} generation={launch_generation!r}"
                    if launch_tag is not None else "accepted before execution"
                )
                self.db.execute(
                    "INSERT INTO transitions(job_id,state,timestamp,reason) VALUES (?,?,?,?)",
                    (job_id, "queued", timestamp, reason),
                )
                self.db.execute(
                    """INSERT INTO idempotency_keys
                       (idempotency_key, request_fingerprint, job_id, created_at)
                       VALUES (?,?,?,?)""",
                    (key, fingerprint, job_id, timestamp),
                )
                job_row = self.db.execute(
                    "SELECT * FROM jobs WHERE job_id=?",
                    (job_id,),
                ).fetchone()
                return IdempotentCreateResult(
                    job=dict(job_row),
                    created=True,
                    replayed=False,
                    idempotency_key=key,
                    request_fingerprint=fingerprint,
                )

    def idempotency_record(self, idempotency_key: str) -> dict | None:
        key = validate_idempotency_key(idempotency_key)
        with self._tx_lock:
            self._require_open()
            row = self.db.execute(
                """SELECT idempotency_key, request_fingerprint, job_id, created_at
                   FROM idempotency_keys WHERE idempotency_key=?""",
                (key,),
            ).fetchone()
            return dict(row) if row is not None else None

    def _transition(
        self,
        job_id,
        state,
        output,
        truncated,
        reason,
        *,
        generation: str | None = None,
        worker_pid: int | None = None,
        worker_start: str | None = None,
        worker_tag: str | None = None,
        receipt: str | None = None,
        receipt_state: str | None = None,
        exit_code: int | None = None,
        collector_pid: int | None = None,
        collector_start: str | None = None,
        collector_state: str | None = None,
        worker_reported_outcome: str | None = None,
        termination_verified: bool | None = None,
    ):
        timestamp = now()
        assignments = ["state=?", "output=?", "truncated=?", "updated_at=?"]
        values: list = [state, output, int(truncated), timestamp]
        for column, value in (
            ("generation", generation),
            ("worker_pid", worker_pid),
            ("worker_start", worker_start),
            ("worker_tag", worker_tag),
            ("receipt", receipt),
            ("receipt_state", receipt_state),
            ("exit_code", exit_code),
            ("collector_pid", collector_pid),
            ("collector_start", collector_start),
            ("collector_state", collector_state),
            ("worker_reported_outcome", worker_reported_outcome),
            ("termination_verified", int(termination_verified) if termination_verified is not None else None),
        ):
            if value is not None:
                assignments.append(f"{column}=?")
                values.append(value)
        values.append(job_id)
        self.db.execute(
            f"UPDATE jobs SET {', '.join(assignments)} WHERE job_id=?",
            values,
        )
        self.db.execute("INSERT INTO transitions(job_id,state,timestamp,reason) VALUES (?,?,?,?)",
                        (job_id, state, timestamp, reason))

    def transition(
        self,
        job_id,
        state,
        output="",
        truncated=False,
        reason="",
        *,
        generation: str | None = None,
        worker_pid: int | None = None,
        worker_start: str | None = None,
        worker_tag: str | None = None,
        receipt: str | None = None,
        receipt_state: str | None = None,
        exit_code: int | None = None,
        collector_pid: int | None = None,
        collector_start: str | None = None,
        collector_state: str | None = None,
        worker_reported_outcome: str | None = None,
        termination_verified: bool | None = None,
    ):
        with self._tx_lock:
            self._require_open()
            with self.db:
                self._transition(
                    job_id,
                    state,
                    output,
                    truncated,
                    reason,
                    generation=generation,
                    worker_pid=worker_pid,
                    worker_start=worker_start,
                    worker_tag=worker_tag,
                    receipt=receipt,
                    receipt_state=receipt_state,
                    exit_code=exit_code,
                    collector_pid=collector_pid,
                    collector_start=collector_start,
                    collector_state=collector_state,
                    worker_reported_outcome=worker_reported_outcome,
                    termination_verified=termination_verified,
                )

    def visible(self):
        with self._tx_lock:
            self._require_open()
            return self.db.execute("SELECT * FROM jobs WHERE forgotten=0 ORDER BY created_at").fetchall()

    def acknowledged_jobs(self):
        with self._tx_lock:
            self._require_open()
            return self.db.execute(
                "SELECT * FROM jobs WHERE forgotten=1 AND state IN ('succeeded', 'failed', 'reconciled') ORDER BY created_at"
            ).fetchall()

    def get(self, job_id: str) -> dict | None:
        with self._tx_lock:
            self._require_open()
            row = self.db.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
            return dict(row) if row is not None else None

    def history(self, job_id):
        with self._tx_lock:
            self._require_open()
            return [dict(row) for row in self.db.execute(
                "SELECT state,timestamp,reason FROM transitions WHERE job_id=? ORDER BY seq", (job_id,)
            )]

    def acknowledge(self, job_id: str) -> dict:
        """Durably acknowledge a terminal or reconciled job without deleting evidence."""
        timestamp = now()
        with self._tx_lock:
            self._require_open()
            with self.db:
                row = self.db.execute(
                    "SELECT job_id, state, forgotten, acknowledged_at FROM jobs WHERE job_id=?",
                    (job_id,),
                ).fetchone()
                if row is None:
                    raise ValueError(f"unknown job: {job_id}")
                if row["state"] not in ("succeeded", "failed", "reconciled"):
                    raise ValueError(f"cannot acknowledge job in state {row['state']!r}")
                if row["forgotten"]:
                    return {
                        "job_id": job_id,
                        "state": row["state"],
                        "forgotten": True,
                        "already_acknowledged": True,
                        "acknowledged_at": row["acknowledged_at"],
                    }
                self.db.execute(
                    "UPDATE jobs SET forgotten=1, acknowledged_at=? WHERE job_id=? AND forgotten=0",
                    (timestamp, job_id),
                )
                return {
                    "job_id": job_id,
                    "state": row["state"],
                    "forgotten": True,
                    "already_acknowledged": False,
                    "acknowledged_at": timestamp,
                }

    def forget(self, job_id):
        # Preserve the historical record; remove it from normal polling/listing.
        timestamp = now()
        with self._tx_lock:
            self._require_open()
            with self.db:
                self.db.execute(
                    "UPDATE jobs SET forgotten=1, acknowledged_at=COALESCE(acknowledged_at, ?) WHERE job_id=?",
                    (timestamp, job_id),
                )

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
        with self._tx_lock:
            self._require_open()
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
        with self._tx_lock:
            self._require_open()
            row = self.db.execute(
                """SELECT prior_state, decision, evidence, reason, reconciled_at
                   FROM reconciliations WHERE job_id=?""",
                (job_id,),
            ).fetchone()
            return dict(row) if row is not None else None

    def record_ownership_recovery(
        self,
        job_id: str,
        *,
        workspace_id: str | None,
        lock_domain: str | None,
        prior_state: str | None,
        evidence: str,
        reason: str,
    ) -> dict:
        timestamp = now()
        with self._tx_lock:
            self._require_open()
            with self.db:
                self.db.execute(
                    """INSERT INTO ownership_recoveries
                       (job_id, workspace_id, lock_domain, prior_state, evidence, reason, recovered_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?)""",
                    (job_id, workspace_id, lock_domain, prior_state, evidence, reason, timestamp),
                )
        return {
            "job_id": job_id,
            "workspace_id": workspace_id,
            "lock_domain": lock_domain,
            "prior_state": prior_state,
            "evidence": evidence,
            "reason": reason,
            "recovered_at": timestamp,
        }

    def ownership_recoveries(self, job_id: str) -> list[dict]:
        with self._tx_lock:
            self._require_open()
            rows = self.db.execute(
                """SELECT job_id, workspace_id, lock_domain, prior_state, evidence, reason, recovered_at
                   FROM ownership_recoveries WHERE job_id=? ORDER BY seq""",
                (job_id,),
            ).fetchall()
            return [dict(r) for r in rows]
