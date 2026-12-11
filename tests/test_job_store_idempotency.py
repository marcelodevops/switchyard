"""Regression tests for P2.1a durable dispatch idempotency in JobStore."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import sqlite3
import threading

import pytest

from switchyard.idempotency import (
    IdempotencyConflictError,
    request_fingerprint,
    validate_idempotency_key,
)
from switchyard.job_store import JobStore


def test_sequential_duplicate_requests_return_original_job(tmp_path: Path) -> None:
    db_path = tmp_path / "dispatch.sqlite3"
    ws = tmp_path / "ws"
    ws.mkdir()

    store = JobStore(db_path)
    try:
        first = store.create_idempotent(
            "job-1", "agy", "w1", ws, "build feature",
            idempotency_key="req-001",
            launch_tag="tag-1", launch_generation="gen-1", generation="gen-1",
        )
        assert first.created is True
        assert first.replayed is False
        assert first.job_id == "job-1"

        second = store.create_idempotent(
            "job-2-ignored", "agy", "w1", ws, "build feature",
            idempotency_key="req-001",
            launch_tag="tag-2", launch_generation="gen-2", generation="gen-2",
        )
        assert second.created is False
        assert second.replayed is True
        assert second.job_id == "job-1"
        assert second.job["launch_tag"] == "tag-1"

        assert len(store.visible()) == 1
        rec = store.idempotency_record("req-001")
        assert rec is not None
        assert rec["job_id"] == "job-1"
    finally:
        store.close()


def test_concurrent_duplicate_requests_create_single_job(tmp_path: Path) -> None:
    db_path = tmp_path / "dispatch.sqlite3"
    ws = tmp_path / "ws"
    ws.mkdir()

    store = JobStore(db_path)
    try:
        def _submit(idx: int):
            return store.create_idempotent(
                f"job-{idx}", "agy", "w1", ws, "concurrent prompt",
                idempotency_key="concurrent-key",
            )

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(_submit, range(8)))

        created_count = sum(1 for r in results if r.created)
        replayed_count = sum(1 for r in results if r.replayed)
        assert created_count == 1
        assert replayed_count == 7
        job_ids = {r.job_id for r in results}
        assert len(job_ids) == 1
        assert len(store.visible()) == 1
    finally:
        store.close()


def test_conflicting_request_fingerprints_raise_conflict(tmp_path: Path) -> None:
    db_path = tmp_path / "dispatch.sqlite3"
    ws = tmp_path / "ws"
    ws.mkdir()

    store = JobStore(db_path)
    try:
        store.create_idempotent(
            "job-orig", "agy", "w1", ws, "prompt A",
            idempotency_key="shared-key",
        )
        with pytest.raises(IdempotencyConflictError):
            store.create_idempotent(
                "job-diff-prompt", "agy", "w1", ws, "prompt B",
                idempotency_key="shared-key",
            )
        with pytest.raises(IdempotencyConflictError):
            store.create_idempotent(
                "job-diff-worker", "codex", "w1", ws, "prompt A",
                idempotency_key="shared-key",
            )
        with pytest.raises(IdempotencyConflictError):
            store.create_idempotent(
                "job-diff-ws", "agy", "w2", ws, "prompt A",
                idempotency_key="shared-key",
            )
        assert len(store.visible()) == 1
        assert store.visible()[0]["job_id"] == "job-orig"
    finally:
        store.close()


def test_idempotency_persists_across_restarts(tmp_path: Path) -> None:
    db_path = tmp_path / "dispatch.sqlite3"
    ws = tmp_path / "ws"
    ws.mkdir()

    store1 = JobStore(db_path)
    try:
        r1 = store1.create_idempotent(
            "job-persist", "agy", "w1", ws, "restart test",
            idempotency_key="restart-key",
        )
        assert r1.created is True
    finally:
        store1.close()

    store2 = JobStore(db_path, recover_on_open=True)
    try:
        r2 = store2.create_idempotent(
            "job-new", "agy", "w1", ws, "restart test",
            idempotency_key="restart-key",
        )
        assert r2.created is False
        assert r2.replayed is True
        assert r2.job_id == "job-persist"
        # recover_on_open transitioned queued -> unknown; never re-executed.
        assert r2.job["state"] == "unknown"

        with pytest.raises(IdempotencyConflictError):
            store2.create_idempotent(
                "job-conflict", "agy", "w1", ws, "different prompt",
                idempotency_key="restart-key",
            )
    finally:
        store2.close()


@pytest.mark.parametrize("state", ["unknown", "interrupted", "orphaned"])
def test_unresolved_jobs_never_replay_execution(tmp_path: Path, state: str) -> None:
    db_path = tmp_path / "dispatch.sqlite3"
    ws = tmp_path / "ws"
    ws.mkdir()

    store = JobStore(db_path)
    try:
        store.create_idempotent(
            f"job-{state}", "agy", "w1", ws, "unresolved task",
            idempotency_key=f"key-{state}",
        )
        store.transition(f"job-{state}", state, "", False, f"entered {state}")
        history_before = store.history(f"job-{state}")

        replayed = store.create_idempotent(
            "job-should-not-create", "agy", "w1", ws, "unresolved task",
            idempotency_key=f"key-{state}",
        )
        assert replayed.created is False
        assert replayed.replayed is True
        assert replayed.job_id == f"job-{state}"
        assert replayed.job["state"] == state
        assert store.history(f"job-{state}") == history_before
    finally:
        store.close()


def test_forgotten_job_preserves_idempotency_and_conflict_detection(tmp_path: Path) -> None:
    db_path = tmp_path / "dispatch.sqlite3"
    ws = tmp_path / "ws"
    ws.mkdir()

    store = JobStore(db_path)
    try:
        store.create_idempotent(
            "job-done", "agy", "w1", ws, "complete task",
            idempotency_key="forget-key",
        )
        store.transition("job-done", "succeeded", "ok", False, "done")
        store.forget("job-done")
        assert store.visible() == []

        replayed = store.create_idempotent(
            "job-duplicate", "agy", "w1", ws, "complete task",
            idempotency_key="forget-key",
        )
        assert replayed.created is False
        assert replayed.replayed is True
        assert replayed.job_id == "job-done"
        assert replayed.job["forgotten"] == 1
        assert store.visible() == []

        with pytest.raises(IdempotencyConflictError):
            store.create_idempotent(
                "job-conflict", "agy", "w1", ws, "other task",
                idempotency_key="forget-key",
            )
    finally:
        store.close()


def test_transaction_failure_rolls_back_atomically_and_rejects_invalid_keys(tmp_path: Path) -> None:
    db_path = tmp_path / "dispatch.sqlite3"
    ws = tmp_path / "ws"
    ws.mkdir()

    store = JobStore(db_path)
    try:
        for bad_key in ("", "   ", "a" * 257, "bad\nkey", "bad\x00key"):
            with pytest.raises(ValueError):
                validate_idempotency_key(bad_key)

        # Inject a real SQLite trigger failure on idempotency_keys insert.
        store.db.execute("""
            CREATE TRIGGER abort_idem_insert
            BEFORE INSERT ON idempotency_keys
            BEGIN
                SELECT RAISE(ABORT, 'simulated idempotency insert failure');
            END;
        """)

        with pytest.raises(sqlite3.DatabaseError, match="simulated idempotency insert failure"):
            store.create_idempotent(
                "job-rollback", "agy", "w1", ws, "rollback prompt",
                idempotency_key="rb-key",
            )

        assert store.visible() == []
        assert store.history("job-rollback") == []
        assert store.idempotency_record("rb-key") is None
    finally:
        store.close()


def test_legacy_database_migration_compatibility(tmp_path: Path) -> None:
    db_path = tmp_path / "legacy.sqlite3"
    ws = tmp_path / "ws"
    ws.mkdir()

    # Create a legacy pre-idempotency database without idempotency_keys or new columns.
    fd = os.open(db_path, os.O_CREAT | os.O_RDWR, 0o600)
    os.close(fd)
    with sqlite3.connect(db_path) as conn:
        conn.executescript("""
            CREATE TABLE jobs (
                job_id TEXT PRIMARY KEY, worker TEXT NOT NULL,
                workspace TEXT NOT NULL, root TEXT NOT NULL,
                prompt TEXT NOT NULL, state TEXT NOT NULL,
                output TEXT NOT NULL DEFAULT '', truncated INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
                forgotten INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE transitions (
                seq INTEGER PRIMARY KEY, job_id TEXT NOT NULL,
                state TEXT NOT NULL, timestamp TEXT NOT NULL, reason TEXT NOT NULL
            );
            CREATE TABLE reconciliations (
                seq INTEGER PRIMARY KEY,
                job_id TEXT NOT NULL UNIQUE,
                prior_state TEXT NOT NULL,
                decision TEXT NOT NULL,
                evidence TEXT NOT NULL,
                reason TEXT NOT NULL,
                reconciled_at TEXT NOT NULL
            );
            INSERT INTO jobs (job_id, worker, workspace, root, prompt, state, created_at, updated_at)
            VALUES ('legacy-1', 'agy', 'w1', '/tmp/ws', 'old task', 'succeeded', 't0', 't1');
        """)

    store = JobStore(db_path, recover_on_open=False)
    try:
        cols = {row["name"] for row in store.db.execute("PRAGMA table_info(jobs)")}
        assert "idempotency_key" in cols
        assert "request_fingerprint" in cols

        legacy_row = store.db.execute("SELECT * FROM jobs WHERE job_id='legacy-1'").fetchone()
        assert legacy_row is not None
        assert legacy_row["idempotency_key"] is None

        res = store.create_idempotent(
            "new-after-migration", "agy", "w1", ws, "new task",
            idempotency_key="post-mig-key",
        )
        assert res.created is True
        assert res.job["request_fingerprint"] == request_fingerprint(
            worker="agy", workspace="w1", root=ws, prompt="new task"
        )
    finally:
        store.close()


@pytest.mark.parametrize("should_rollback", [True, False])
def test_concurrent_readers_isolated_across_commit_and_rollback(
    tmp_path: Path, should_rollback: bool
) -> None:
    """Readers must never observe uncommitted jobs/idempotency records while writer is paused pre-commit."""
    db_path = tmp_path / "dispatch.sqlite3"
    ws = tmp_path / "ws"
    ws.mkdir()

    store = JobStore(db_path)
    try:
        writer_paused = threading.Event()
        allow_finish = threading.Event()
        reader_started = threading.Event()
        observed: dict[str, object] = {}

        def _pause_hook() -> int:
            writer_paused.set()
            assert allow_finish.wait(timeout=5.0)
            if should_rollback:
                raise RuntimeError("injected rollback")
            return 1

        store.db.create_function("pause_before_commit", 0, _pause_hook)
        store.db.execute("""
            CREATE TRIGGER pause_on_idem_insert
            AFTER INSERT ON idempotency_keys
            BEGIN
                SELECT pause_before_commit();
            END;
        """)

        writer_exc: list[BaseException] = []

        def _writer() -> None:
            try:
                store.create_idempotent(
                    "job-iso", "agy", "w1", ws, "isolated prompt",
                    idempotency_key="iso-key",
                )
            except BaseException as exc:  # pragma: no cover - asserted below
                writer_exc.append(exc)

        def _reader() -> None:
            assert writer_paused.wait(timeout=5.0)
            reader_started.set()
            observed["visible"] = store.visible()
            observed["idem"] = store.idempotency_record("iso-key")
            observed["history"] = store.history("job-iso")
            observed["reconciliation"] = store.reconciliation("job-iso")

        wt = threading.Thread(target=_writer)
        rt = threading.Thread(target=_reader)
        wt.start()
        rt.start()

        assert reader_started.wait(timeout=5.0)
        # Give the reader a brief moment to hit _tx_lock while writer is still paused.
        assert rt.is_alive()

        allow_finish.set()
        wt.join(timeout=5.0)
        rt.join(timeout=5.0)
        assert not wt.is_alive() and not rt.is_alive()

        if should_rollback:
            assert len(writer_exc) == 1
            assert observed["visible"] == []
            assert observed["idem"] is None
            assert observed["history"] == []
            assert observed["reconciliation"] is None
        else:
            assert writer_exc == []
            assert len(observed["visible"]) == 1
            assert observed["visible"][0]["job_id"] == "job-iso"
            assert observed["idem"] is not None
            assert observed["idem"]["job_id"] == "job-iso"
            assert len(observed["history"]) == 1
            assert observed["reconciliation"] is None
    finally:
        store.close()


def test_concurrent_close_waits_for_in_flight_transaction(tmp_path: Path) -> None:
    """close() must serialize behind in-flight transactions and reject subsequent operations."""
    db_path = tmp_path / "dispatch.sqlite3"
    ws = tmp_path / "ws"
    ws.mkdir()

    store = JobStore(db_path)
    writer_paused = threading.Event()
    allow_finish = threading.Event()
    close_done = threading.Event()

    def _pause_hook() -> int:
        writer_paused.set()
        assert allow_finish.wait(timeout=5.0)
        return 1

    store.db.create_function("pause_before_commit", 0, _pause_hook)
    store.db.execute("""
        CREATE TRIGGER pause_on_close_test
        AFTER INSERT ON idempotency_keys
        BEGIN
            SELECT pause_before_commit();
        END;
    """)

    wt = threading.Thread(
        target=lambda: store.create_idempotent(
            "job-close", "agy", "w1", ws, "close test", idempotency_key="close-key"
        )
    )
    wt.start()
    assert writer_paused.wait(timeout=5.0)

    ct = threading.Thread(target=lambda: (store.close(), close_done.set()))
    ct.start()
    # close() must block while the writer holds _tx_lock.
    assert not close_done.wait(timeout=0.1)

    allow_finish.set()
    wt.join(timeout=5.0)
    ct.join(timeout=5.0)
    assert close_done.is_set()

    # Double close is safe, and operations after close fail cleanly.
    store.close()
    with pytest.raises(sqlite3.ProgrammingError):
        store.visible()
    with pytest.raises(sqlite3.ProgrammingError):
        store.idempotency_record("close-key")
