"""Local administrative CLI for operator-controlled job reconciliation.

Trust boundary:
- Intentionally separate from the MCP dispatch server (not exposed as an MCP tool).
- Requires exclusive ownership of the private (chmod 600) SQLite journal, failing
  closed if a dispatch server currently holds the database lock.
- Requires explicit operator attestation (--confirm-worker-stopped) that the
  previous worker and its descendants are no longer executing, regardless of
  reconciliation decision.
- Relies on OS user-level file permissions (0600 DB/lock, 0700 state directory);
  processes running as the same OS user share access to local user files.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

from .dispatch_tools import MAX_EVIDENCE, MAX_REASON
from .job_store import JobStore, RECONCILIATION_DECISIONS
from .workspace_lock import WorkspaceLockError, WorkspaceLockStore

DEFAULT_STATE_DB = Path.home() / ".local/state/switchyard/dispatch.sqlite3"


def reconcile_job(
    state_db: Path,
    job_id: str,
    decision: str,
    evidence: str,
    reason: str,
    *,
    confirm_worker_stopped: bool = False,
    workspace_lock_dir: Path | None = None,
) -> dict:
    """Validate operator inputs and atomically reconcile an unresolved job."""
    if type(confirm_worker_stopped) is not bool or not confirm_worker_stopped:
        raise ValueError("explicit operator attestation (--confirm-worker-stopped) is required")
    if not isinstance(job_id, str) or not job_id.strip():
        raise ValueError("job_id must be a nonempty string")
    if not isinstance(decision, str) or decision not in RECONCILIATION_DECISIONS:
        raise ValueError(f"decision must be one of: {', '.join(RECONCILIATION_DECISIONS)}")
    if not isinstance(evidence, str) or not evidence.strip() or len(evidence.encode("utf-8")) > MAX_EVIDENCE:
        raise ValueError("evidence must be nonempty and at most 32768 UTF-8 bytes")
    if not isinstance(reason, str) or not reason.strip() or len(reason.encode("utf-8")) > MAX_REASON:
        raise ValueError("reason must be nonempty and at most 32768 UTF-8 bytes")

    store = JobStore(state_db)
    try:
        record = store.reconcile(
            job_id,
            decision,
            evidence,
            reason,
            confirm_worker_stopped=confirm_worker_stopped,
        )
        row = store.get(job_id)
        if row is not None and row["root"]:
            WorkspaceLockStore(workspace_lock_dir).release(
                Path(row["root"]), job_id, state_db=state_db
            )
        return {**record, "state": "reconciled", "verified": False}
    finally:
        store.close()


def list_journal_jobs(state_db: Path) -> list[dict]:
    """List visible jobs from the local journal when no dispatch server holds the lock."""
    store = JobStore(state_db)
    try:
        return [dict(row) for row in store.visible()]
    finally:
        store.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="switchyard-reconcile",
        description="Local administrative CLI for durable Switchyard job reconciliation.",
    )
    parser.add_argument(
        "--state-db",
        type=Path,
        default=DEFAULT_STATE_DB,
        help="Private local SQLite journal path",
    )
    parser.add_argument(
        "--workspace-lock-dir",
        type=Path,
        default=None,
        help="Optional cross-supervisor workspace lock directory",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("list", help="List visible jobs in the local journal")

    rec = sub.add_parser("reconcile", help="Reconcile an unknown, interrupted, or orphaned job")
    rec.add_argument("--job-id", required=True, help="Target job ID")
    rec.add_argument("--decision", required=True, choices=RECONCILIATION_DECISIONS, help="Reconciliation decision")
    rec.add_argument("--evidence", required=True, help="Documented evidence from process/workspace inspection")
    rec.add_argument("--reason", required=True, help="Operator reason for reconciliation")
    rec.add_argument(
        "--confirm-worker-stopped",
        action="store_true",
        help="Explicit operator attestation that the worker and its descendants are no longer executing",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "list":
            print(json.dumps({"jobs": list_journal_jobs(args.state_db)}, indent=2))
            return 0
        result = reconcile_job(
            args.state_db,
            args.job_id,
            args.decision,
            args.evidence,
            args.reason,
            confirm_worker_stopped=args.confirm_worker_stopped,
            workspace_lock_dir=args.workspace_lock_dir,
        )
        print(json.dumps(result, indent=2))
        return 0
    except (ValueError, WorkspaceLockError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
