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

    locks = WorkspaceLockStore()
    store = JobStore(state_db)
    resolved_db = str(Path(state_db).expanduser().resolve(strict=False))
    try:
        existing_row = store.get(job_id)
        if existing_row is not None and existing_row["state"] == "reconciled":
            existing_root = Path(existing_row["root"]) if existing_row["root"] else None
            expected_domain = (
                existing_row["workspace_lock_domain"]
                if "workspace_lock_domain" in existing_row.keys()
                else None
            )
            owner_rec = (
                locks.owner(existing_root, expected_lock_domain=expected_domain)
                if existing_root is not None
                else None
            )
            owner_ids = (
                list(owner_rec.get("job_ids") or [owner_rec.get("job_id")])
                if owner_rec is not None
                else []
            )
            if (
                owner_rec is not None
                and owner_rec.get("state_db") == resolved_db
                and job_id in owner_ids
            ):
                ws_id = str(owner_rec["workspace_id"])
                domain = str(owner_rec.get("lock_domain") or expected_domain or "")
                existing_audits = store.ownership_recoveries(job_id)
                if not any(
                    a.get("workspace_id") == ws_id and a.get("lock_domain") == domain
                    for a in existing_audits
                ):
                    store.record_ownership_recovery(
                        job_id,
                        workspace_id=ws_id,
                        lock_domain=domain,
                        prior_state="reconciled",
                        evidence=evidence,
                        reason=reason,
                    )
                released = locks.release(
                    existing_root,
                    job_id,
                    state_db=state_db,
                    workspace_id=ws_id,
                    expected_lock_domain=expected_domain,
                )
                existing_rec = store.reconciliation(job_id) or {}
                return {
                    **existing_rec,
                    "job_id": job_id,
                    "state": "reconciled",
                    "verified": False,
                    "ownership_released": released,
                    "already_reconciled": True,
                }

        record = store.reconcile(
            job_id,
            decision,
            evidence,
            reason,
            confirm_worker_stopped=confirm_worker_stopped,
        )
        row = store.get(job_id)
        if row is not None and row["root"]:
            ws_id = row["workspace_id"] if "workspace_id" in row.keys() else None
            expected_domain = (
                row["workspace_lock_domain"] if "workspace_lock_domain" in row.keys() else None
            )
            row_root = Path(row["root"])
            if expected_domain is not None or (row_root / ".git").is_dir():
                locks.release(
                    row_root,
                    job_id,
                    state_db=state_db,
                    workspace_id=ws_id,
                    expected_lock_domain=expected_domain,
                )
        return {**record, "state": "reconciled", "verified": False}
    finally:
        store.close()


def recover_workspace_ownership(
    state_db: Path,
    job_id: str,
    evidence: str,
    reason: str,
    *,
    confirm_worker_stopped: bool = False,
    workspace: Path | None = None,
) -> dict:
    """Auditable operator recovery for stranded cross-supervisor workspace ownership.

    Persists recovery audit evidence BEFORE releasing ownership so an audit
    failure never leaves a workspace silently released, and safely resumes an
    interrupted release without duplicating audit records.
    """
    if type(confirm_worker_stopped) is not bool or not confirm_worker_stopped:
        raise ValueError("explicit operator attestation (--confirm-worker-stopped) is required")
    if not isinstance(job_id, str) or not job_id.strip():
        raise ValueError("job_id must be a nonempty string")
    if not isinstance(evidence, str) or not evidence.strip() or len(evidence.encode("utf-8")) > MAX_EVIDENCE:
        raise ValueError("evidence must be nonempty and at most 32768 UTF-8 bytes")
    if not isinstance(reason, str) or not reason.strip() or len(reason.encode("utf-8")) > MAX_REASON:
        raise ValueError("reason must be nonempty and at most 32768 UTF-8 bytes")

    locks = WorkspaceLockStore()
    store = JobStore(state_db)
    resolved_db = str(Path(state_db).expanduser().resolve(strict=False))
    try:
        row = store.get(job_id)
        prior_state = row["state"] if row is not None else None
        if prior_state is not None and prior_state not in ("succeeded", "failed", "reconciled"):
            raise ValueError(
                f"job in state {prior_state!r} must be reconciled before releasing workspace ownership"
            )
        root = Path(row["root"]) if (row is not None and row["root"]) else workspace
        if root is None:
            raise ValueError(
                f"workspace path is required to recover ownership for job {job_id!r}"
            )
        expected_domain = (
            row["workspace_lock_domain"]
            if (row is not None and "workspace_lock_domain" in row.keys())
            else None
        )
        expected_ws_id = (
            row["workspace_id"]
            if (row is not None and "workspace_id" in row.keys())
            else None
        )
        owner_rec = locks.owner(root, expected_lock_domain=expected_domain)
        owner_ids = (
            list(owner_rec.get("job_ids") or [owner_rec.get("job_id")])
            if owner_rec is not None
            else []
        )
        if (
            owner_rec is None
            or owner_rec.get("state_db") != resolved_db
            or job_id not in owner_ids
        ):
            raise ValueError(f"no matching workspace ownership found for job {job_id!r}")
        ws_id = str(owner_rec["workspace_id"])
        domain = str(owner_rec["lock_domain"])
        if expected_ws_id is not None and ws_id != expected_ws_id:
            raise WorkspaceLockError(
                f"persisted workspace_id {expected_ws_id!r} does not match owner record {ws_id!r}"
            )
        existing_audits = store.ownership_recoveries(job_id)
        matching_audits = [
            a for a in existing_audits
            if a.get("workspace_id") == ws_id and a.get("lock_domain") == domain
        ]
        if matching_audits:
            audit = matching_audits[-1]
        else:
            audit = store.record_ownership_recovery(
                job_id,
                workspace_id=ws_id,
                lock_domain=domain,
                prior_state=prior_state,
                evidence=evidence,
                reason=reason,
            )
        released = locks.release(
            root,
            job_id,
            state_db=state_db,
            workspace_id=ws_id,
            expected_lock_domain=domain,
        )
        return {**audit, "released": released}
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

    rel = sub.add_parser("release-workspace", help="Recover and release stranded workspace ownership")
    rel.add_argument("--job-id", required=True, help="Target job ID")
    rel.add_argument("--workspace", type=Path, default=None, help="Workspace path (required if job is absent from journal)")
    rel.add_argument("--evidence", required=True, help="Documented evidence from process/workspace inspection")
    rel.add_argument("--reason", required=True, help="Operator reason for releasing stranded ownership")
    rel.add_argument(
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
        if args.command == "release-workspace":
            result = recover_workspace_ownership(
                args.state_db,
                args.job_id,
                args.evidence,
                args.reason,
                confirm_worker_stopped=args.confirm_worker_stopped,
                workspace=args.workspace,
            )
            print(json.dumps(result, indent=2))
            return 0
        result = reconcile_job(
            args.state_db,
            args.job_id,
            args.decision,
            args.evidence,
            args.reason,
            confirm_worker_stopped=args.confirm_worker_stopped,
        )
        print(json.dumps(result, indent=2))
        return 0
    except (ValueError, WorkspaceLockError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
