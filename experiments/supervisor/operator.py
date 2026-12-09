"""Local administrative reconciliation for the supervisor prototype.

Deliberately *not* an operation on the client protocol, aligned with the
production ``switchyard-reconcile`` CLI (PR #4):

* an ordinary client cannot clear a quarantined workspace, so a prompt-injected
  or buggy MCP-side caller cannot release one by itself;
* reconciliation requires exclusive ownership of the state directory, so the
  supervisor must be stopped first (the journal ``flock`` fails closed);
* the operator must attest that the worker **and its descendants** are no
  longer executing and record non-empty evidence plus a non-empty reason;
* the decision, prior state, evidence and reason are stored in the journal and
  survive forgetting the job from normal listings;
* nothing is replayed and no outcome (success or failure) is asserted.

Run it from the repository root::

    python -m experiments.supervisor.operator --state-dir DIR list
    python -m experiments.supervisor.operator --state-dir DIR reconcile \\
        --job-id <id> --decision confirmed_stopped \\
        --evidence "ps shows 4242 and its group gone; git status clean" \\
        --reason "operator verified the worker stopped" \\
        --confirm-worker-stopped
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sqlite3
import sys

from .journal import (
    Heartbeat, Journal, JournalError, MAX_EVIDENCE, MAX_REASON,
    RECONCILIATION_DECISIONS,
)


class OperatorError(RuntimeError):
    """A refused operation; the message is shown to the operator verbatim."""


def _open_journal(state_dir: Path) -> Journal:
    """Take exclusive ownership first, then verify journal health under the lock."""
    state_dir = Path(state_dir).expanduser()
    try:
        journal = Journal(state_dir)
    except (JournalError, sqlite3.Error, OSError) as exc:
        raise OperatorError(f"journal is unhealthy or locked: {exc}") from exc
    try:
        heartbeat = Heartbeat(state_dir).read()
        if heartbeat is not None and heartbeat.get("journal_healthy") is False:
            raise OperatorError(
                "journal is unhealthy: the last supervisor could not write to it;"
                " refusing operator journal operations until it is repaired"
            )
        # Never treat a stale or missing heartbeat as proof of journal health:
        # verify SQLite integrity and writability directly under the lock.
        row = journal.db.execute("PRAGMA integrity_check").fetchone()
        if row is None or row[0] != "ok":
            raise OperatorError("journal is unhealthy: SQLite integrity check failed")
        journal.db.execute("BEGIN IMMEDIATE")
        journal.db.execute("ROLLBACK")
    except OperatorError:
        journal.close()
        raise
    except sqlite3.Error as exc:
        journal.close()
        raise OperatorError(f"journal is unhealthy: {exc}") from exc
    return journal


def reconcile(
    state_dir: Path,
    job_id: str,
    decision: str,
    evidence: str,
    reason: str,
    *,
    confirm_worker_stopped: bool = False,
) -> dict:
    """Validate operator inputs, then reconcile one unresolved job atomically."""
    if not isinstance(job_id, str) or not job_id.strip():
        raise OperatorError("job_id must be a nonempty string")
    if not isinstance(decision, str) or decision not in RECONCILIATION_DECISIONS:
        raise OperatorError(
            "decision must be one of: " + ", ".join(RECONCILIATION_DECISIONS)
        )
    if not isinstance(evidence, str) or not evidence.strip():
        raise OperatorError("evidence must be nonempty")
    if len(evidence.encode("utf-8")) > MAX_EVIDENCE:
        raise OperatorError(f"evidence exceeds {MAX_EVIDENCE} UTF-8 bytes")
    if not isinstance(reason, str) or not reason.strip():
        raise OperatorError("reason must be nonempty")
    if len(reason.encode("utf-8")) > MAX_REASON:
        raise OperatorError(f"reason exceeds {MAX_REASON} UTF-8 bytes")

    journal = _open_journal(state_dir)
    try:
        record = journal.reconcile(
            job_id, decision, evidence, reason,
            confirm_worker_stopped=confirm_worker_stopped,
        )
    except JournalError as exc:
        raise OperatorError(str(exc)) from exc
    finally:
        journal.close()
    return {**record, "state": "reconciled", "verified": False}


def list_jobs(state_dir: Path) -> list[dict]:
    """List visible jobs from the journal, including their audit record."""
    journal = _open_journal(state_dir)
    try:
        return [
            {**dict(row), "reconciliation": journal.reconciliation(row["job_id"])}
            for row in journal.visible()
        ]
    finally:
        journal.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m experiments.supervisor.operator",
        description="Local administrative reconciliation for supervisor state.",
    )
    parser.add_argument(
        "--state-dir", type=Path, required=True,
        help="Private supervisor state directory (stop the supervisor first)",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("list", help="List visible jobs in the journal")

    rec = sub.add_parser("reconcile", help="Reconcile an unresolved job")
    rec.add_argument("--job-id", required=True)
    rec.add_argument("--decision", required=True, choices=RECONCILIATION_DECISIONS)
    rec.add_argument(
        "--evidence", required=True,
        help="Documented evidence from process/workspace inspection",
    )
    rec.add_argument("--reason", required=True, help="Operator reason")
    rec.add_argument(
        "--confirm-worker-stopped", action="store_true",
        help="Attestation that the worker and its descendants are not executing",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "list":
            print(json.dumps({"jobs": list_jobs(args.state_dir)}, indent=2))
            return 0
        print(json.dumps(
            reconcile(
                args.state_dir, args.job_id, args.decision, args.evidence,
                args.reason, confirm_worker_stopped=args.confirm_worker_stopped,
            ),
            indent=2,
        ))
        return 0
    except OperatorError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
