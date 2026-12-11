"""CLI stand-in for a supervisor process.

``run`` launches a job and then just stays alive; killing it with SIGKILL is the
crash injection used by the tests. ``read`` / ``status`` are the restart-side
operations: they work from files alone and never re-launch anything.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import time

from . import runtime
from .spool import SpoolError, SpoolValidationError


def _cmd_run(args) -> int:
    launch = runtime.launch(
        args.job_id,
        args.command,
        spool_dir=Path(args.spool_dir),
        max_bytes=args.max_bytes,
        cwd=args.cwd,
    )
    print(json.dumps({
        "job_id": launch.job_id,
        "worker_pid": launch.worker_pid,
        "collector_pid": launch.collector_pid,
        "max_bytes": launch.max_bytes,
    }), flush=True)
    # Deliberately no cleanup on the way out: the collector and worker are
    # independent, and a supervisor that exits or is killed must not close
    # their pipe or finalize their output.
    while True:
        time.sleep(3600)


def _cmd_read(args) -> int:
    chunk = runtime.read(
        args.job_id, spool_dir=Path(args.spool_dir), offset=args.offset,
        limit=args.limit,
    )
    print(json.dumps({
        "text": chunk.text,
        "offset": chunk.offset,
        "next_offset": chunk.next_offset,
        "total_bytes": chunk.total_bytes,
        "has_more": chunk.has_more,
        "truncated": chunk.truncated,
        "dropped_bytes": chunk.dropped_bytes,
        "finalized": chunk.finalized,
    }), flush=True)
    return 0


def _cmd_status(args) -> int:
    record = runtime.status(args.job_id, spool_dir=Path(args.spool_dir))
    meta = runtime.metadata(args.job_id, spool_dir=Path(args.spool_dir))
    print(json.dumps({"record": record, "output": meta}, sort_keys=True), flush=True)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--spool-dir", required=True)
    sub = parser.add_subparsers(dest="op", required=True)

    run = sub.add_parser("run")
    run.add_argument("--job-id", required=True)
    run.add_argument("--max-bytes", type=int, required=True)
    run.add_argument("--cwd")
    run.add_argument("command", nargs=argparse.REMAINDER)
    run.set_defaults(func=_cmd_run)

    read = sub.add_parser("read")
    read.add_argument("--job-id", required=True)
    read.add_argument("--offset", type=int, default=0)
    read.add_argument("--limit", type=int, default=None)
    read.set_defaults(func=_cmd_read)

    status = sub.add_parser("status")
    status.add_argument("--job-id", required=True)
    status.set_defaults(func=_cmd_status)

    args = parser.parse_args(argv)
    if getattr(args, "command", None) and args.command[0] == "--":
        args.command = args.command[1:]
    try:
        return args.func(args)
    except (runtime.LaunchError, SpoolError, SpoolValidationError) as exc:
        print(f"error: {exc}")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
