#!/usr/bin/env python3
"""Child-side launcher: record a durable launch receipt, then execve the worker."""
from __future__ import annotations

import os
from pathlib import Path
import sys

SRC_ROOT = Path(__file__).resolve().parents[2]
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

from switchyard.supervisor import identity, receipt  # noqa: E402

EXIT_CONFIG = receipt.REFUSED_EXIT


def _fail(message: str) -> int:
    print(f"launch refused: {message}", file=sys.stderr, flush=True)
    return EXIT_CONFIG


def main(argv: list[str]) -> int:
    if not argv:
        return _fail("no worker command was supplied")
    receipt_path = os.environ.get(receipt.PATH_ENV)
    job_id = os.environ.get("SWITCHYARD_JOB_ID")
    tag = os.environ.get(identity.TAG_ENV)
    generation = os.environ.get(receipt.GENERATION_ENV)
    for name, value in (
        (receipt.PATH_ENV, receipt_path),
        ("SWITCHYARD_JOB_ID", job_id),
        (identity.TAG_ENV, tag),
        (receipt.GENERATION_ENV, generation),
    ):
        if not value:
            return _fail(f"{name} is not set")
    pid = os.getpid()
    token = identity.start_token(pid)
    if token is None:
        return _fail(f"cannot read the kernel start token for pid {pid}")
    try:
        record = receipt.write(
            Path(receipt_path),
            job_id=job_id,
            pid=pid,
            start_token=token,
            tag=tag,
            generation=generation,
        )
    except (OSError, ValueError) as exc:
        return _fail(f"launch receipt could not be recorded: {exc}")
    assert record.pid == pid and record.phase == receipt.PRE_EXEC
    try:
        os.execvpe(argv[0], argv, os.environ)
    except OSError as exc:  # pragma: no cover
        return _fail(f"worker could not be executed: {exc}")


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
