#!/usr/bin/env python3
"""Child-side launcher: record a durable launch receipt, then become the worker.

The supervisor never spawns the worker directly any more.  It spawns this
launcher, which is the process that will *become* the worker:

1. read the receipt path, job id, launch tag and generation from the environment
   the supervisor handed it;
2. record its own pid, kernel start token, tag, job id and launch generation
   atomically and durably (``receipt.write``), which raises instead of leaving a
   receipt that a crash could revoke, and which only returns once the receipt's
   directory entry *and* its confirmation record are on disk;
3. only then ``execve`` the real worker argv.

``execve`` keeps the pid and the start token, so the receipt written here
describes the process that runs the worker task.  Because step 3 never happens
when step 2 fails, a missing receipt means the worker task did not run.

What the receipt cannot say.  It is written *before* ``execve`` (its payload
says ``phase: pre-exec``), so it is evidence of launch identity, never of the
worker command having executed.  Whether the worker ran is observable only from
the outside, as this process's exit status.

Exit code 78 (``EX_CONFIG``) means the launch was refused before the worker task
executed: the receipt could not be written *durably* (a failed or contended
lock, a failed open, a short write, a full disk, or a directory that cannot be
fsynced).  Nothing durable was recorded, so recovery treats the job as
unresolved rather than as "never ran".
"""
from __future__ import annotations

import os
from pathlib import Path
import sys

# -P keeps the workspace cwd out of sys.path; add the repository root explicitly
# so this file can import the package it lives in.
ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from experiments.supervisor import identity, receipt  # noqa: E402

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
        (receipt.PATH_ENV, receipt_path), ("SWITCHYARD_JOB_ID", job_id),
        (identity.TAG_ENV, tag), (receipt.GENERATION_ENV, generation),
    ):
        if not value:
            return _fail(f"{name} is not set")
    pid = os.getpid()
    token = identity.start_token(pid)
    if token is None:
        return _fail(f"cannot read the kernel start token for pid {pid}")
    try:
        record = receipt.write(
            Path(receipt_path), job_id=job_id, pid=pid, start_token=token,
            tag=tag, generation=generation,
        )
    except (OSError, ValueError) as exc:
        return _fail(f"launch receipt could not be recorded: {exc}")
    # The worker task executes only after the receipt is durable.  Nothing is
    # written to the job log here: the log must stay the worker's own output.
    assert record.pid == pid and record.phase == receipt.PRE_EXEC
    try:
        os.execvpe(argv[0], argv, os.environ)
    except OSError as exc:  # pragma: no cover - only on a broken worker argv
        return _fail(f"worker could not be executed: {exc}")


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
