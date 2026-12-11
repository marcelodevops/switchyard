"""Independent per-job output collector.

The collector owns the read end of the worker's stdout/stderr pipe. It is
started in its own session by the supervisor-side launcher and is *not* a
child whose lifetime is tied to the supervisor. A supervisor SIGKILL therefore
cannot cause EPIPE in the worker and cannot stop capture.

It exits in exactly one normal case: the worker pipe reaches EOF, meaning every
writer (the worker and any descendants that inherited stdout) has closed it.
That EOF is the only input to finalization. Supervisor death is never treated as
EOF.
"""
from __future__ import annotations

import argparse
import fcntl
import json
import os
from pathlib import Path
import sys
import time

from .spool import BoundedSpool, SpoolError, SpoolValidationError, validate_job_id

EXIT_OK = 0
EXIT_STORAGE = 3
EXIT_DUPLICATE = 4
READ_SIZE = 65_536


def _write_collector_record(spool: BoundedSpool) -> None:
    path = spool.spool_dir / f"{spool.job_id}.collector.json"
    tmp = spool.spool_dir / f".{spool.job_id}.collector.{os.getpid()}.tmp"
    payload = json.dumps({
        "job_id": spool.job_id,
        "collector_pid": os.getpid(),
        "started_at": time.time(),
        "max_bytes": spool.max_bytes,
    }).encode("utf-8")
    fd = os.open(tmp, os.O_CREAT | os.O_WRONLY | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
    try:
        os.write(fd, payload)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, path)


def collect(spool_dir: Path, job_id: str, max_bytes: int) -> int:
    validate_job_id(job_id)
    spool = BoundedSpool(spool_dir, job_id, max_bytes=max_bytes)
    lock_fd = os.open(spool.lock_path(), os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            print(
                f"collector: another collector already owns job {job_id}",
                file=sys.stderr,
                flush=True,
            )
            return EXIT_DUPLICATE
        _write_collector_record(spool)
        while True:
            try:
                chunk = os.read(0, READ_SIZE)
            except InterruptedError:
                continue
            if not chunk:
                break
            spool.append(chunk)
        spool.finalize()
        return EXIT_OK
    except (SpoolError, SpoolValidationError, OSError) as exc:
        print(f"collector: {exc}", file=sys.stderr, flush=True)
        return EXIT_STORAGE
    finally:
        os.close(lock_fd)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--spool-dir", required=True)
    parser.add_argument("--job-id", required=True)
    parser.add_argument("--max-bytes", type=int, required=True)
    args = parser.parse_args(argv)
    return collect(Path(args.spool_dir), args.job_id, args.max_bytes)


if __name__ == "__main__":
    raise SystemExit(main())
