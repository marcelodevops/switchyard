"""Independent per-job output collector for the production supervisor (P1.6c.2).

The collector owns the read end of the worker's stdout/stderr pipe in its own
process session. The supervisor retains neither end of the pipe after spawn, so
a supervisor SIGKILL cannot cause EPIPE/SIGPIPE in the worker or interrupt
output capture.

Output is finalized only upon confirmed pipe EOF (all writers closed).
"""
from __future__ import annotations

import argparse
import fcntl
import json
import os
from pathlib import Path
import sys
import time

SRC_ROOT = Path(__file__).resolve().parents[2]
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

from switchyard.supervisor import identity  # noqa: E402
from switchyard.supervisor.output_store import (  # noqa: E402
    OutputStorageError,
    OutputStore,
    OutputValidationError,
    validate_job_id,
)

EXIT_OK = 0
EXIT_STORAGE = 3
EXIT_DUPLICATE = 4
READ_SIZE = 65_536
_O_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)


def collector_argv(log_dir: Path, job_id: str, max_bytes: int) -> list[str]:
    """Return the argv to spawn the independent collector module."""
    return [
        sys.executable,
        "-m",
        "switchyard.supervisor.collector",
        "--log-dir",
        str(log_dir),
        "--job-id",
        job_id,
        "--max-bytes",
        str(max_bytes),
    ]


def collector_record_path(log_dir: Path, job_id: str) -> Path:
    validate_job_id(job_id)
    return Path(log_dir) / f"{job_id}.collector.json"


def collector_lock_path(log_dir: Path, job_id: str) -> Path:
    validate_job_id(job_id)
    return Path(log_dir) / f"{job_id}.collector.lock"


def read_collector_record(log_dir: Path, job_id: str) -> dict | None:
    path = collector_record_path(log_dir, job_id)
    try:
        fd = os.open(path, os.O_RDONLY | _O_NOFOLLOW)
    except FileNotFoundError:
        return None
    except OSError:
        return None
    try:
        with os.fdopen(fd, "r", encoding="utf-8") as stream:
            data = json.load(stream)
        return data if isinstance(data, dict) else None
    except (OSError, json.JSONDecodeError, ValueError):
        return None


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_collector_record(log_dir: Path, job_id: str, payload: dict) -> None:
    path = collector_record_path(log_dir, job_id)
    tmp = Path(log_dir) / f".{job_id}.collector.{os.getpid()}.tmp"
    encoded = (json.dumps(payload, sort_keys=True) + "\n").encode("utf-8")
    fd = os.open(tmp, os.O_CREAT | os.O_WRONLY | os.O_TRUNC | _O_NOFOLLOW, 0o600)
    try:
        os.write(fd, encoded)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, path)
    _fsync_dir(Path(log_dir))


def collect(log_dir: Path, job_id: str, max_bytes: int) -> int:
    validate_job_id(job_id)
    if type(max_bytes) is not int or max_bytes <= 0:
        raise ValueError("max_bytes must be a positive integer")
    store = OutputStore(log_dir, max_job_bytes=max_bytes)
    lock_path = collector_lock_path(log_dir, job_id)
    lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | _O_NOFOLLOW, 0o600)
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

        pid = os.getpid()
        start_tok = identity.start_token(pid)
        if not start_tok:
            print(
                f"collector: unavailable start token for pid {pid}",
                file=sys.stderr,
                flush=True,
            )
            return EXIT_STORAGE

        started_at = time.time()
        base_record = {
            "job_id": job_id,
            "collector_pid": pid,
            "collector_start_token": start_tok,
            "max_bytes": max_bytes,
            "started_at": started_at,
        }
        _write_collector_record(
            log_dir,
            job_id,
            {**base_record, "status": "ready", "eof_confirmed": False},
        )

        storage_failed = False
        storage_error: str | None = None
        while True:
            try:
                chunk = os.read(0, READ_SIZE)
            except InterruptedError:
                continue
            except OSError as exc:
                print(f"collector: pipe read error: {exc}", file=sys.stderr, flush=True)
                return EXIT_STORAGE
            if not chunk:
                break
            if not storage_failed:
                try:
                    store.append(job_id, chunk)
                except (OutputStorageError, OutputValidationError, OSError) as exc:
                    storage_failed = True
                    storage_error = str(exc)
                    print(f"collector: {exc}", file=sys.stderr, flush=True)
                    try:
                        _write_collector_record(
                            log_dir,
                            job_id,
                            {
                                **base_record,
                                "status": "storage_failed",
                                "eof_confirmed": False,
                                "error": storage_error,
                            },
                        )
                    except OSError:
                        pass

        if storage_failed:
            try:
                _write_collector_record(
                    log_dir,
                    job_id,
                    {
                        **base_record,
                        "status": "storage_failed",
                        "eof_confirmed": True,
                        "exit_code": EXIT_STORAGE,
                        "error": storage_error,
                        "finished_at": time.time(),
                    },
                )
            except OSError:
                pass
            return EXIT_STORAGE

        store.finalize(job_id)
        _write_collector_record(
            log_dir,
            job_id,
            {
                **base_record,
                "status": "exited_ok",
                "eof_confirmed": True,
                "exit_code": EXIT_OK,
                "finished_at": time.time(),
            },
        )
        return EXIT_OK
    except (OutputStorageError, OutputValidationError, OSError) as exc:
        print(f"collector: {exc}", file=sys.stderr, flush=True)
        return EXIT_STORAGE
    finally:
        os.close(lock_fd)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--log-dir", required=True)
    parser.add_argument("--job-id", required=True)
    parser.add_argument("--max-bytes", type=int, required=True)
    args = parser.parse_args(argv)
    return collect(Path(args.log_dir), args.job_id, args.max_bytes)


if __name__ == "__main__":
    raise SystemExit(main())
