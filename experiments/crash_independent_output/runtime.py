"""Supervisor-side half of the crash-independent output prototype.

Launch sequence (all three processes are independent sessions):

    supervisor ──pipe(read end)──> collector ──spool files──> disk
        │
        └──spawn──> worker (stdout/stderr = pipe write end)

After ``launch`` returns, the supervisor owns no end of the pipe. Its death
closes nothing the worker can observe. Restarted supervisors use ``read`` /
``metadata`` and never re-launch a job id that already has a job record.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from .spool import (
    BoundedSpool,
    DEFAULT_MAX_JOB_BYTES,
    SpoolError,
    validate_job_id,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
COLLECTOR_MODULE = "experiments.crash_independent_output.collector"
_O_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)


class LaunchError(RuntimeError):
    """Raised when a job cannot be launched or has already been launched."""


@dataclass(frozen=True)
class Launch:
    job_id: str
    worker_pid: int
    collector_pid: int
    max_bytes: int


def jobs_dir(spool_dir: Path) -> Path:
    return Path(spool_dir) / "jobs"


def job_record_path(spool_dir: Path, job_id: str) -> Path:
    validate_job_id(job_id)
    return jobs_dir(spool_dir) / f"{job_id}.json"


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_json_atomic(path: Path, payload: dict) -> None:
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    data = json.dumps(payload, sort_keys=True).encode("utf-8")
    fd = os.open(tmp, os.O_CREAT | os.O_WRONLY | os.O_TRUNC | _O_NOFOLLOW, 0o600)
    try:
        os.write(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, path)
    _fsync_dir(path.parent)


def _reserve(spool_dir: Path, job_id: str, max_bytes: int) -> Path:
    path = job_record_path(spool_dir, job_id)
    path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    try:
        fd = os.open(
            path,
            os.O_CREAT | os.O_EXCL | os.O_WRONLY | _O_NOFOLLOW,
            0o600,
        )
    except FileExistsError as exc:
        raise LaunchError(
            f"job {job_id} already has a launch record; refusing duplicate execution"
        ) from exc
    try:
        os.write(fd, json.dumps({
            "job_id": job_id,
            "state": "launching",
            "max_bytes": max_bytes,
            "created_at": time.time(),
        }).encode("utf-8"))
        os.fsync(fd)
    finally:
        os.close(fd)
    _fsync_dir(path.parent)
    return path


def launch(
    job_id: str,
    argv: list[str],
    *,
    spool_dir: Path,
    max_bytes: int = DEFAULT_MAX_JOB_BYTES,
    cwd: str | Path | None = None,
    env: dict[str, str] | None = None,
) -> Launch:
    """Spawn a collector and a worker around one pipe and return immediately."""
    validate_job_id(job_id)
    if not argv:
        raise LaunchError("no worker command supplied")
    if type(max_bytes) is not int or max_bytes <= 0:
        raise LaunchError("max_bytes must be a positive integer")
    spool = BoundedSpool(spool_dir, job_id, max_bytes=max_bytes)
    record_path = _reserve(spool.spool_dir, job_id, max_bytes)

    collector_env = {**os.environ, **(env or {})}
    existing = collector_env.get("PYTHONPATH")
    collector_env["PYTHONPATH"] = (
        str(REPO_ROOT) + (os.pathsep + existing if existing else "")
    )
    collector_log_path = spool.spool_dir / f"{job_id}.collector.log"
    read_fd, write_fd = os.pipe()
    collector = None
    try:
        with collector_log_path.open("ab") as collector_log:
            collector = subprocess.Popen(
                [
                    sys.executable,
                    "-P",
                    "-m",
                    COLLECTOR_MODULE,
                    "--spool-dir",
                    str(spool.spool_dir),
                    "--job-id",
                    job_id,
                    "--max-bytes",
                    str(max_bytes),
                ],
                cwd=str(REPO_ROOT),
                stdin=read_fd,
                stdout=subprocess.DEVNULL,
                stderr=collector_log,
                start_new_session=True,
                close_fds=True,
                env=collector_env,
            )
    finally:
        os.close(read_fd)

    try:
        worker = subprocess.Popen(
            argv,
            cwd=str(cwd) if cwd is not None else None,
            stdin=subprocess.DEVNULL,
            stdout=write_fd,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            close_fds=True,
            env={**os.environ, **(env or {})} if env is not None else None,
        )
    except (OSError, ValueError) as exc:
        _write_json_atomic(record_path, {
            "job_id": job_id,
            "state": "launch_failed",
            "error": str(exc),
            "collector_pid": collector.pid,
            "max_bytes": max_bytes,
            "created_at": time.time(),
        })
        raise LaunchError(f"worker could not be started: {exc}") from exc
    finally:
        os.close(write_fd)

    launch = Launch(job_id, worker.pid, collector.pid, max_bytes)
    _write_json_atomic(record_path, {
        **asdict(launch),
        "state": "launched",
        "created_at": time.time(),
    })
    return launch


def status(job_id: str, *, spool_dir: Path) -> dict:
    path = job_record_path(spool_dir, job_id)
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise LaunchError(f"unknown job {job_id}") from exc
    except (OSError, json.JSONDecodeError) as exc:
        raise LaunchError(f"unreadable job record for {job_id}: {exc}") from exc


def _spool(job_id: str, spool_dir: Path) -> BoundedSpool:
    record = status(job_id, spool_dir=spool_dir)
    max_bytes = int(record.get("max_bytes", DEFAULT_MAX_JOB_BYTES))
    return BoundedSpool(spool_dir, job_id, max_bytes=max_bytes)


def metadata(job_id: str, *, spool_dir: Path) -> dict:
    return _spool(job_id, spool_dir).metadata()


def read(
    job_id: str,
    *,
    spool_dir: Path,
    offset: int = 0,
    limit: int | None = None,
):
    return _spool(job_id, spool_dir).read(offset=offset, limit=limit)


def read_all(job_id: str, *, spool_dir: Path) -> tuple[str, dict]:
    """Drain everything currently available; safe to call while the worker runs."""
    spool = _spool(job_id, spool_dir)
    pieces: list[str] = []
    offset = 0
    while True:
        chunk = spool.read(offset=offset)
        pieces.append(chunk.text)
        offset = chunk.next_offset
        if not chunk.has_more:
            break
    return "".join(pieces), spool.metadata()
