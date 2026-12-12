#!/usr/bin/env python3
"""Supervisor side: persist the launch expectation, then start one guardian.

This is the whole supervisor-side surface of the experiment.  It is deliberately
small because the point is *who owns the worker*, not a new supervisor:

1. before anything is spawned, persist an **expectation** for the job - job id,
   launch tag, launch generation and worker argv digest - so the guardian and a
   later recovery both judge the launch against an authority that predates it;
2. start ``guardian.py`` in a new session.  The guardian, not the supervisor,
   becomes the worker's parent and the only process that can ``waitpid`` it.

As a convenience for the crash tests, this module is also runnable: it spawns a
guardian and then holds the process open (``--hold``), so a test can ``SIGKILL``
the "supervisor" and observe that the worker and its guardian keep going.  It is
not a production supervisor, a job store, or a dispatcher.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from experiments.exit_guardian import evidence
from experiments.exit_guardian.guardian import (
    GENERATION_ENV, JOB_ID_ENV, STATE_DIR_ENV, TAG_ENV, WORKER_LOG_ENV, argv_digest,
)

GUARDIAN = Path(__file__).with_name("guardian.py")


def prepare(state_dir: Path, *, job_id: str, launch_tag: str,
            launch_generation: str, worker_argv: list[str]) -> Path:
    """Persist the expectation.  Evidence is append-only: a job is never replayed."""
    state_dir = evidence.ensure_layout(state_dir)
    payload = {
        "version": evidence.VERSION,
        "kind": evidence.KIND_EXPECTATION,
        "job_id": job_id,
        "launch_tag": launch_tag,
        "launch_generation": launch_generation,
        "worker_argv_sha256": argv_digest(worker_argv),
        "created_at": time.time(),
    }
    path = evidence.expectation_path(state_dir, job_id)
    evidence.write(path, payload)
    return path


def spawn(state_dir: Path, *, job_id: str, launch_tag: str,
          launch_generation: str, worker_argv: list[str],
          worker_log: Path | None = None,
          extra_env: dict[str, str] | None = None) -> subprocess.Popen:
    """Prepare the expectation and start the guardian in its own session."""
    state_dir = Path(state_dir).expanduser().resolve()
    prepare(
        state_dir, job_id=job_id, launch_tag=launch_tag,
        launch_generation=launch_generation, worker_argv=worker_argv,
    )
    worker_log = worker_log or evidence.worker_log_path(state_dir, job_id)
    environment = {
        **os.environ,
        STATE_DIR_ENV: str(state_dir),
        JOB_ID_ENV: job_id,
        TAG_ENV: launch_tag,
        GENERATION_ENV: launch_generation,
        WORKER_LOG_ENV: str(worker_log),
        **(extra_env or {}),
    }
    environment.pop("PYTHONWARNINGS", None)
    guardian_log = evidence.guardian_log_path(state_dir, job_id)
    guardian_log.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    with guardian_log.open("ab") as handle:
        return subprocess.Popen(
            [sys.executable, "-P", str(GUARDIAN), *worker_argv],
            cwd=str(state_dir),
            stdin=subprocess.DEVNULL,
            stdout=handle,
            stderr=handle,
            start_new_session=True,
            close_fds=True,
            env=environment,
        )


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", required=True)
    parser.add_argument("--job-id", required=True)
    parser.add_argument("--tag", required=True)
    parser.add_argument("--generation", required=True)
    parser.add_argument("--worker-log")
    parser.add_argument("--hold", type=float, default=0.0,
                        help="seconds to keep this 'supervisor' process alive")
    parser.add_argument("worker", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    worker = args.worker
    if worker and worker[0] == "--":
        worker = worker[1:]
    if not worker:
        parser.error("a worker command is required after --")
    try:
        process = spawn(
            Path(args.state_dir), job_id=args.job_id, launch_tag=args.tag,
            launch_generation=args.generation, worker_argv=worker,
            worker_log=Path(args.worker_log) if args.worker_log else None,
        )
    except (evidence.EvidenceError, OSError, ValueError) as exc:
        print(f"launch refused: {exc}", file=sys.stderr, flush=True)
        return 2
    print(json.dumps({
        "job_id": args.job_id, "guardian_pid": process.pid,
        "state_dir": str(Path(args.state_dir).resolve()),
    }), flush=True)
    if args.hold:
        try:
            time.sleep(args.hold)
        except KeyboardInterrupt:
            pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
