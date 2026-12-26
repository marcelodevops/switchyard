"""Interactive terminal input for local supervisor dispatch."""
from __future__ import annotations

import argparse
from pathlib import Path
from uuid import uuid4

from ..config import build_registry_from_config
from ..worker_setup import saved_workers_path
from .client import ProtocolError, SupervisorClient, SupervisorUnavailable
from .local import LocalSupervisorSession, parse_workspace_arg


def _show_result(client: SupervisorClient, job_id: str) -> None:
    result = client.result(job_id)
    print(f"Job {job_id} · {result['state']}")
    if result.get("quarantined"):
        print("Workspace quarantined. See the local supervisor runbook for recovery.")
    while True:
        output = result.get("output", "")
        if output:
            print(output, end="" if output.endswith("\n") else "\n")
        if not result.get("has_more"):
            break
        result = client.result(job_id, offset=result["next_offset"])
    if result.get("truncated"):
        print("Output was truncated.")
    if result.get("output_incomplete"):
        print("Output may be incomplete.")


def _prompt_loop(client: SupervisorClient, worker: str, poll_interval: float = 5.0) -> None:
    print("Enter a prompt, /result JOB_ID to inspect a job, or /quit to exit.")
    while True:
        try:
            prompt = input("switchyard> ").strip()
        except EOFError:
            return
        if prompt == "/quit":
            return
        if not prompt:
            continue
        if prompt == "/result" or prompt.startswith("/result "):
            _, _, job_id = prompt.partition(" ")
            if not job_id.strip():
                print("Usage: /result JOB_ID")
                continue
            try:
                _show_result(client, job_id.strip())
            except (ProtocolError, SupervisorUnavailable) as exc:
                print(f"Could not read result: {exc}")
            continue
        key = uuid4().hex
        print(f"Submitting to {worker}. Idempotency key: {key}", flush=True)
        try:
            submitted = client.submit(worker, "workspace", prompt, idempotency_key=key)
        except (ProtocolError, SupervisorUnavailable) as exc:
            print(f"Submission did not return a job ID: {exc}")
            continue
        job_id = submitted["job_id"]
        print(f"Job {job_id} accepted.", flush=True)
        try:
            while client.wait(job_id, timeout_seconds=poll_interval)["state"] in {"queued", "running"}:
                pass
            _show_result(client, job_id)
        except (ProtocolError, SupervisorUnavailable) as exc:
            print(f"Could not retrieve job {job_id}: {exc}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="switchyard-shell", description="Dispatch prompts from a local Git worktree."
    )
    parser.add_argument("worktree", type=Path, nargs="?", default=Path.cwd())
    parser.add_argument("--worker")
    parser.add_argument("--workers-config", type=Path)
    parser.add_argument("--state-dir", type=Path)
    parser.add_argument("--poll-interval", type=float, default=5.0)
    args = parser.parse_args(argv)
    if not 0.05 <= args.poll_interval <= 300:
        parser.error("--poll-interval must be between 0.05 and 300 seconds")

    try:
        alias, root = parse_workspace_arg(f"workspace={args.worktree}")
        config = args.workers_config
        if config is None and saved_workers_path().exists():
            config = saved_workers_path()
        worker = args.worker or "agy"
        if config is not None:
            workers = build_registry_from_config(config.expanduser()).get_available_workers()
            names = [entry.name for entry in workers]
            if args.worker is None and worker not in names and names:
                worker = names[0]
            if worker not in names:
                raise ValueError(f"worker {worker!r} is not enabled in {config}")
        with LocalSupervisorSession(
            {alias: root}, state_dir=args.state_dir, workers_config=config
        ) as session:
            client = session.client
            assert client is not None
            print(f"Worker: {worker}\nWorktree: {root}\nState: {session.state_dir}")
            _prompt_loop(client, worker, args.poll_interval)
    except KeyboardInterrupt:
        print("\nSession stopped. Job records remain in the supervisor state directory.")
        return 130
    except (OSError, RuntimeError, ValueError, ProtocolError) as exc:
        parser.exit(1, f"switchyard-shell: {exc}\n")
    return 0
