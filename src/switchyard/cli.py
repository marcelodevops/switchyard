"""Command Line Interface for Switchyard."""

import argparse
import asyncio
import sys
from pathlib import Path

from switchyard.config import build_registry_from_config
from switchyard.graph import Switchyard
from switchyard.models import Cost, Speed, Task
from switchyard.registry import WorkerRegistry
from switchyard.router import NoEligibleWorkerError, Router
from switchyard.worker import MockWorker


def build_default_registry() -> WorkerRegistry:
    """Create a default registry populated with standard mock workers."""
    registry = WorkerRegistry()
    registry.register(
        MockWorker(
            name="codex",
            capabilities={"coding", "debugging", "repo-editing"},
            speed=Speed.FAST,
            cost=Cost.HIGH,
        )
    )
    registry.register(
        MockWorker(
            name="copilot",
            capabilities={"coding", "quick-edits"},
            speed=Speed.FAST,
            cost=Cost.MEDIUM,
        )
    )
    registry.register(
        MockWorker(
            name="agy",
            capabilities={"coding", "reasoning", "orchestration"},
            speed=Speed.MEDIUM,
            cost=Cost.MEDIUM,
        )
    )
    registry.register(
        MockWorker(
            name="qwen-local",
            capabilities={"reasoning", "analysis", "summarization", "devops"},
            speed=Speed.MEDIUM,
            cost=Cost.FREE,
        )
    )
    return registry


def cmd_workers(registry: WorkerRegistry, args: argparse.Namespace) -> int:
    """List registered workers and their attributes."""
    print("Registered Workers:")
    for worker in registry.list_workers():
        status = "available" if worker.is_available() else "unavailable"
        caps = ", ".join(sorted(worker.capabilities))
        print(f"  • {worker.name} ({status})")
        print(f"      capabilities : {caps}")
        print(f"      speed        : {worker.speed.value}")
        print(f"      cost         : {worker.cost.value}")
    return 0


def cmd_route(registry: WorkerRegistry, args: argparse.Namespace) -> int:
    """Route a task deterministically and print the decision explanation."""
    task = Task(
        prompt=args.prompt,
        required_capabilities=set(args.capability or []),
        prefer_speed=args.prefer_speed,
        prefer_cost=args.prefer_cost,
    )
    router = Router(registry)
    try:
        decision = router.route(task)
        print(decision.reason)
        return 0
    except NoEligibleWorkerError as e:
        print(f"Error: {e}", file=sys.stderr)
        return 1


async def _run_task(registry: WorkerRegistry, task: Task) -> int:
    app = Switchyard(registry=registry)
    try:
        state = await app.run(task)
        print(state["routing_reason"])
        print("\n--- Worker Result ---")
        res = state["result"]
        if res:
            print(f"Worker : {res.worker_name}")
            print(f"Output : {res.output}")
            return 0 if res.success else 1
        return 1
    except NoEligibleWorkerError as e:
        print(f"Error: {e}", file=sys.stderr)
        return 1


def cmd_run(registry: WorkerRegistry, args: argparse.Namespace) -> int:
    """Route and dispatch a task through the LangGraph pipeline."""
    task = Task(
        prompt=args.prompt,
        required_capabilities=set(args.capability or []),
        prefer_speed=args.prefer_speed,
        prefer_cost=args.prefer_cost,
    )
    return asyncio.run(_run_task(registry, task))


def create_parser() -> argparse.ArgumentParser:
    """Build the argument parser for switchyard CLI."""
    parser = argparse.ArgumentParser(
        prog="switchyard",
        description="Switchyard: Deterministic AI agent routing and dispatch",
    )
    parser.add_argument(
        "--config",
        type=Path,
        help="TOML file declaring the worker registry",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("setup", help="Configure a local agent interactively")
    p_init = subparsers.add_parser("init", help="Open a named Git worktree and start an interactive prompt")
    p_init.add_argument("name", help="Name of the worktree and its Switchyard session")
    p_init.add_argument("--worker", help="Configured worker to dispatch to")
    p_init.add_argument("--detach", action="store_true", help="Start a persistent supervisor and print MCP connection details")
    p_init.add_argument("--connect", choices=["codex"], help="Register this named session with a client (implies --detach)")
    p_init.add_argument(
        "--additional-worktree", action="append", default=[], metavar="NAME",
        help="Create another isolated named worktree for the detached supervisor (repeatable)",
    )

    p_connect = subparsers.add_parser("connect", help="Register an already running named session with Codex")
    p_connect.add_argument("name", help="Existing named session in the current project")

    # Subcommand: workers
    subparsers.add_parser("workers", help="List registered workers")

    # Subcommand: route
    p_route = subparsers.add_parser("route", help="Route task without executing")
    p_route.add_argument("prompt", help="Task prompt description")
    p_route.add_argument(
        "-c",
        "--capability",
        action="append",
        dest="capability",
        help="Required capability (can be specified multiple times)",
    )
    p_route.add_argument(
        "--prefer-speed",
        action="store_true",
        help="Prioritize worker execution speed",
    )
    p_route.add_argument(
        "--prefer-cost",
        action="store_true",
        help="Prioritize worker cost savings",
    )

    # Subcommand: run
    p_run = subparsers.add_parser("run", help="Route and execute task via LangGraph")
    p_run.add_argument("prompt", help="Task prompt description")
    p_run.add_argument(
        "-c",
        "--capability",
        action="append",
        dest="capability",
        help="Required capability (can be specified multiple times)",
    )
    p_run.add_argument(
        "--prefer-speed",
        action="store_true",
        help="Prioritize worker execution speed",
    )
    p_run.add_argument(
        "--prefer-cost",
        action="store_true",
        help="Prioritize worker cost savings",
    )

    return parser


def main(argv: list[str] | None = None) -> int:
    """Main CLI entrypoint."""
    parser = create_parser()
    args = parser.parse_args(argv)
    if args.command == "setup":
        from switchyard.worker_setup import setup_worker

        try:
            setup_worker()
        except (EOFError, KeyboardInterrupt):
            return 130
        except (OSError, ValueError) as exc:
            print(f"Error configuring worker: {exc}", file=sys.stderr)
            return 1
        return 0
    if args.command == "init":
        from switchyard.named_session import run_named_session

        try:
            return run_named_session(
                args.name, worker=args.worker, workers_config=args.config,
                detached=args.detach or args.connect is not None,
                additional_worktrees=args.additional_worktree, connect=args.connect,
            )
        except (OSError, RuntimeError, ValueError) as exc:
            print(f"Error preparing Switchyard session: {exc}", file=sys.stderr)
            return 1

    if args.command == "connect":
        from switchyard.named_session import connect_named_session

        try:
            return connect_named_session(args.name)
        except (OSError, RuntimeError, ValueError) as exc:
            print(f"Error connecting Switchyard session: {exc}", file=sys.stderr)
            return 1

    try:
        registry = (
            build_registry_from_config(args.config)
            if args.config
            else build_default_registry()
        )
    except (OSError, ValueError) as exc:
        print(f"Error loading worker config: {exc}", file=sys.stderr)
        return 1

    if args.command == "workers":
        return cmd_workers(registry, args)
    elif args.command == "route":
        return cmd_route(registry, args)
    elif args.command == "run":
        return cmd_run(registry, args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
