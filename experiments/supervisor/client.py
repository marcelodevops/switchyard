"""Stateless client for the persistent worker supervisor.

Each call opens its own connection, sends one JSON request and closes.  A
client process may exit at any moment without affecting the supervisor or the
workers it started.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import socket
import sys

from .journal import Heartbeat
from .protocol import ProtocolError, VERSION, decode_response, encode


class SupervisorUnavailable(RuntimeError):
    """No supervisor is reachable at the socket (not running, crashed, stopped)."""


class SupervisorClient:
    def __init__(self, socket_path: Path | str, state_dir: Path | str | None = None):
        self.socket_path = Path(socket_path)
        self.state_dir = Path(state_dir) if state_dir is not None else self.socket_path.parent

    # -- transport ---------------------------------------------------------
    def token(self) -> str:
        try:
            return (self.state_dir / "token").read_text().strip()
        except OSError as exc:
            raise SupervisorUnavailable(f"no client token in {self.state_dir}") from exc

    def call(self, op: str, socket_timeout: float = 10.0, **args) -> dict:
        request = {"v": VERSION, "op": op, "args": args, "token": self.token()}
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(socket_timeout)
        try:
            try:
                sock.connect(str(self.socket_path))
            except (FileNotFoundError, ConnectionRefusedError, socket.timeout, OSError) as exc:
                raise SupervisorUnavailable(
                    f"supervisor unreachable at {self.socket_path}: {exc}"
                ) from exc
            try:
                sock.sendall(encode(request))
                buffer = b""
                while b"\n" not in buffer:
                    block = sock.recv(65536)
                    if not block:
                        break
                    buffer += block
            except (BrokenPipeError, ConnectionResetError, socket.timeout) as exc:
                raise SupervisorUnavailable(
                    f"supervisor closed the connection: {exc}"
                ) from exc
        finally:
            sock.close()
        if not buffer.strip():
            raise SupervisorUnavailable("supervisor closed the connection without a response")
        return decode_response(buffer.split(b"\n", 1)[0])

    # -- operations --------------------------------------------------------
    def ping(self, timeout: float = 5.0) -> dict:
        return self.call("ping", socket_timeout=timeout)

    def targets(self) -> dict:
        return self.call("targets")

    def submit(self, worker: str, workspace: str, prompt: str) -> dict:
        return self.call("submit", worker=worker, workspace=workspace, prompt=prompt)

    def result(self, job_id: str, offset: int = 0, forget: bool = False) -> dict:
        return self.call("result", job_id=job_id, offset=offset, forget=forget)

    def list(self) -> dict:
        return self.call("list")

    def wait(self, job_id: str, timeout: float = 10.0, offset: int = 0) -> dict:
        return self.call(
            "wait", socket_timeout=timeout + 5,
            job_id=job_id, offset=offset, timeout=timeout,
        )

    def acknowledge(self, job_id: str, note: str = "") -> dict:
        return self.call("acknowledge", job_id=job_id, note=note)

    def stop(self) -> dict:
        return self.call("stop")

    def heartbeat_age(self) -> float | None:
        """Stale heartbeat is a hint, not proof that workers stopped."""
        return Heartbeat(self.state_dir).age()


def _client_from_args(args) -> SupervisorClient:
    if args.state_dir is not None:
        return SupervisorClient(Path(args.state_dir) / "supervisor.sock", args.state_dir)
    from .supervisor import load_config

    config = load_config(args.config)
    return SupervisorClient(config.socket_path, config.state_dir)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Talk to a running worker supervisor")
    parser.add_argument("--config", type=Path)
    parser.add_argument("--state-dir", type=Path)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("ping")
    sub.add_parser("targets")
    sub.add_parser("list")
    sub.add_parser("stop")
    submit = sub.add_parser("submit")
    submit.add_argument("--worker", required=True)
    submit.add_argument("--workspace", required=True)
    submit.add_argument("--prompt", required=True)
    result = sub.add_parser("result")
    result.add_argument("job_id")
    result.add_argument("--offset", type=int, default=0)
    result.add_argument("--forget", action="store_true")
    wait = sub.add_parser("wait")
    wait.add_argument("job_id")
    wait.add_argument("--timeout", type=float, default=10.0)
    wait.add_argument("--offset", type=int, default=0)
    ack = sub.add_parser("acknowledge")
    ack.add_argument("job_id")
    ack.add_argument("--note", default="")
    args = parser.parse_args(argv)
    if args.config is None and args.state_dir is None:
        parser.error("pass --config or --state-dir")
    try:
        client = _client_from_args(args)
        if args.command == "ping":
            payload = client.ping()
        elif args.command == "targets":
            payload = client.targets()
        elif args.command == "list":
            payload = client.list()
        elif args.command == "stop":
            payload = client.stop()
        elif args.command == "submit":
            payload = client.submit(args.worker, args.workspace, args.prompt)
        elif args.command == "result":
            payload = client.result(args.job_id, args.offset, args.forget)
        elif args.command == "wait":
            payload = client.wait(args.job_id, args.timeout, args.offset)
        else:
            payload = client.acknowledge(args.job_id, args.note)
    except (SupervisorUnavailable, ProtocolError) as exc:
        print(json.dumps({"ok": False, "error": str(exc)}))
        return 1
    print(json.dumps(payload))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
