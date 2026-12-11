"""Stateless Unix-domain-socket client for the production supervisor."""
from __future__ import annotations

import json
from pathlib import Path
import socket
import time

from .protocol import PROTOCOL_VERSION, ProtocolError


class SupervisorUnavailable(RuntimeError):
    """Raised when the supervisor socket or token is missing or unreachable."""


class SupervisorClient:
    """Connect, send one authenticated JSON-line request, read one response."""

    def __init__(self, socket_path: Path, state_dir: Path | None = None):
        self.socket_path = Path(socket_path)
        self.state_dir = Path(state_dir) if state_dir is not None else self.socket_path.parent

    def _read_token(self) -> str:
        token_path = self.state_dir / "token"
        try:
            token = token_path.read_text(encoding="utf-8").strip()
        except OSError as exc:
            raise SupervisorUnavailable(f"supervisor token unavailable: {exc}") from exc
        if not token:
            raise SupervisorUnavailable("supervisor token is empty")
        return token

    def request(self, op: str, args: dict | None = None, *, timeout: float = 5.0) -> dict:
        token = self._read_token()
        frame = (json.dumps({
            "v": PROTOCOL_VERSION,
            "op": op,
            "args": args or {},
            "token": token,
        }) + "\n").encode("utf-8")
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
                sock.settimeout(timeout)
                sock.connect(str(self.socket_path))
                sock.sendall(frame)
                chunks: list[bytes] = []
                while True:
                    chunk = sock.recv(65_536)
                    if not chunk:
                        break
                    chunks.append(chunk)
                    if b"\n" in chunk:
                        break
        except OSError as exc:
            raise SupervisorUnavailable(f"supervisor unreachable: {exc}") from exc
        raw = b"".join(chunks).splitlines()[0] if chunks else b""
        if not raw:
            raise SupervisorUnavailable("supervisor closed connection without a response")
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise SupervisorUnavailable("malformed response from supervisor") from exc
        if not payload.get("ok"):
            err = payload.get("error") or {}
            raise ProtocolError(err.get("code", "error"), err.get("message", "supervisor error"))
        return payload["result"]

    def ping(self, *, timeout: float = 2.0) -> dict:
        return self.request("ping", timeout=timeout)

    def targets(self, *, timeout: float = 5.0) -> dict:
        return self.request("targets", timeout=timeout)

    def submit(
        self,
        worker: str,
        workspace: str,
        prompt: str,
        *,
        idempotency_key: str | None = None,
        timeout: float = 15.0,
    ) -> dict:
        args: dict = {"worker": worker, "workspace": workspace, "prompt": prompt}
        if idempotency_key is not None:
            args["idempotency_key"] = idempotency_key
        return self.request("submit", args, timeout=timeout)

    def wait(
        self,
        job_id: str,
        timeout_seconds: float = 30.0,
        *,
        timeout: float | None = None,
    ) -> dict:
        sock_timeout = timeout if timeout is not None else max(timeout_seconds + 5.0, 10.0)
        return self.request(
            "wait",
            {"job_id": job_id, "timeout_seconds": timeout_seconds},
            timeout=sock_timeout,
        )

    def list(self, *, timeout: float = 5.0) -> dict:
        return self.request("list", timeout=timeout)

    def result(
        self,
        job_id: str,
        *,
        offset: int = 0,
        limit: int | None = None,
        forget: bool = False,
        timeout: float = 5.0,
    ) -> dict:
        args: dict = {"job_id": job_id, "offset": offset, "forget": forget}
        if limit is not None:
            args["limit"] = limit
        return self.request("result", args, timeout=timeout)

    def acknowledge(self, job_id: str, *, timeout: float = 5.0) -> dict:
        """Durably acknowledge a terminal or reconciled job (safely retryable)."""
        return self.request("acknowledge", {"job_id": job_id}, timeout=timeout)

    def stop(self, *, timeout: float = 5.0) -> dict:
        return self.request("stop", timeout=timeout)

    def heartbeat(self) -> dict | None:
        try:
            return json.loads((self.state_dir / "heartbeat.json").read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None

    def heartbeat_age(self) -> float | None:
        data = self.heartbeat()
        if not data or not isinstance(data.get("updated_at"), (int, float)):
            return None
        return max(0.0, time.time() - data["updated_at"])
