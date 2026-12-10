"""Versioned JSON-line protocol for the production supervisor Unix socket."""
from __future__ import annotations

import json

PROTOCOL_VERSION = 1
MAX_REQUEST_BYTES = 128 * 1024
OPERATIONS = frozenset({"ping", "targets", "list", "result", "stop"})


class ProtocolError(RuntimeError):
    """Structured error returned over the supervisor socket."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


def decode_request(raw: bytes) -> dict:
    """Parse and validate a single JSON-line request."""
    if len(raw) > MAX_REQUEST_BYTES:
        raise ProtocolError("too_large", "request exceeds maximum frame size")
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError("bad_request", "malformed JSON request") from exc
    if not isinstance(data, dict):
        raise ProtocolError("bad_request", "request must be a JSON object")
    if data.get("v") != PROTOCOL_VERSION:
        raise ProtocolError("bad_version", f"expected protocol version {PROTOCOL_VERSION}")
    op = data.get("op")
    if not isinstance(op, str) or op not in OPERATIONS:
        raise ProtocolError("unknown_op", "unknown or unsupported supervisor operation")
    args = data.get("args", {})
    if not isinstance(args, dict):
        raise ProtocolError("bad_request", "args must be a JSON object")
    token = data.get("token")
    if not isinstance(token, str) or not token:
        raise ProtocolError("unauthorized", "missing supervisor token")
    return {"v": PROTOCOL_VERSION, "op": op, "args": args, "token": token}


def encode_ok(result: dict) -> bytes:
    return (json.dumps({"ok": True, "result": result}) + "\n").encode("utf-8")


def encode_error(code: str, message: str) -> bytes:
    return (json.dumps({"ok": False, "error": {"code": code, "message": message}}) + "\n").encode("utf-8")


def require_str(args: dict, key: str) -> str:
    value = args.get(key)
    if not isinstance(value, str) or not value:
        raise ProtocolError("bad_request", f"{key} must be a non-empty string")
    return value


def require_bool(args: dict, key: str, default: bool = False) -> bool:
    value = args.get(key, default)
    if type(value) is not bool:
        raise ProtocolError("bad_request", f"{key} must be a boolean")
    return value
