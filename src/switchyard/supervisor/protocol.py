"""Versioned JSON-line protocol for the production supervisor Unix socket."""
from __future__ import annotations

import json

PROTOCOL_VERSION = 1
MAX_REQUEST_BYTES = 128 * 1024
OPERATIONS = frozenset({"ping", "targets", "list", "result", "acknowledge", "submit", "wait", "stop"})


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


def require_str(args: dict, key: str, *, max_bytes: int | None = None) -> str:
    value = args.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ProtocolError("bad_request", f"{key} must be a non-empty string")
    if max_bytes is not None and len(value.encode("utf-8")) > max_bytes:
        raise ProtocolError("bad_request", f"{key} exceeds {max_bytes} UTF-8 bytes")
    return value


def require_optional_str(args: dict, key: str) -> str | None:
    if key not in args or args[key] is None:
        return None
    value = args[key]
    if not isinstance(value, str):
        raise ProtocolError("bad_request", f"{key} must be a string")
    return value


def require_bool(args: dict, key: str, default: bool = False) -> bool:
    value = args.get(key, default)
    if type(value) is not bool:
        raise ProtocolError("bad_request", f"{key} must be a boolean")
    return value


def require_int(
    args: dict,
    key: str,
    *,
    default: int | None = None,
    min_value: int | None = None,
    max_value: int | None = None,
) -> int:
    value = default if key not in args else args[key]
    if type(value) is not int:
        raise ProtocolError("bad_request", f"{key} must be an integer")
    if min_value is not None and value < min_value:
        raise ProtocolError("bad_request", f"{key} must be >= {min_value}")
    if max_value is not None and value > max_value:
        raise ProtocolError("bad_request", f"{key} must be <= {max_value}")
    return value


def require_optional_int(
    args: dict,
    key: str,
    *,
    min_value: int | None = None,
    max_value: int | None = None,
) -> int | None:
    if key not in args or args[key] is None:
        return None
    return require_int(args, key, min_value=min_value, max_value=max_value)


def require_float(
    args: dict,
    key: str,
    *,
    default: float | None = None,
    min_value: float | None = None,
    max_value: float | None = None,
) -> float:
    value = default if key not in args else args[key]
    if type(value) not in (int, float):
        raise ProtocolError("bad_request", f"{key} must be a number")
    result = float(value)
    if min_value is not None and result < min_value:
        raise ProtocolError("bad_request", f"{key} must be >= {min_value}")
    if max_value is not None and result > max_value:
        raise ProtocolError("bad_request", f"{key} must be <= {max_value}")
    return result
