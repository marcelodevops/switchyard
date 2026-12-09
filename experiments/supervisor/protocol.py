"""Newline-delimited JSON request/response protocol over a Unix domain socket.

One request per connection: connect, write one JSON object, read one JSON
object, close.  This keeps the client trivial (no framing state machine, no
reconnect logic) and makes client crashes harmless to the supervisor.
"""
from __future__ import annotations

import json

VERSION = 1
MAX_REQUEST_BYTES = 65_536
MAX_PROMPT_BYTES = 32_768

#: Client-visible operations.  Deliberately excludes any way to clear a
#: quarantined workspace: reconciliation is an operator action on the journal
#: (``experiments.supervisor.operator``), not something a client can do.
OPS = frozenset({
    "ping", "targets", "submit", "result", "list", "wait", "stop",
})


class ProtocolError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


def encode(payload: dict) -> bytes:
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode() + b"\n"


def encode_ok(result: dict) -> bytes:
    return encode({"ok": True, "result": result})


def encode_error(code: str, message: str) -> bytes:
    return encode({"ok": False, "error": {"code": code, "message": message}})


def decode_response(raw: bytes) -> dict:
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError("bad_response", "supervisor returned malformed JSON") from exc
    if not isinstance(payload, dict):
        raise ProtocolError("bad_response", "supervisor returned a non-object")
    if payload.get("ok") is True and isinstance(payload.get("result"), dict):
        return payload["result"]
    error = payload.get("error")
    if isinstance(error, dict) and isinstance(error.get("message"), str):
        raise ProtocolError(str(error.get("code", "error")), error["message"])
    raise ProtocolError("bad_response", "supervisor returned an unrecognized envelope")


def decode_request(raw: bytes) -> dict:
    if len(raw) > MAX_REQUEST_BYTES:
        raise ProtocolError("too_large", "request exceeds 65536 bytes")
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError("bad_request", "request is not valid UTF-8 JSON") from exc
    if not isinstance(payload, dict):
        raise ProtocolError("bad_request", "request must be a JSON object")
    if payload.get("v") != VERSION:
        raise ProtocolError("bad_version", f"protocol version must be {VERSION}")
    op = payload.get("op")
    if op not in OPS:
        raise ProtocolError("unknown_op", "unknown operation")
    args = payload.get("args", {})
    if not isinstance(args, dict):
        raise ProtocolError("bad_request", "args must be an object")
    token = payload.get("token")
    if not isinstance(token, str):
        raise ProtocolError("unauthorized", "missing supervisor token")
    return {"op": op, "args": args, "token": token}


def require_str(args: dict, name: str, *, max_bytes: int | None = None) -> str:
    value = args.get(name)
    if not isinstance(value, str) or not value.strip():
        raise ProtocolError("bad_args", f"{name} must be a nonempty string")
    if max_bytes is not None and len(value.encode("utf-8")) > max_bytes:
        raise ProtocolError("bad_args", f"{name} exceeds {max_bytes} UTF-8 bytes")
    return value


def require_int(args: dict, name: str, default: int = 0) -> int:
    value = args.get(name, default)
    if type(value) is not int or value < 0:
        raise ProtocolError("bad_args", f"{name} must be a nonnegative integer")
    return value


def require_float(args: dict, name: str, default: float, upper: float) -> float:
    value = args.get(name, default)
    if type(value) not in (int, float) or not 0 <= value <= upper:
        raise ProtocolError("bad_args", f"{name} must be between 0 and {upper}")
    return float(value)


def require_bool(args: dict, name: str, default: bool = False) -> bool:
    value = args.get(name, default)
    if type(value) is not bool:
        raise ProtocolError("bad_args", f"{name} must be a boolean")
    return value
