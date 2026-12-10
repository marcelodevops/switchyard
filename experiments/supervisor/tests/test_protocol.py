"""Protocol framing and launch-argument construction."""
from __future__ import annotations

import pytest

from experiments.supervisor.protocol import (
    MAX_REQUEST_BYTES, ProtocolError, decode_request, decode_response, encode,
    encode_error, encode_ok, require_str,
)
from experiments.supervisor.runtime import PROMPT_PLACEHOLDER, WorkerSpec, build_argv


def request(**overrides):
    payload = {"v": 1, "op": "ping", "args": {}, "token": "t" * 64, **overrides}
    return encode(payload)


def test_valid_request_round_trips():
    decoded = decode_request(request())
    assert decoded == {"op": "ping", "args": {}, "token": "t" * 64}


def test_envelopes_round_trip():
    assert decode_response(encode_ok({"a": 1})) == {"a": 1}
    with pytest.raises(ProtocolError) as excinfo:
        decode_response(encode_error("unauthorized", "nope"))
    assert excinfo.value.code == "unauthorized"


@pytest.mark.parametrize(
    ("payload", "code"),
    [
        (b"not json", "bad_request"),
        (b"[1,2]", "bad_request"),
        (encode({"v": 2, "op": "ping", "args": {}, "token": "x"}), "bad_version"),
        (encode({"v": 1, "op": "drop_everything", "args": {}, "token": "x"}), "unknown_op"),
        (encode({"v": 1, "op": "ping", "args": {}, "token": 5}), "unauthorized"),
        (encode({"v": 1, "op": "ping", "args": [], "token": "x"}), "bad_request"),
    ],
)
def test_invalid_requests_are_rejected(payload, code):
    with pytest.raises(ProtocolError) as excinfo:
        decode_request(payload)
    assert excinfo.value.code == code


def test_oversized_request_is_rejected_before_parsing():
    with pytest.raises(ProtocolError) as excinfo:
        decode_request(b" " * (MAX_REQUEST_BYTES + 1))
    assert excinfo.value.code == "too_large"


def test_prompt_limits_are_byte_based():
    assert require_str({"p": "ok"}, "p", max_bytes=10) == "ok"
    with pytest.raises(ProtocolError):
        require_str({"p": "é" * 6}, "p", max_bytes=10)
    with pytest.raises(ProtocolError):
        require_str({"p": "   "}, "p")


def test_prompt_is_a_single_literal_argv_item():
    spec = WorkerSpec("stub", ("bin", "--prompt", PROMPT_PLACEHOLDER), 10)
    argv = build_argv(spec, "literal $(touch /tmp/pwned); `id`")
    assert argv == ["bin", "--prompt", "literal $(touch /tmp/pwned); `id`"]


def test_worker_argv_must_have_exactly_one_placeholder():
    with pytest.raises(ValueError):
        build_argv(WorkerSpec("stub", ("bin", "no-placeholder"), 10), "p")
    with pytest.raises(ValueError):
        build_argv(
            WorkerSpec("stub", ("bin", PROMPT_PLACEHOLDER, PROMPT_PLACEHOLDER), 10), "p"
        )
