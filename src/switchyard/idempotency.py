"""Durable request-idempotency helpers for Switchyard JobStore (P2.1a)."""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path

MAX_IDEMPOTENCY_KEY_CHARS = 256


class IdempotencyConflictError(ValueError):
    """Raised when an idempotency key is reused with a different request."""


def validate_idempotency_key(key: str) -> str:
    """Validate a caller-supplied idempotency key."""
    if not isinstance(key, str) or not key.strip():
        raise ValueError("idempotency_key must be a non-empty string")
    if len(key) > MAX_IDEMPOTENCY_KEY_CHARS:
        raise ValueError(
            f"idempotency_key exceeds {MAX_IDEMPOTENCY_KEY_CHARS} characters"
        )
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in key):
        raise ValueError("idempotency_key must not contain control characters")
    return key


def request_fingerprint(
    *,
    worker: str,
    workspace: str,
    root: Path | str,
    prompt: str,
) -> str:
    """Compute a deterministic SHA-256 fingerprint for a dispatch request."""
    canonical = json.dumps(
        {
            "worker": worker,
            "workspace": workspace,
            "root": str(root),
            "prompt": prompt,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


@dataclass(frozen=True)
class IdempotentCreateResult:
    """Result of an atomic idempotent job creation attempt."""

    job: dict
    created: bool
    replayed: bool
    idempotency_key: str
    request_fingerprint: str

    @property
    def job_id(self) -> str:
        return self.job["job_id"]
