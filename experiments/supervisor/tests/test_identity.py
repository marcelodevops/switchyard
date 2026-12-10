"""Process identity must not be reducible to a bare PID."""
from __future__ import annotations

import os
import subprocess
import sys
import time

import pytest

from experiments.supervisor import identity


def test_start_token_is_stable_for_the_same_process():
    token = identity.start_token(os.getpid())
    assert token
    assert identity.start_token(os.getpid()) == token


def test_start_token_distinguishes_different_processes():
    mine = identity.start_token(os.getpid())
    other = identity.start_token(1)
    assert other is None or other != mine


def test_capture_returns_none_for_an_exited_process():
    proc = subprocess.Popen([sys.executable, "-c", "pass"])
    proc.wait()
    assert identity.capture(proc.pid, "tag") is None


def test_liveness_is_not_identity():
    forged = identity.ProcessIdentity(os.getpid(), "a-start-time-this-process-never-had")
    assert forged.is_running() is True  # the pid is alive ...
    assert forged.verify() is False  # ... but it is not the recorded process


def test_environment_tag_binds_identity_to_the_launch():
    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        env={**os.environ, identity.TAG_ENV: "tag-one"},
    )
    try:
        recorded = None
        for _ in range(100):
            recorded = identity.capture(proc.pid, "tag-one")
            if recorded is not None:
                break
            time.sleep(0.02)
        assert recorded is not None
        assert recorded.verify() is True
        # Same pid and start token, different launch tag: a reused pid cannot pass.
        replayed = identity.ProcessIdentity(proc.pid, recorded.start_token, "tag-two")
        assert replayed.verify() is False
        assert identity.environment_tag(proc.pid) == "tag-one"
    finally:
        proc.kill()
        proc.wait()


def test_identity_from_row_rejects_incomplete_records():
    """Every fact is mandatory, including the per-launch tag: a pid plus start
    token alone can be forged by a reused pid inside the clock granularity."""
    assert identity.identity_from_row(None, None, None) is None
    assert identity.identity_from_row(0, "x", "tag") is None
    assert identity.identity_from_row(10, "", "tag") is None
    assert identity.identity_from_row(10, "x", None) is None
    assert identity.identity_from_row(10, "x", "") is None
    assert identity.identity_from_row(10, "x", "tag") == identity.ProcessIdentity(10, "x", "tag")
    assert identity.capture(os.getpid(), None) is None
    assert identity.capture(os.getpid(), "") is None
    assert identity.ProcessIdentity(os.getpid(), identity.start_token(os.getpid()))
    assert identity.ProcessIdentity(
        os.getpid(), identity.start_token(os.getpid())
    ).verify() is False


def test_environment_tag_of_missing_process_is_none():
    assert identity.environment_tag(999_999_999) is None


def test_platform_is_expected_to_support_durable_identity():
    if sys.platform not in ("darwin", "linux"):
        pytest.skip("prototype targets macOS and Linux")
    assert identity.supports_durable_identity() is True
