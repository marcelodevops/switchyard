"""Crash-window regression tests for durable launch receipts.

The window these cover: the supervisor forks the worker, then commits the
worker's identity to the journal.  A crash in between used to leave a ``queued``
row that recovery could only call ambiguous.  The receipt (written by the child,
durably, before the worker task runs) is what makes that window decidable.

Every test uses the local stub worker; nothing here calls a model or a network.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

import pytest

from conftest import ROOT, stub_argv
from experiments.supervisor import identity, receipt
from experiments.supervisor.journal import Journal
from experiments.supervisor.protocol import ProtocolError

TERMINAL = {"succeeded", "failed", "unknown", "interrupted", "orphaned"}


def wait_until(predicate, timeout: float = 15.0, interval: float = 0.02) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(interval)
    raise AssertionError("condition not met before timeout")


def seed_job(harness, job_id: str, root: Path, *, state: str | None = None,
             reason: str = "seeded launch", **transition) -> None:
    """Write the journal row a supervisor would find after a crash."""
    logs = harness.state_dir / "logs"
    logs.mkdir(mode=0o700, exist_ok=True)
    journal = Journal(harness.state_dir)
    try:
        journal.register_generation("seeded-generation", 1, "seeded-token")
        journal.create(
            job_id=job_id, worker="stub", workspace="w1", root=root,
            prompt=job_id, argv=stub_argv(), log_path=logs / f"{job_id}.log",
            deadline_at=time.time() + 60, generation="seeded-generation",
        )
        if state is not None:
            journal.transition(job_id, state, reason=reason, **transition)
    finally:
        journal.close()


def launch_child(state_dir: Path, root: Path, job_id: str, tag: str, *,
                 argv: list[str] | None = None, generation: str = "seeded-generation",
                 receipt_path: Path | None = None):
    """Run the real launcher, exactly as the supervisor would spawn it."""
    path = receipt_path or receipt.path_for(state_dir, job_id)
    logs = state_dir / "logs"
    logs.mkdir(mode=0o700, exist_ok=True)
    log = (logs / f"{job_id}.log").open("ab")
    env = {
        **os.environ,
        "PYTHONPATH": str(ROOT),
        identity.TAG_ENV: tag,
        "SWITCHYARD_JOB_ID": job_id,
        receipt.PATH_ENV: str(path),
        receipt.GENERATION_ENV: generation,
    }
    try:
        return subprocess.Popen(
            [*receipt.launcher_argv(), *(argv or stub_argv("--lines", "1"))],
            cwd=str(root), env=env, stdin=subprocess.DEVNULL,
            stdout=log, stderr=log, start_new_session=True,
        )
    finally:
        log.close()


def kill_group(pgid: int) -> None:
    try:
        os.killpg(pgid, signal.SIGKILL)
    except OSError:
        pass


# -- receipt creation is atomic, durable and *before* the worker task --------
def test_launch_receipt_describes_the_worker_before_it_produces_output(
    harness_factory, worktrees, tmp_path
):
    marker = tmp_path / "launches"
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv(
            "--lines", "1", "--hold", "2.0", "--marker", str(marker)), "timeout": 30}},
        {"w1": root},
    ).start()
    job_id = harness.client.submit("stub", "w1", "receipt before work")["job_id"]
    wait_until(marker.exists)
    worker_pid = int(marker.read_text().split()[0])

    path = receipt.path_for(harness.state_dir, job_id)
    assert path.stat().st_mode & 0o777 == 0o600
    assert path.parent.stat().st_mode & 0o777 == 0o700
    assert not list(path.parent.glob(".*tmp")), "an atomic write leaves no temporary file"

    verdict = receipt.validate(path, job_id=job_id, live=True)
    assert verdict.ok, verdict.detail
    # The receipt describes the process that is running the worker task, and it
    # was written before that task wrote anything: the marker exists already and
    # the recorded identity still matches the live process.
    assert verdict.receipt.pid == worker_pid
    assert verdict.receipt.start_token == identity.start_token(worker_pid)
    assert verdict.receipt.tag == identity.environment_tag(worker_pid)

    payload = harness.client.result(job_id)
    assert payload["launch_receipt"] == {"state": "ok", "durable": True}
    assert payload["worker_identity"]["pid"] == worker_pid
    assert harness.wait_state(job_id, TERMINAL, timeout=20)["state"] == "succeeded"


def test_receipt_write_failure_stops_the_worker_task_from_running(tmp_path):
    """The worker task must not execute when the receipt cannot be recorded."""
    marker = tmp_path / "launches"
    blocked = tmp_path / "blocked"
    blocked.write_text("not a directory")
    log = tmp_path / "launch.log"
    env = {
        **os.environ,
        "PYTHONPATH": str(ROOT),
        identity.TAG_ENV: "0" * 32,
        "SWITCHYARD_JOB_ID": "unwritable-receipt",
        receipt.PATH_ENV: str(blocked / "receipt.json"),
        receipt.GENERATION_ENV: "gen",
    }
    completed = subprocess.run(
        [*receipt.launcher_argv(), *stub_argv("--lines", "1", "--marker", str(marker))],
        cwd=str(tmp_path), env=env, stdin=subprocess.DEVNULL,
        capture_output=True, text=True, timeout=30,
    )
    assert completed.returncode == 78
    assert "launch refused" in completed.stderr
    assert not marker.exists(), "the worker task ran without a durable receipt"
    assert not blocked.exists() or blocked.read_text() == "not a directory"
    assert log.exists() is False


def test_receipt_validation_classifies_every_rejection(tmp_path):
    good = tmp_path / "good.json"
    record = receipt.write(
        good, job_id="job-1", pid=os.getpid(),
        start_token=identity.start_token(os.getpid()), tag="tag-1",
        generation="gen-1",
    )
    assert receipt.validate(good, job_id="job-1", tag="tag-1", live=True).ok
    assert receipt.matches(
        receipt.validate(good), pid=record.pid,
        start_token=record.start_token, tag=record.tag,
    )
    assert not receipt.matches(
        receipt.validate(good), pid=record.pid,
        start_token=record.start_token, tag="other",
    )

    assert receipt.validate(tmp_path / "absent.json").state == receipt.MISSING
    assert receipt.validate(good, job_id="job-2").state == receipt.MISMATCHED
    assert receipt.validate(good, tag="tag-2").state == receipt.MISMATCHED
    assert receipt.validate(good, generation="gen-2").state == receipt.MISMATCHED

    truncated = tmp_path / "truncated.json"
    truncated.write_text(good.read_text()[:20])
    assert receipt.validate(truncated).state == receipt.CORRUPT
    truncated.write_bytes(b"")
    assert receipt.validate(truncated).state == receipt.CORRUPT
    truncated.write_text(json.dumps({**record.to_dict(), "version": 99}))
    assert receipt.validate(truncated).state == receipt.CORRUPT
    truncated.write_text(json.dumps({**record.to_dict(), "pid": 0}))
    assert receipt.validate(truncated).state == receipt.CORRUPT
    truncated.write_text("x" * (receipt.MAX_BYTES + 1))
    assert receipt.validate(truncated).state == receipt.CORRUPT

    # A pid that now belongs to a different process is not this launch.
    reused = tmp_path / "reused.json"
    receipt.write(
        reused, job_id="job-1", pid=os.getpid(),
        start_token="a-start-token-this-process-never-had", tag="tag-1",
        generation="gen-1",
    )
    assert receipt.validate(reused, live=False).ok
    assert receipt.validate(reused, live=True).state == receipt.STALE


def test_receipt_paths_cannot_escape_the_receipts_directory(tmp_path):
    for bad in ("", ".", "../escape", "a/b", ".hidden"):
        with pytest.raises(ValueError):
            receipt.path_for(tmp_path, bad)


# -- recovery: the crash window between spawn and the identity commit -------
def test_crash_after_spawn_before_identity_commit_is_adopted_from_the_receipt(
    harness_factory, worktrees, tmp_path
):
    """Regression: this window left the row ``queued`` and the job unresolvable,
    even though the receipt proves which worker is running."""
    marker = tmp_path / "launches"
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv(
            "--lines", "1", "--hold", "1.5", "--marker", str(marker)), "timeout": 30}},
        {"w1": root},
    )
    job_id = "crash-window"
    tag = "a" * 32
    child = launch_child(harness.state_dir, root, job_id, tag, argv=stub_argv(
        "--lines", "1", "--hold", "1.5", "--marker", str(marker)))
    try:
        wait_until(marker.exists)
        # The supervisor died here: the receipt exists, the journal row does not
        # know the worker yet.
        seed_job(harness, job_id, root)
        harness.start()

        adopted = harness.client.result(job_id)
        assert adopted["state"] == "running"
        assert "launch receipt verified" in adopted["history"][-1]["reason"]
        assert adopted["worker_identity"]["pid"] == child.pid
        assert adopted["worker_alive"] is True
        assert adopted["launch_receipt"] == {"state": "ok", "durable": True}

        final = harness.wait_state(job_id, TERMINAL, timeout=30)
        assert final["state"] == "unknown", "an adopted worker's exit status is unknowable"
        assert final["quarantined"] is True
        assert marker.read_text().count("\n") == 1, "the job must never be replayed"
    finally:
        kill_group(child.pid)


@pytest.mark.parametrize("case", ["missing", "corrupt", "stale", "mismatched"])
def test_rejected_receipt_keeps_a_queued_launch_unresolved(
    harness_factory, worktrees, tmp_path, case
):
    """A receipt that cannot be trusted must never be turned into a launch."""
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1", "--interval", "0"), "timeout": 30}},
        {"w1": root},
    )
    job_id = f"queued-{case}"
    path = receipt.path_for(harness.state_dir, job_id)
    victim: subprocess.Popen | None = None
    try:
        if case != "missing":
            victim = subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(60)"],
                stdin=subprocess.DEVNULL, start_new_session=True,
            )
            wait_until(lambda: identity.start_token(victim.pid) is not None)
        token = identity.start_token(victim.pid) if victim else "unused"
        if case == "corrupt":
            path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
            path.write_text('{"version": 1, "job_id": "queued-corrupt", "pid"')
        elif case == "stale":
            receipt.write(
                path, job_id=job_id, pid=victim.pid,
                start_token="a-start-token-this-process-never-had",
                tag="t" * 32, generation="seeded-generation",
            )
        elif case == "mismatched":
            receipt.write(
                path, job_id="some-other-job", pid=victim.pid, start_token=token,
                tag="t" * 32, generation="seeded-generation",
            )
        seed_job(harness, job_id, root)
        harness.start()

        payload = harness.client.result(job_id)
        assert payload["state"] == "unknown"
        assert payload["launch_receipt"]["state"] == case
        # A receipt that parsed is kept in the journal as evidence for the
        # operator, even though it was refused as proof of a launch.
        assert payload["launch_receipt"]["durable"] is (case in {"stale", "mismatched"})
        assert payload["quarantined"] is True
        assert payload["worker_alive"] is False
        history = payload["history"][-1]["reason"]
        assert "not replayed" in history
        if case == "missing":
            assert "ambiguous" in history
        with pytest.raises(ProtocolError) as excinfo:
            harness.client.submit("stub", "w1", "retry over an ambiguous launch")
        assert excinfo.value.code == "workspace_busy"
        if victim is not None:
            assert victim.poll() is None, "a rejected receipt must never cause a signal"
    finally:
        if victim is not None:
            kill_group(victim.pid)


def test_verified_identity_without_a_receipt_is_not_adopted(
    harness_factory, worktrees, tmp_path
):
    """A live, verifiable worker is still not adopted when the durable record of
    its launch is missing: quarantine and wait for an operator."""
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1"), "timeout": 30}},
        {"w1": root},
    )
    job_id = "running-no-receipt"
    tag = "b" * 32
    path = receipt.path_for(harness.state_dir, job_id)
    child = launch_child(
        harness.state_dir, root, job_id, tag,
        argv=stub_argv("--lines", "1", "--hold", "30"),
    )
    try:
        wait_until(lambda: path.exists())
        record = receipt.validate(path, job_id=job_id).receipt
        assert record is not None
        path.unlink()
        seed_job(
            harness, job_id, root, state="running", reason="seeded running launch",
            worker_pid=record.pid, worker_start=record.start_token,
            worker_tag=record.tag, pgid=record.pid,
        )
        harness.start()

        payload = harness.client.result(job_id)
        assert payload["state"] == "unknown"
        assert payload["launch_receipt"]["state"] == "missing"
        assert payload["quarantined"] is True
        assert "launch receipt rejected (missing)" in payload["history"][-1]["reason"]
        assert child.poll() is None, "no signal without a corroborated identity"
    finally:
        kill_group(child.pid)


def test_mismatched_receipt_is_not_adopted_even_when_the_identity_verifies(
    harness_factory, worktrees, tmp_path
):
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1"), "timeout": 30}},
        {"w1": root},
    )
    job_id = "running-mismatched"
    tag = "c" * 32
    path = receipt.path_for(harness.state_dir, job_id)
    child = launch_child(
        harness.state_dir, root, job_id, tag,
        argv=stub_argv("--lines", "1", "--hold", "30"),
    )
    try:
        wait_until(lambda: path.exists())
        record = receipt.validate(path, job_id=job_id).receipt
        assert record is not None
        # Same pid and start token, different launch tag: a receipt from a
        # different launch must not be accepted for this row.
        receipt.write(
            path, job_id=job_id, pid=record.pid, start_token=record.start_token,
            tag="d" * 32, generation=record.generation,
        )
        assert identity.ProcessIdentity(
            record.pid, record.start_token, tag
        ).verify(), "the live identity is still verifiable"
        seed_job(
            harness, job_id, root, state="running", reason="seeded running launch",
            worker_pid=record.pid, worker_start=record.start_token,
            worker_tag=tag, pgid=record.pid,
        )
        harness.start()

        payload = harness.client.result(job_id)
        assert payload["state"] == "unknown"
        assert payload["launch_receipt"]["state"] == "mismatched"
        assert payload["quarantined"] is True
        assert "launch receipt rejected (mismatched)" in payload["history"][-1]["reason"]
        assert child.poll() is None
    finally:
        kill_group(child.pid)


def test_adopted_launch_survives_a_second_restart_without_replay(
    harness_factory, worktrees, tmp_path
):
    """The receipt-backed reservation must behave like any other quarantine."""
    marker = tmp_path / "launches"
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv(
            "--lines", "1", "--hold", "2.0", "--marker", str(marker)), "timeout": 30}},
        {"w1": root},
    )
    job_id = "adopted-twice"
    child = launch_child(harness.state_dir, root, job_id, "e" * 32, argv=stub_argv(
        "--lines", "1", "--hold", "2.0", "--marker", str(marker)))
    try:
        wait_until(marker.exists)
        seed_job(harness, job_id, root)
        harness.start()
        assert harness.client.result(job_id)["state"] == "running"

        harness.kill()  # generation 2 dies while the adopted worker is alive
        harness.start()
        after = harness.client.result(job_id)
        assert after["state"] == "running"
        assert after["quarantined"] is True
        assert after["launch_receipt"]["state"] == "ok"

        final = harness.wait_state(job_id, TERMINAL, timeout=30)
        assert final["state"] == "unknown"
        assert final["quarantined"] is True
        assert marker.read_text().count("\n") == 1, "the job must never be replayed"
    finally:
        kill_group(child.pid)
