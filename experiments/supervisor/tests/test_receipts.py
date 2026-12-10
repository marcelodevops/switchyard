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
             reason: str = "seeded launch", launch_tag: str | None = "a" * 32,
             launch_generation: str | None = "seeded-generation",
             **transition) -> None:
    """Write the journal row a supervisor would find after a crash.

    ``launch_tag``/``launch_generation`` are what the supervisor persisted before
    the spawn; passing ``None`` for both reproduces a journal written before
    those expectations existed.
    """
    logs = harness.state_dir / "logs"
    logs.mkdir(mode=0o700, exist_ok=True)
    journal = Journal(harness.state_dir)
    try:
        journal.register_generation("seeded-generation", 1, "seeded-token")
        journal.create(
            job_id=job_id, worker="stub", workspace="w1", root=root,
            prompt=job_id, argv=stub_argv(), log_path=logs / f"{job_id}.log",
            deadline_at=time.time() + 60, generation="seeded-generation",
            launch_tag=launch_tag, launch_generation=launch_generation,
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
    # The launch expectations were persisted with the queued row, and the
    # generation that ordered the launch is this one.
    assert payload["launch_generation"] == payload["current_generation"]
    assert payload["supervisor_generation"] == payload["launch_generation"]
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


def test_directory_fsync_failure_never_executes_the_worker(tmp_path):
    """A receipt whose *rename* is not durable is not a receipt.

    Regression: directory fsync failures were swallowed, so the launcher exec'd
    the worker on evidence that a crash could still take away.  The launcher runs
    in its own process: a regression must show up as a wrong exit code and a
    running worker, not as a replaced test process.
    """
    marker = tmp_path / "launches"
    state_dir = tmp_path / "state"
    state_dir.mkdir(mode=0o700)
    job_id = "unfsyncable"
    path = receipt.path_for(state_dir, job_id)
    wrapper = tmp_path / "flaky_fsync.py"
    wrapper.write_text(
        "import errno, os, stat, sys\n"
        f"sys.path.insert(0, {str(ROOT)!r})\n"
        "real = os.fsync\n"
        "def flaky(fd):\n"
        "    if stat.S_ISDIR(os.fstat(fd).st_mode):\n"
        "        raise OSError(errno.EIO, 'injected directory fsync failure')\n"
        "    return real(fd)\n"
        "os.fsync = flaky\n"
        "from experiments.supervisor import launch\n"
        "raise SystemExit(launch.main(sys.argv[1:]))\n"
    )
    env = {
        **os.environ,
        "PYTHONPATH": str(ROOT),
        identity.TAG_ENV: "0" * 32,
        "SWITCHYARD_JOB_ID": job_id,
        receipt.PATH_ENV: str(path),
        receipt.GENERATION_ENV: "gen",
    }
    completed = subprocess.run(
        [sys.executable, str(wrapper),
         *stub_argv("--lines", "1", "--marker", str(marker))],
        cwd=str(tmp_path), env=env, stdin=subprocess.DEVNULL,
        capture_output=True, text=True, timeout=30,
    )
    assert completed.returncode == 78
    assert "cannot be fsynced" in completed.stderr
    assert not marker.exists(), "the worker task ran on a non-durable receipt"
    # No half receipt is left behind for recovery to trust.
    assert receipt.validate(path).state == receipt.MISSING


def test_partial_writes_are_completed_before_a_receipt_is_accepted(
    tmp_path, monkeypatch
):
    """``os.write`` may write fewer bytes than asked; a short write is not a receipt."""
    path = tmp_path / "receipts" / "partial.json"
    real_write = os.write
    written: list[int] = []

    def short(fd, data):
        chunk = bytes(data)[:7]
        written.append(len(chunk))
        return real_write(fd, chunk)

    monkeypatch.setattr(receipt.os, "write", short)
    record = receipt.write(
        path, job_id="partial-write", pid=os.getpid(),
        start_token=identity.start_token(os.getpid()), tag="t" * 32,
        generation="gen",
    )
    verdict = receipt.validate(
        path, job_id="partial-write", tag="t" * 32, generation="gen", live=True
    )
    assert verdict.ok, verdict.detail
    assert len(written) > 1, "the injected writes were not actually short"
    assert verdict.receipt == record
    assert not list(path.parent.glob(".*tmp")), "a temporary file was left behind"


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
        seed_job(harness, job_id, root, launch_tag="t" * 32)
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
            launch_tag=tag, worker_pid=record.pid, worker_start=record.start_token,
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
            launch_tag=tag, worker_pid=record.pid, worker_start=record.start_token,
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


def test_adoption_across_generations_keeps_the_original_launch_identity(
    harness_factory, worktrees, tmp_path
):
    """Recovery across several supervisor generations must keep comparing the
    receipt to the launch generation that *ordered* it, not to the current one."""
    marker = tmp_path / "launches"
    root = worktrees("w1")
    tag = "i" * 32
    harness = harness_factory(
        {"stub": {"argv": stub_argv(
            "--lines", "1", "--hold", "30", "--marker", str(marker)), "timeout": 60}},
        {"w1": root},
    )
    job_id = "multi-generation"
    child = launch_child(
        harness.state_dir, root, job_id, tag, generation="gen-one",
        argv=stub_argv("--lines", "1", "--hold", "30", "--marker", str(marker)),
    )
    try:
        wait_until(marker.exists)
        seed_job(harness, job_id, root, launch_tag=tag, launch_generation="gen-one")
        generations = []
        for attempt in range(3):
            harness.start()
            payload = harness.client.result(job_id)
            assert payload["state"] == "running", payload["history"]
            assert payload["launch_receipt"]["state"] == "ok"
            assert payload["launch_generation"] == "gen-one"
            generations.append(payload["current_generation"])
            if attempt < 2:
                harness.kill()  # the adopted worker outlives every generation
        assert len(set(generations)) == 3, "each restart is a new generation"

        harness.stop()
        journal = Journal(harness.state_dir)
        try:
            row = journal.get(job_id)
            assert row["launch_generation"] == "gen-one", (
                "adoption must not rewrite the generation that ordered the launch"
            )
            assert row["generation"] == generations[-1]
            assert row["launch_tag"] == tag
        finally:
            journal.close()
        assert marker.read_text().count("\n") == 1, "the job must never be replayed"
    finally:
        kill_group(child.pid)


@pytest.mark.parametrize("wrong", ["tag", "generation"])
def test_receipt_disagreeing_with_the_persisted_launch_is_not_adopted(
    harness_factory, worktrees, tmp_path, wrong
):
    """The receipt is judged against the expectations, never against itself."""
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1"), "timeout": 30}},
        {"w1": root},
    )
    job_id = f"expectation-{wrong}"
    tag = "f" * 32
    child = launch_child(
        harness.state_dir, root, job_id, tag, generation="seeded-generation",
        argv=stub_argv("--lines", "1", "--hold", "30"),
    )
    try:
        wait_until(lambda: receipt.path_for(harness.state_dir, job_id).exists())
        record = receipt.validate(receipt.path_for(harness.state_dir, job_id)).receipt
        assert record is not None
        assert identity.ProcessIdentity(
            record.pid, record.start_token, tag
        ).verify(), "the recorded process is genuinely alive"
        seed_job(
            harness, job_id, root,
            launch_tag=tag if wrong == "generation" else "g" * 32,
            launch_generation=(
                "seeded-generation" if wrong == "tag" else "another-generation"
            ),
        )
        harness.start()

        payload = harness.client.result(job_id)
        assert payload["state"] == "unknown"
        assert payload["launch_receipt"]["state"] == "mismatched"
        assert payload["quarantined"] is True
        assert "launch receipt rejected (mismatched)" in payload["history"][-1]["reason"]
        assert child.poll() is None, "a mismatched launch must never be signalled"
    finally:
        kill_group(child.pid)


def test_legacy_record_without_launch_expectations_is_quarantined(
    harness_factory, worktrees
):
    """A journal written before launch expectations existed cannot prove which
    launch it ordered, even when a perfectly valid receipt is on disk."""
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1"), "timeout": 30}},
        {"w1": root},
    )
    job_id = "legacy-queued"
    tag = "h" * 32
    child = launch_child(
        harness.state_dir, root, job_id, tag,
        argv=stub_argv("--lines", "1", "--hold", "30"),
    )
    try:
        wait_until(lambda: receipt.path_for(harness.state_dir, job_id).exists())
        seed_job(harness, job_id, root, launch_tag=None, launch_generation=None)
        harness.start()

        payload = harness.client.result(job_id)
        assert payload["state"] == "unknown"
        assert payload["launch_receipt"]["state"] == "mismatched"
        assert payload["quarantined"] is True
        assert "predates" in payload["history"][-1]["reason"]
        assert payload["worker_alive"] is False
        assert child.poll() is None, "an unverifiable launch must never be signalled"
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
        seed_job(harness, job_id, root, launch_tag="e" * 32)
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
