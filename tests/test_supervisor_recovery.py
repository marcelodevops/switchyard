"""Regression tests for P1.6c.4c: read-only guardian recovery classification.

The live-guardian and died-guardian tests spawn real guardians and real workers;
the liveness verdicts a real host will not produce on demand - a terminated
state, an unrecognized letter, a pid that changes hands between two probes, an
unreadable start token - are made deterministic instead.  Every test also proves
the classifier is read-only, or leaves that to the dedicated snapshot test.
"""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest

from switchyard.supervisor import execution_evidence as ev
from switchyard.supervisor import guardian
from switchyard.supervisor import identity
from switchyard.supervisor import recovery

JOB = "job-1"
TAG = "tag-1"
GENERATION = "gen-1"
SRC = Path(guardian.__file__).resolve().parents[2]

LAUNCHER = """\
import json
from pathlib import Path
import sys

from switchyard.supervisor import guardian

spec = json.loads(sys.argv[1])
config = guardian.Config(
    state_dir=Path(spec["state_dir"]),
    job_id=spec["job_id"],
    launch_tag=spec["launch_tag"],
    launch_generation=spec["launch_generation"],
    worker_log=Path(spec["worker_log"]),
    worker_argv=tuple(spec["worker_argv"]),
)
raise SystemExit(guardian.run(config))
"""


def _expectation(state_dir: Path, argv: list[str]) -> dict:
    return ev.write_expectation(
        state_dir, job_id=JOB, launch_tag=TAG,
        launch_generation=GENERATION, worker_argv=argv,
    )


def _config(state_dir: Path, argv: list[str]) -> guardian.Config:
    return guardian.Config(
        state_dir=state_dir,
        job_id=JOB,
        launch_tag=TAG,
        launch_generation=GENERATION,
        worker_log=state_dir / "logs" / f"{JOB}.log",
        worker_argv=tuple(argv),
    )


def _worker(source: str) -> list[str]:
    return [sys.executable, "-c", source]


def _start(tmp_path: Path, config: guardian.Config) -> subprocess.Popen:
    """Run one guardian in its own process, without waiting for it."""
    script = tmp_path / "launcher.py"
    script.write_text(LAUNCHER, encoding="utf-8")
    spec = {
        "state_dir": str(config.state_dir),
        "job_id": config.job_id,
        "launch_tag": config.launch_tag,
        "launch_generation": config.launch_generation,
        "worker_log": str(config.worker_log),
        "worker_argv": list(config.worker_argv),
    }
    return subprocess.Popen(
        [sys.executable, str(script), json.dumps(spec)],
        cwd=str(tmp_path),
        env={**os.environ, "PYTHONPATH": str(SRC)},
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )


def _wait_for(predicate, *, timeout: float = 20.0, message: str = "condition"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.01)
    raise AssertionError(f"timed out waiting for {message}")


def _wait_launch(state_dir: Path) -> ev.Record:
    return _wait_for(
        lambda: (
            record if (record := ev.inspect(state_dir, JOB).record(ev.LAUNCH)).ok
            else None
        ),
        message="a confirmed launch record",
    )


def _stop(process: subprocess.Popen) -> None:
    if process.poll() is None:  # pragma: no cover - defensive
        process.kill()
        process.wait(timeout=10)
    process.stdout.close()
    process.stderr.close()


def _snapshot(root: Path) -> dict[str, tuple]:
    """Everything a read-only classifier must not change, files included."""
    entries: dict[str, tuple] = {}
    for path in sorted(root.rglob("*")):
        info = path.stat()
        relative = str(path.relative_to(root))
        if path.is_dir():
            entries[relative] = ("dir", info.st_mode, info.st_mtime_ns)
            continue
        entries[relative] = (
            "file", info.st_mode, info.st_size, info.st_mtime_ns,
            hashlib.sha256(path.read_bytes()).hexdigest(),
        )
    return entries


def _synthetic(state_dir: Path, argv: list[str], *, guardian_identity: dict) -> None:
    """A confirmed launch with no exec record, for a chosen guardian identity."""
    _expectation(state_dir, argv)
    launch = ev.envelope(
        job_id=JOB, launch_tag=TAG, launch_generation=GENERATION, kind=ev.LAUNCH,
    )
    launch.update({
        "guardian": guardian_identity,
        "worker_argv_sha256": ev.argv_digest(argv),
        "worker_log": str(state_dir / "logs" / f"{JOB}.log"),
    })
    ev.write_record(ev.record_path(state_dir, JOB, ev.LAUNCH), launch)


def test_a_live_guardian_keeps_an_incomplete_job_pending(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    started = tmp_path / "started.marker"
    release = tmp_path / "release.marker"
    argv = _worker(
        "import os, time\n"
        f"open({str(started)!r}, 'w').close()\n"
        f"while not os.path.exists({str(release)!r}):\n"
        "    time.sleep(0.01)\n"
    )
    _expectation(state_dir, argv)
    process = _start(tmp_path, _config(state_dir, argv))
    try:
        _wait_for(started.exists, message="the worker to start")
        launch = _wait_launch(state_dir)
        live_pid = launch.payload["guardian"]["pid"]

        classified = recovery.classify(state_dir, JOB)

        assert classified.pending is True
        assert classified.verdict == recovery.PENDING
        assert classified.resolved is False
        assert classified.outcome is None
        # Pending requires all three facts, and the verdict reports them.
        assert classified.guardian == launch.payload["guardian"]
        assert classified.guardian_liveness == recovery.LIVE
        assert classified.evidence.outcome == ev.INCOMPLETE
        assert classified.evidence.record(ev.LAUNCH).ok
        assert classified.evidence.record(ev.EXIT).state == ev.MISSING
        assert str(live_pid) in classified.detail
        # Classifying did not adopt, signal or kill the guardian.
        assert identity.start_token(live_pid) == launch.payload["guardian"]["start_token"]
        assert process.poll() is None

        release.write_bytes(b"")
        assert process.wait(timeout=30) == guardian.EXIT_RECORDED
    finally:
        release.write_bytes(b"")
        _stop(process)

    settled = recovery.classify(state_dir, JOB)
    assert settled.verdict == ev.SUCCEEDED
    assert settled.resolved is True
    assert settled.guardian_liveness == recovery.DEAD


def test_a_confirmed_exit_survives_the_death_of_its_guardian(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    argv = _worker("print('done')")
    _expectation(state_dir, argv)
    process = _start(tmp_path, _config(state_dir, argv))
    try:
        assert process.wait(timeout=30) == guardian.EXIT_RECORDED
    finally:
        _stop(process)

    launch = ev.inspect(state_dir, JOB).record(ev.LAUNCH)
    recorded_pid = launch.payload["guardian"]["pid"]

    classified = recovery.classify(state_dir, JOB)

    # The witness is gone; the evidence it published is not.
    assert classified.guardian_liveness == recovery.DEAD
    assert classified.verdict == ev.SUCCEEDED
    assert classified.resolved is True
    assert classified.outcome == ev.SUCCEEDED
    assert classified.evidence.execution_confirmed is True
    assert classified.evidence.termination == {"outcome": "exited", "exit_code": 0}
    assert recorded_pid == launch.payload["guardian"]["pid"]


def test_a_dead_guardian_without_terminal_evidence_is_unknown(
    tmp_path: Path,
) -> None:
    """A job whose guardian died before publishing its exit is not pending."""
    state_dir = tmp_path / "state"
    started = tmp_path / "started.marker"
    release = tmp_path / "release.marker"
    argv = _worker(
        "import os, time\n"
        f"open({str(started)!r}, 'w').close()\n"
        f"while not os.path.exists({str(release)!r}):\n"
        "    time.sleep(0.01)\n"
    )
    _expectation(state_dir, argv)
    process = _start(tmp_path, _config(state_dir, argv))
    try:
        _wait_for(started.exists, message="the worker to start")
        launch = _wait_launch(state_dir)
        process.kill()
        assert process.wait(timeout=10) == -9
        recorded_pid = launch.payload["guardian"]["pid"]
        assert identity.start_token(recorded_pid) is None
    finally:
        release.write_bytes(b"")
        _stop(process)

    classified = recovery.classify(state_dir, JOB)

    assert classified.verdict == ev.UNKNOWN
    assert classified.pending is False
    assert classified.resolved is False
    assert classified.guardian_liveness == recovery.DEAD
    # The gap itself is preserved: the exec never got a witness.
    assert classified.evidence.outcome == ev.INCOMPLETE
    assert classified.evidence.record(ev.EXEC).state == ev.MISSING
    assert classified.evidence.record(ev.EXIT).state == ev.MISSING
    assert "no terminal outcome will be published" in classified.detail
    assert str(recorded_pid) in classified.detail


def test_pid_reuse_makes_an_incomplete_job_unknown(tmp_path: Path) -> None:
    """A live pid is not the recorded guardian: the start token decides."""
    state_dir = tmp_path / "state"
    argv = _worker("print('never runs')")
    _synthetic(
        state_dir, argv,
        guardian_identity={"pid": os.getpid(), "start_token": "forged-start-token"},
    )

    classified = recovery.classify(state_dir, JOB)

    assert classified.verdict == ev.UNKNOWN
    assert classified.pending is False
    assert classified.guardian_liveness == recovery.REUSED
    assert "pid reuse" in classified.guardian_detail
    # The launch is confirmed and matched; only liveness forbids waiting.
    assert classified.evidence.record(ev.LAUNCH).ok
    assert classified.evidence.outcome == ev.INCOMPLETE


def _two_probe_host(
    monkeypatch: pytest.MonkeyPatch, *, tokens: list[str], state: str | None,
) -> None:
    """Make the non-procfs probe path deterministic on any host.

    The classifier only takes that path where procfs is absent, so the test
    selects it explicitly.  ``tokens`` is what the start-token probe returns,
    one entry per call, so a pid that changes hands between the two probes is
    reproducible instead of a race.
    """
    monkeypatch.setattr(recovery.identity, "SYSTEM", "Darwin")
    remaining = list(tokens)

    def start_token(pid: int) -> str:
        return remaining.pop(0) if len(remaining) > 1 else remaining[0]

    monkeypatch.setattr(recovery.identity, "start_token", start_token)
    monkeypatch.setattr(recovery, "_state_letter", lambda pid: state)


def test_unverifiable_liveness_is_unknown_not_pending(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    state_dir = tmp_path / "state"
    argv = _worker("print('never runs')")
    live_pid = os.getpid()
    _synthetic(
        state_dir, argv,
        guardian_identity={
            "pid": live_pid, "start_token": identity.start_token(live_pid),
        },
    )

    # Whatever the host, the kernel facts about the guardian become unreadable.
    if identity.SYSTEM == "Linux":
        monkeypatch.setattr(recovery.identity, "proc_snapshot", lambda pid: None)
    else:
        monkeypatch.setattr(recovery.identity, "start_token", lambda pid: None)
    unreadable = recovery.classify(state_dir, JOB)
    assert unreadable.verdict == ev.UNKNOWN
    assert unreadable.pending is False
    assert unreadable.guardian_liveness == recovery.UNVERIFIABLE
    assert "cannot be read" in unreadable.guardian_detail

    monkeypatch.undo()
    _two_probe_host(
        monkeypatch, tokens=[identity.start_token(live_pid)], state=None,
    )
    undecidable = recovery.classify(state_dir, JOB)
    assert undecidable.verdict == ev.UNKNOWN
    assert undecidable.pending is False
    assert undecidable.guardian_liveness == recovery.UNVERIFIABLE
    assert "state cannot be read" in undecidable.guardian_detail


def test_a_dead_state_letter_is_unknown_not_pending(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``X`` is terminated, not alive: a dead guardian cannot make a job pending."""
    state_dir = tmp_path / "state"
    argv = _worker("print('never runs')")
    recorded = "recorded-start-token"
    _synthetic(
        state_dir, argv,
        guardian_identity={"pid": os.getpid(), "start_token": recorded},
    )
    _two_probe_host(monkeypatch, tokens=[recorded], state="X")

    classified = recovery.classify(state_dir, JOB)

    assert classified.verdict == ev.UNKNOWN
    assert classified.pending is False
    assert classified.resolved is False
    assert classified.guardian_liveness == recovery.DEAD
    assert "state 'X'" in classified.guardian_detail
    # The launch is confirmed and matched; only liveness forbids waiting.
    assert classified.evidence.record(ev.LAUNCH).ok
    assert classified.evidence.outcome == ev.INCOMPLETE


def test_an_unrecognized_state_letter_is_unknown_not_pending(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unreadable letter is not evidence of life, however alive the pid looks."""
    state_dir = tmp_path / "state"
    argv = _worker("print('never runs')")
    recorded = "recorded-start-token"
    _synthetic(
        state_dir, argv,
        guardian_identity={"pid": os.getpid(), "start_token": recorded},
    )
    _two_probe_host(monkeypatch, tokens=[recorded], state="?")

    classified = recovery.classify(state_dir, JOB)

    assert classified.verdict == ev.UNKNOWN
    assert classified.pending is False
    assert classified.guardian_liveness == recovery.UNVERIFIABLE
    assert "unrecognized state '?'" in classified.guardian_detail


def test_pid_reuse_between_the_probes_is_unknown_not_pending(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The state probe and the token probe must describe the same process."""
    state_dir = tmp_path / "state"
    argv = _worker("print('never runs')")
    recorded = "recorded-start-token"
    _synthetic(
        state_dir, argv,
        guardian_identity={"pid": os.getpid(), "start_token": recorded},
    )
    # The pid matched before the state was read and belongs to someone else after.
    _two_probe_host(
        monkeypatch, tokens=[recorded, "someone-elses-token"], state="S",
    )

    classified = recovery.classify(state_dir, JOB)

    assert classified.verdict == ev.UNKNOWN
    assert classified.pending is False
    assert classified.guardian_liveness == recovery.REUSED
    assert "pid reuse" in classified.guardian_detail
    assert "changed hands" in classified.guardian_detail


@pytest.mark.skipif(identity.SYSTEM != "Linux", reason="procfs snapshot only")
def test_linux_reads_state_and_identity_from_one_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On procfs, state and start token come from the same kernel line."""
    live_pid = os.getpid()
    recorded = identity.start_token(live_pid)
    state_dir = tmp_path / "state"
    argv = _worker("print('never runs')")
    _synthetic(
        state_dir, argv,
        guardian_identity={"pid": live_pid, "start_token": recorded},
    )

    def separate_probe(pid: int) -> str:
        raise AssertionError("Linux must not probe state and identity separately")

    monkeypatch.setattr(recovery, "_state_letter", separate_probe)

    classified = recovery.classify(state_dir, JOB)

    assert classified.pending is True
    assert classified.guardian_liveness == recovery.LIVE
    snapshot = identity.proc_snapshot(live_pid)
    assert snapshot is not None
    assert snapshot[1] == recorded
    assert snapshot[0] in recovery.LIVE_STATES


def test_an_ambiguous_exec_stays_unknown_and_keeps_the_termination(
    tmp_path: Path,
) -> None:
    """Even a live guardian does not upgrade ambiguity, and nothing is dropped."""
    state_dir = tmp_path / "state"
    argv = _worker("print('never confirmed')")
    live_pid = os.getpid()
    guardian_identity = {
        "pid": live_pid, "start_token": identity.start_token(live_pid),
    }
    worker_identity = {"pid": 400000, "start_token": "worker-start-token"}
    _synthetic(state_dir, argv, guardian_identity=guardian_identity)

    exec_record = ev.envelope(
        job_id=JOB, launch_tag=TAG, launch_generation=GENERATION, kind=ev.EXEC,
    )
    exec_record.update({
        "guardian": guardian_identity,
        "execve": ev.EXECVE_AMBIGUOUS,
        "basis": ev.BASIS_CHILD_SIGNALLED,
        "errno": None,
        "errno_name": None,
        "worker": worker_identity,
    })
    ev.write_record(ev.record_path(state_dir, JOB, ev.EXEC), exec_record)

    exit_record = ev.envelope(
        job_id=JOB, launch_tag=TAG, launch_generation=GENERATION, kind=ev.EXIT,
    )
    exit_record.update({
        "guardian": guardian_identity,
        "worker": worker_identity,
        "termination": {
            "outcome": "signalled", "signal": 9, "core_dumped": False,
        },
        "wait_status": 9,
        "worker_log_bytes": 0,
        "killed_by_guardian": False,
    })
    ev.write_record(ev.record_path(state_dir, JOB, ev.EXIT), exit_record)

    classified = recovery.classify(state_dir, JOB)

    assert classified.verdict == ev.UNKNOWN
    assert classified.pending is False
    # The guardian really is alive here; ambiguity alone decides the verdict.
    assert classified.guardian_liveness == recovery.LIVE
    assert classified.evidence.execve == ev.EXECVE_AMBIGUOUS
    # The witnessed termination is preserved even though it names no outcome.
    assert classified.evidence.termination == {
        "outcome": "signalled", "signal": 9, "core_dumped": False,
    }
    assert classified.to_dict()["termination"] == {
        "outcome": "signalled", "signal": 9, "core_dumped": False,
    }
    assert "ambiguous" in classified.detail


def test_classification_leaves_the_evidence_directory_unchanged(
    tmp_path: Path,
) -> None:
    """Recovery reads: it creates no lock, no record and no temporary file."""
    state_dir = tmp_path / "state"
    started = tmp_path / "started.marker"
    release = tmp_path / "release.marker"
    argv = _worker(
        "import os, time\n"
        f"open({str(started)!r}, 'w').close()\n"
        f"while not os.path.exists({str(release)!r}):\n"
        "    time.sleep(0.01)\n"
    )
    _expectation(state_dir, argv)
    process = _start(tmp_path, _config(state_dir, argv))
    try:
        _wait_for(started.exists, message="the worker to start")
        _wait_launch(state_dir)
        before = _snapshot(state_dir)

        first = recovery.classify(state_dir, JOB)
        second = recovery.classify(state_dir, JOB)
        assert first.to_dict() == second.to_dict()

        assert _snapshot(state_dir) == before
        # A missing record's lock is never created by a reader either.
        assert not ev.lock_path(
            ev.record_path(state_dir, JOB, ev.EXIT)
        ).exists()
    finally:
        release.write_bytes(b"")
        _stop(process)
