"""Regression tests for P1.6c.4a production execution evidence."""
import fcntl
import hashlib
import json
import os
from pathlib import Path
import threading
import time
from unittest.mock import patch

import pytest

from switchyard.supervisor import execution_evidence as ev

JOB = "job-1"
TAG = "tag-1"
GENERATION = "gen-1"
ARGV = ["worker", "--flag"]
GUARDIAN = {"pid": 4242, "start_token": "guardian-start"}
WORKER = {"pid": 4243, "start_token": "worker-start"}


def _expectation(state_dir: Path, **overrides) -> dict:
    values = {
        "job_id": JOB,
        "launch_tag": TAG,
        "launch_generation": GENERATION,
        "worker_argv": ARGV,
    }
    values.update(overrides)
    return ev.write_expectation(state_dir, **values)


def _envelope(job_id: str = JOB, *, tag: str = TAG, generation: str = GENERATION):
    return lambda kind: ev.envelope(
        job_id=job_id, launch_tag=tag, launch_generation=generation, kind=kind
    )


def _publish(state_dir: Path, kind: str, payload: dict, *, job_id: str = JOB) -> dict:
    return ev.write_record(ev.record_path(state_dir, job_id, kind), payload)


def _launch(
    state_dir: Path,
    *,
    guardian=GUARDIAN,
    digest: str | None = None,
    tag: str = TAG,
    job_id: str = JOB,
) -> dict:
    payload = _envelope(job_id, tag=tag)(ev.LAUNCH)
    payload["guardian"] = guardian
    payload["worker_argv_sha256"] = digest or ev.argv_digest(ARGV)
    payload["worker_log"] = "/tmp/worker.log"
    return _publish(state_dir, ev.LAUNCH, payload, job_id=job_id)


def _exec(
    state_dir: Path,
    *,
    execve: str = ev.EXECVE_CONFIRMED,
    basis: str = ev.BASIS_CHILD_ALIVE,
    guardian=GUARDIAN,
    worker=WORKER,
    job_id: str = JOB,
) -> dict:
    payload = _envelope(job_id)(ev.EXEC)
    payload.update({
        "guardian": guardian, "worker": worker, "execve": execve,
        "basis": basis, "errno": None, "errno_name": None,
    })
    return _publish(state_dir, ev.EXEC, payload, job_id=job_id)


def _exit(
    state_dir: Path,
    *,
    termination=None,
    guardian=GUARDIAN,
    worker=WORKER,
    tag: str = TAG,
    job_id: str = JOB,
) -> dict:
    payload = _envelope(job_id, tag=tag)(ev.EXIT)
    payload.update({
        "guardian": guardian,
        "worker": worker,
        "termination": termination if termination is not None
        else {"outcome": "exited", "exit_code": 0},
        "worker_log_bytes": 0,
        "killed_by_guardian": False,
    })
    return _publish(state_dir, ev.EXIT, payload, job_id=job_id)


def _put_raw(path: Path, raw: bytes, *, confirm: bool = True) -> None:
    """Publish bytes straight to disk so a malformed record can be tested."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)
    if confirm:
        ev.commit_path(path).write_text(
            hashlib.sha256(raw).hexdigest() + "\n", encoding="ascii"
        )


def _path(state_dir: Path, kind: str, *, job_id: str = JOB) -> Path:
    if kind == ev.EXPECTATION:
        return ev.expectation_path(state_dir, job_id)
    return ev.record_path(state_dir, job_id, kind)


def _read(state_dir: Path, kind: str, *, job_id: str = JOB):
    return ev.read_record(_path(state_dir, kind, job_id=job_id), kind=kind)


def test_expectation_is_published_durably_and_cannot_be_replayed(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    path = ev.expectation_path(state_dir, JOB)

    payload = _expectation(state_dir)

    assert payload["kind"] == ev.EXPECTATION
    assert payload["worker_argv_sha256"] == ev.argv_digest(ARGV)
    assert (path.stat().st_mode & 0o077) == 0
    assert (path.parent.stat().st_mode & 0o077) == 0
    assert (ev.commit_path(path).stat().st_mode & 0o077) == 0
    assert ev.commit_path(path).read_text(encoding="ascii").strip() == (
        hashlib.sha256(path.read_bytes()).hexdigest()
    )
    assert _read(state_dir, ev.EXPECTATION).ok

    # A job is never replayed under a new expectation.
    with pytest.raises(ev.EvidenceExists):
        _expectation(state_dir, worker_argv=["other"])
    assert ev.read_record(path, kind=ev.EXPECTATION).payload["worker_argv_sha256"] == (
        ev.argv_digest(ARGV)
    )


def test_duplicate_writes_are_refused_and_never_touch_published_evidence(
    tmp_path: Path,
) -> None:
    _expectation(tmp_path)
    _launch(tmp_path)
    _exec(tmp_path, execve=ev.EXECVE_CONFIRMED, basis=ev.BASIS_CHILD_ALIVE)

    path = ev.record_path(tmp_path, JOB, ev.EXEC)
    body = path.read_bytes()
    confirmation = ev.commit_path(path).read_bytes()

    with pytest.raises(ev.EvidenceExists):
        _exec(
            tmp_path, execve=ev.EXECVE_AMBIGUOUS, basis=ev.BASIS_TIMEOUT,
        )

    assert path.read_bytes() == body
    assert ev.commit_path(path).read_bytes() == confirmation
    verdict = _read(tmp_path, ev.EXEC)
    assert verdict.ok
    assert verdict.payload["execve"] == ev.EXECVE_CONFIRMED


def test_publication_failure_leaves_no_unconfirmed_evidence(tmp_path: Path) -> None:
    _expectation(tmp_path)

    with patch(
        "switchyard.supervisor.execution_evidence._fsync_dir",
        side_effect=OSError("fsync fault"),
    ):
        with pytest.raises(OSError, match="fsync fault"):
            _exec(tmp_path)
    path = ev.record_path(tmp_path, JOB, ev.EXEC)
    assert not path.exists()
    assert not ev.commit_path(path).exists()
    assert _read(tmp_path, ev.EXEC).state == ev.MISSING

    with patch(
        "switchyard.supervisor.execution_evidence._confirm",
        side_effect=OSError("confirm fault"),
    ):
        with pytest.raises(OSError, match="confirm fault"):
            _exec(tmp_path)
    assert not path.exists()
    assert not ev.commit_path(path).exists()

    # A failed duplicate publication must not delete the evidence that owns the
    # name: the writer only removes what it managed to create.
    _exec(tmp_path)
    body = path.read_bytes()
    with patch(
        "switchyard.supervisor.execution_evidence._fsync_dir",
        side_effect=OSError("fsync fault"),
    ):
        with pytest.raises(OSError, match="fsync fault"):
            _launch(tmp_path, digest="0" * 64)
    with pytest.raises(ev.EvidenceExists):
        _exec(tmp_path, execve=ev.EXECVE_AMBIGUOUS, basis=ev.BASIS_TIMEOUT)
    assert path.read_bytes() == body
    assert _read(tmp_path, ev.EXEC).ok


def test_reader_rejects_publication_that_is_still_in_flight(tmp_path: Path) -> None:
    _expectation(tmp_path)
    _launch(tmp_path)
    _exec(tmp_path)
    path = ev.record_path(tmp_path, JOB, ev.EXEC)

    lock_fd = os.open(ev.lock_path(path), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        started = time.monotonic()
        verdict = _read(tmp_path, ev.EXEC)
        elapsed = time.monotonic() - started
    finally:
        os.close(lock_fd)

    assert verdict.state == ev.UNCONFIRMED
    assert "being published" in verdict.detail
    assert elapsed < 1.0
    # The lock is released by the kernel, so the same record reads clean after.
    assert _read(tmp_path, ev.EXEC).ok


def test_reader_rejects_records_their_writer_never_confirmed(tmp_path: Path) -> None:
    _expectation(tmp_path)
    _launch(tmp_path)
    _exec(tmp_path)
    path = ev.record_path(tmp_path, JOB, ev.EXEC)
    saved = ev.commit_path(path).read_bytes()

    ev.commit_path(path).unlink()
    assert _read(tmp_path, ev.EXEC).state == ev.UNCONFIRMED

    ev.commit_path(path).write_bytes(b"0" * 64 + b"\n")
    assert _read(tmp_path, ev.EXEC).state == ev.UNCONFIRMED

    ev.commit_path(path).write_bytes(saved)
    assert _read(tmp_path, ev.EXEC).state == ev.OK


def test_reading_evidence_never_creates_lock_files(tmp_path: Path) -> None:
    _expectation(tmp_path)
    _launch(tmp_path)
    evidence_dir = ev.record_path(tmp_path, JOB, ev.EXEC).parent
    for lock in list(evidence_dir.glob(".*.lock")) + list(
        (tmp_path / ev.EXPECTATIONS_DIRNAME).glob(".*.lock")
    ):
        lock.unlink()
    before = sorted(path.name for path in evidence_dir.iterdir())

    # Present, absent and unconfirmed records must all be classified without
    # adding a lock - a read may not mutate the evidence tree it inspects.
    assert _read(tmp_path, ev.EXPECTATION).ok
    assert _read(tmp_path, ev.LAUNCH).ok
    assert _read(tmp_path, ev.EXEC).state == ev.MISSING
    assert _read(tmp_path, ev.REFUSAL).state == ev.MISSING

    assert sorted(path.name for path in evidence_dir.iterdir()) == before
    assert not list((tmp_path / ev.EXPECTATIONS_DIRNAME).glob(".*.lock"))


def test_sealed_read_only_evidence_stays_readable(tmp_path: Path) -> None:
    _expectation(tmp_path)
    _launch(tmp_path)
    _exec(tmp_path)
    _exit(tmp_path)
    evidence_dir = ev.record_path(tmp_path, JOB, ev.EXEC).parent
    expectations_dir = tmp_path / ev.EXPECTATIONS_DIRNAME
    for lock in list(evidence_dir.glob(".*.lock")) + list(
        expectations_dir.glob(".*.lock")
    ):
        lock.unlink()
    sealed = [evidence_dir, expectations_dir, tmp_path]
    for path in sealed:
        os.chmod(path, 0o500)
    try:
        assert _read(tmp_path, ev.EXEC).ok
        evidence = ev.inspect(tmp_path, JOB)
        assert evidence.outcome == ev.SUCCEEDED
        assert evidence.execution_confirmed
    finally:
        for path in sealed:
            os.chmod(path, 0o700)

    # The sealed inspection added nothing: no lock file appeared beside records
    # that never had one.
    assert not list(evidence_dir.glob(".*.lock"))
    assert not list(expectations_dir.glob(".*.lock"))


def _read_within(seconds: float, read):
    """Run ``read`` and fail, rather than hang, if it takes too long.

    Reading evidence is bounded by construction, but a regression in that bound
    would block the whole suite.  The reader runs on a daemon thread so an
    assertion failure still lets the test process exit.
    """
    verdicts: list = []
    reader = threading.Thread(target=lambda: verdicts.append(read()))
    reader.daemon = True
    reader.start()
    reader.join(timeout=seconds)
    assert not reader.is_alive(), f"the read did not finish within {seconds}s"
    return verdicts[0]


def test_reader_refuses_writer_less_fifos_without_blocking(tmp_path: Path) -> None:
    _expectation(tmp_path)
    path = ev.record_path(tmp_path, JOB, ev.EXEC)
    path.parent.mkdir(parents=True, exist_ok=True)
    os.mkfifo(path)

    verdict = _read_within(5, lambda: _read(tmp_path, ev.EXEC))
    assert verdict.state == ev.CORRUPT
    assert "not a regular file" in verdict.detail

    # Confirmations go through the same reader: a FIFO where the writer's
    # digest belongs cannot be drained either, and makes the record unconfirmed.
    path.unlink()
    payload = _envelope(JOB)(ev.EXEC)
    _put_raw(
        path, json.dumps(payload, sort_keys=True).encode("utf-8") + b"\n",
        confirm=False,
    )
    os.mkfifo(ev.commit_path(path))

    verdict = _read_within(5, lambda: _read(tmp_path, ev.EXEC))
    assert verdict.state == ev.UNCONFIRMED


def test_reader_rejects_malformed_oversized_and_symlinked_records(
    tmp_path: Path,
) -> None:
    _expectation(tmp_path)
    path = ev.record_path(tmp_path, JOB, ev.EXEC)
    assert _read(tmp_path, ev.EXEC).state == ev.MISSING

    _put_raw(path, b"{not json")
    verdict = _read(tmp_path, ev.EXEC)
    assert verdict.state == ev.CORRUPT
    assert "not valid JSON" in verdict.detail

    wrong_version = ev.envelope(
        job_id=JOB, launch_tag=TAG, launch_generation=GENERATION, kind=ev.EXEC,
    )
    wrong_version["version"] = 2
    _put_raw(path, json.dumps(wrong_version).encode("utf-8") + b"\n")
    assert _read(tmp_path, ev.EXEC).state == ev.CORRUPT

    wrong_kind = dict(wrong_version, version=ev.VERSION, kind=ev.EXIT)
    _put_raw(path, json.dumps(wrong_kind).encode("utf-8") + b"\n")
    assert _read(tmp_path, ev.EXEC).state == ev.CORRUPT

    _put_raw(path, json.dumps(["not", "an", "object"]).encode("utf-8") + b"\n")
    assert _read(tmp_path, ev.EXEC).state == ev.CORRUPT

    _put_raw(path, b"")
    assert _read(tmp_path, ev.EXEC).state == ev.CORRUPT

    _put_raw(path, b'{"padding":"' + b"a" * ev.MAX_BYTES + b'"}')
    assert _read(tmp_path, ev.EXEC).state == ev.CORRUPT

    # A record that is a symlink to a real one is corrupt, never evidence.
    path.unlink()
    target = tmp_path / "outside.json"
    _put_raw(target, json.dumps(wrong_kind).encode("utf-8") + b"\n")
    path.symlink_to(target)
    assert _read(tmp_path, ev.EXEC).state == ev.CORRUPT


def test_publisher_refuses_payloads_it_could_not_read_back(tmp_path: Path) -> None:
    _expectation(tmp_path)
    path = ev.record_path(tmp_path, JOB, ev.EXEC)
    good = _envelope()(ev.EXEC)

    with pytest.raises(ev.EvidenceError):
        ev.write_record(path, dict(good, version=2))
    with pytest.raises(ev.EvidenceError):
        ev.write_record(path, dict(good, kind="suspicion"))
    with pytest.raises(ev.EvidenceError):
        ev.write_record(path, dict(good, job_id="../escape"))
    with pytest.raises(ev.EvidenceError):
        ev.write_record(path, dict(good, launch_tag=""))
    with pytest.raises(ev.EvidenceError):
        ev.write_record(path, dict(good, launch_generation=None))
    with pytest.raises(ev.EvidenceError):
        ev.write_record(path, {"kind": ev.EXEC})
    with pytest.raises(ValueError):
        ev.write_expectation(
            tmp_path, job_id=JOB, launch_tag=TAG,
            launch_generation=GENERATION, worker_argv=[],
        )

    assert not path.exists()
    assert not ev.commit_path(path).exists()


def test_inspect_accepts_matching_evidence_and_reports_outcome(tmp_path: Path) -> None:
    _expectation(tmp_path)
    _launch(tmp_path)
    _exec(tmp_path)
    _exit(tmp_path, termination={"outcome": "exited", "exit_code": 0})

    evidence = ev.inspect(tmp_path, JOB)

    assert evidence.outcome == ev.SUCCEEDED
    assert evidence.resolved is True
    assert evidence.execution_confirmed is True
    assert evidence.execve == ev.EXECVE_CONFIRMED
    assert evidence.basis == ev.BASIS_CHILD_ALIVE
    assert evidence.termination == {"outcome": "exited", "exit_code": 0}
    assert evidence.binding == {
        "job_id": JOB, "launch_tag": TAG, "launch_generation": GENERATION,
    }
    assert evidence.records[ev.LAUNCH].ok
    assert evidence.records[ev.EXEC].ok
    assert evidence.records[ev.EXIT].ok
    assert evidence.records[ev.REFUSAL].state == ev.MISSING

    payload = evidence.to_dict()
    assert payload["outcome"] == ev.SUCCEEDED
    assert payload["records"][ev.EXEC]["state"] == ev.OK


def test_confirmed_execution_maps_the_witnessed_termination(tmp_path: Path) -> None:
    scenarios = [
        ({"outcome": "exited", "exit_code": 3}, ev.FAILED, "exited 3"),
        ({"outcome": "signalled", "signal": 15, "core_dumped": False},
         ev.SIGNALLED, "signal 15"),
        ({"outcome": "signalled", "signal": 11, "core_dumped": True},
         ev.SIGNALLED, "core dumped"),
    ]
    for index, (termination, expected, detail) in enumerate(scenarios):
        state_dir = tmp_path / f"case-{index}"
        _expectation(state_dir)
        _launch(state_dir)
        _exec(state_dir, execve=ev.EXECVE_CONFIRMED, basis=ev.BASIS_CHILD_EXIT)
        _exit(state_dir, termination=termination)
        evidence = ev.inspect(state_dir, JOB)
        assert evidence.outcome == expected, termination
        assert detail in evidence.detail
        assert evidence.termination == (
            termination if termination["outcome"] == "exited"
            else {
                "outcome": "signalled",
                "signal": termination["signal"],
                "core_dumped": termination["core_dumped"],
            }
        )


def test_exec_confirmation_and_observed_termination_stay_separate(
    tmp_path: Path,
) -> None:
    """A witnessed termination never becomes an outcome without a confirmed exec."""
    _expectation(tmp_path)
    _launch(tmp_path)
    _exec(tmp_path, execve=ev.EXECVE_AMBIGUOUS, basis=ev.BASIS_CHILD_SIGNALLED)
    _exit(
        tmp_path,
        termination={"outcome": "signalled", "signal": 9, "core_dumped": False},
    )

    evidence = ev.inspect(tmp_path, JOB)

    assert evidence.outcome == ev.UNKNOWN
    assert evidence.resolved is False
    assert evidence.execution_confirmed is False
    assert evidence.execve == ev.EXECVE_AMBIGUOUS
    assert evidence.termination == {
        "outcome": "signalled", "signal": 9, "core_dumped": False,
    }
    assert "cannot be attributed" in evidence.detail

    # A pre-exec death that happens to produce exit status 0 is still ambiguous,
    # and must never be read as success.
    state_dir = tmp_path / "silent-exit-zero"
    _expectation(state_dir)
    _launch(state_dir)
    _exec(state_dir, execve=ev.EXECVE_AMBIGUOUS, basis=ev.BASIS_CHILD_SIGNALLED)
    _exit(state_dir, termination={"outcome": "exited", "exit_code": 0})
    ambiguous = ev.inspect(state_dir, JOB)
    assert ambiguous.outcome == ev.UNKNOWN
    assert ambiguous.termination == {"outcome": "exited", "exit_code": 0}


def test_ambiguous_termination_from_a_foreign_exit_record_is_not_preserved(
    tmp_path: Path,
) -> None:
    _expectation(tmp_path)
    _launch(tmp_path)
    _exec(tmp_path, execve=ev.EXECVE_AMBIGUOUS, basis=ev.BASIS_TIMEOUT)
    _exit(
        tmp_path, worker={"pid": 9999, "start_token": "other-worker"},
        termination={"outcome": "exited", "exit_code": 0},
    )

    evidence = ev.inspect(tmp_path, JOB)

    assert evidence.outcome == ev.UNKNOWN
    assert evidence.termination is None
    assert "cannot be attributed" not in evidence.detail


def test_refused_exec_is_terminal_and_contradictions_stay_unknown(
    tmp_path: Path,
) -> None:
    refused_dir = tmp_path / "refused"
    _expectation(refused_dir)
    _launch(refused_dir)
    _exec(
        refused_dir, execve=ev.EXECVE_REFUSED, basis=ev.BASIS_ERRNO_REPORTED,
        worker=None,
    )
    refused = ev.inspect(refused_dir, JOB)
    assert refused.outcome == ev.EXEC_REFUSED
    assert refused.execution_confirmed is False
    assert refused.termination is None

    # An exit record for a refused execve contradicts the evidence.
    contradiction = tmp_path / "refused-with-exit"
    _expectation(contradiction)
    _launch(contradiction)
    _exec(
        contradiction, execve=ev.EXECVE_REFUSED,
        basis=ev.BASIS_ERRNO_REPORTED, worker=None,
    )
    _exit(contradiction, worker=None)
    evidence = ev.inspect(contradiction, JOB)
    assert evidence.outcome == ev.UNKNOWN
    assert "contradicts itself" in evidence.detail

    # A refusal and a launch record cannot both describe one launch.
    both = tmp_path / "refusal-and-launch"
    _expectation(both)
    _launch(both)
    refusal = _envelope()(ev.REFUSAL)
    refusal.update({"guardian": GUARDIAN, "stage": "preflight", "reason": "no"})
    _publish(both, ev.REFUSAL, refusal)
    evidence = ev.inspect(both, JOB)
    assert evidence.outcome == ev.UNKNOWN
    assert "contradicts itself" in evidence.detail


def test_refusal_alone_is_a_terminal_refusal(tmp_path: Path) -> None:
    _expectation(tmp_path)
    refusal = _envelope()(ev.REFUSAL)
    refusal.update({
        "guardian": GUARDIAN, "stage": "preflight",
        "reason": "the launch tag does not match",
    })
    _publish(tmp_path, ev.REFUSAL, refusal)

    evidence = ev.inspect(tmp_path, JOB)

    assert evidence.outcome == ev.REFUSED
    assert evidence.resolved is True
    assert evidence.execution_confirmed is False


def test_evidence_bound_to_another_expectation_is_rejected(tmp_path: Path) -> None:
    cases = {
        "launch-tag": lambda state_dir: (
            _expectation(state_dir),
            _launch(state_dir, tag="tag-2"),
            _exec(state_dir),
            _exit(state_dir),
        ),
        "argv-digest": lambda state_dir: (
            _expectation(state_dir),
            _launch(state_dir, digest="1" * 64),
            _exec(state_dir),
            _exit(state_dir),
        ),
        "exit-tag": lambda state_dir: (
            _expectation(state_dir),
            _launch(state_dir),
            _exec(state_dir),
            _exit(state_dir, tag="tag-2"),
        ),
        "foreign-worker": lambda state_dir: (
            _expectation(state_dir),
            _launch(state_dir),
            _exec(state_dir),
            _exit(state_dir, worker={"pid": 9999, "start_token": "other"}),
        ),
        "foreign-guardian": lambda state_dir: (
            _expectation(state_dir),
            _launch(state_dir),
            _exec(state_dir, guardian={"pid": 1, "start_token": "other"}),
            _exit(state_dir),
        ),
        "contradictory-basis": lambda state_dir: (
            _expectation(state_dir),
            _launch(state_dir),
            _exec(
                state_dir, execve=ev.EXECVE_CONFIRMED,
                basis=ev.BASIS_ERRNO_REPORTED,
            ),
            _exit(state_dir),
        ),
        "unknown-exec-value": lambda state_dir: (
            _expectation(state_dir),
            _launch(state_dir),
            _exec(state_dir, execve="maybe", basis=ev.BASIS_CHILD_ALIVE),
            _exit(state_dir),
        ),
        "incomplete-identity": lambda state_dir: (
            _expectation(state_dir),
            _launch(state_dir, guardian={"pid": 4242}),
            _exec(state_dir),
            _exit(state_dir),
        ),
    }
    for name, build in cases.items():
        state_dir = tmp_path / name
        build(state_dir)
        evidence = ev.inspect(state_dir, JOB)
        assert evidence.outcome == ev.UNKNOWN, name
        assert evidence.resolved is False, name
        assert evidence.detail, name

    binding = ev.inspect(tmp_path / "launch-tag", JOB)
    assert "launch_tag" in binding.detail
    assert binding.records[ev.LAUNCH].state == ev.MISMATCHED
    assert binding.records[ev.LAUNCH].confirmed is True
    assert binding.to_dict()["records"][ev.LAUNCH]["state"] == ev.MISMATCHED
    digest = ev.inspect(tmp_path / "argv-digest", JOB)
    assert "worker command digest" in digest.detail
    basis = ev.inspect(tmp_path / "contradictory-basis", JOB)
    assert "contradictory basis" in basis.detail


def test_missing_or_unconfirmed_terminal_evidence_is_incomplete(
    tmp_path: Path,
) -> None:
    no_exit = tmp_path / "no-exit"
    _expectation(no_exit)
    _launch(no_exit)
    _exec(no_exit)
    evidence = ev.inspect(no_exit, JOB)
    assert evidence.outcome == ev.INCOMPLETE
    assert evidence.resolved is False
    assert evidence.execution_confirmed is True
    assert evidence.termination is None

    unconfirmed = tmp_path / "unconfirmed-exit"
    _expectation(unconfirmed)
    _launch(unconfirmed)
    _exec(unconfirmed)
    _exit(unconfirmed)
    ev.commit_path(ev.record_path(unconfirmed, JOB, ev.EXIT)).unlink()
    evidence = ev.inspect(unconfirmed, JOB)
    assert evidence.outcome == ev.INCOMPLETE
    assert evidence.records[ev.EXIT].state == ev.UNCONFIRMED

    no_exec = tmp_path / "no-exec"
    _expectation(no_exec)
    _launch(no_exec)
    evidence = ev.inspect(no_exec, JOB)
    assert evidence.outcome == ev.INCOMPLETE
    assert evidence.records[ev.EXEC].state == ev.MISSING

    # A persisted expectation with no launch record yet is a gap, not a verdict.
    unprepared = tmp_path / "expectation-only"
    _expectation(unprepared)
    evidence = ev.inspect(unprepared, JOB)
    assert evidence.outcome == ev.INCOMPLETE
    assert evidence.records[ev.LAUNCH].state == ev.MISSING

    no_expectation = ev.inspect(tmp_path / "nothing", JOB)
    assert no_expectation.outcome == ev.UNKNOWN
    assert no_expectation.expectation.state == ev.MISSING

    corrupt_exit = tmp_path / "corrupt-exit"
    _expectation(corrupt_exit)
    _launch(corrupt_exit)
    _exec(corrupt_exit)
    _put_raw(ev.record_path(corrupt_exit, JOB, ev.EXIT), b"{not json", confirm=False)
    evidence = ev.inspect(corrupt_exit, JOB)
    assert evidence.outcome == ev.UNKNOWN
    assert evidence.records[ev.EXIT].state == ev.CORRUPT


def test_invalid_job_ids_and_record_kinds_cannot_name_evidence(
    tmp_path: Path,
) -> None:
    evidence = ev.inspect(tmp_path, "../escape")
    assert evidence.outcome == ev.UNKNOWN
    assert "cannot name execution evidence" in evidence.detail

    with pytest.raises(ValueError):
        ev.expectation_path(tmp_path, "bad/id")
    with pytest.raises(ValueError):
        ev.record_path(tmp_path, JOB, ev.EXPECTATION)
    with pytest.raises(ValueError):
        ev.record_path(tmp_path, JOB, "suspicion")
    with pytest.raises(ValueError):
        ev.read_record(tmp_path / "x.json", kind="suspicion")
    with pytest.raises(ValueError):
        ev.argv_digest([])
