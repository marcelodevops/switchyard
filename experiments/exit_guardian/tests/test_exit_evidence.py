"""Crash-recovery tests: real guardian, real worker, real SIGKILL.

Each test starts a killable supervisor stand-in (``launch.py``), lets real
processes run, kills the supervisor, and then asks the resolver what happened.
No model, network, Pipebridge checkout or AI CLI is involved.
"""
from __future__ import annotations

import hashlib
import json
import os
import signal
import subprocess
import sys
import threading
import time

import pytest

from experiments.exit_guardian import evidence, guardian, identity, launch, resolve
from experiments.exit_guardian.tests.conftest import (
    ROOT, child_env, record, start_supervisor, stub_argv, wait_record,
    wait_state, wait_until, worker_pid,
)


def test_worker_and_exit_evidence_survive_supervisor_sigkill(
    state_dir, tmp_path, supervisors, stray_pids
):
    """The core claim: the supervisor dies, the worker finishes, and a
    restarted reader still gets the real exit status."""
    marker = tmp_path / "launches"
    progress = tmp_path / "progress"
    job_id = "job-sigkill"
    supervisor = start_supervisor(state_dir, job_id, stub_argv(
        "--lines", "80", "--interval", "0.05",
        "--marker", str(marker), "--progress", str(progress),
    ))
    supervisors.append(supervisor)
    exec_payload = wait_record(state_dir, job_id, evidence.KIND_EXEC)
    assert exec_payload["execve"] == evidence.EXECVE_CONFIRMED
    assert exec_payload["basis"] == evidence.BASIS_CHILD_ALIVE
    pid = exec_payload["worker"]["pid"]
    stray_pids.append(pid)
    wait_until(progress.exists)

    supervisor.kill()

    assert identity.is_running(pid), "the worker must outlive its supervisor"
    before = progress.read_text().count("\n")
    time.sleep(0.4)
    assert progress.read_text().count("\n") > before, "the worker stopped with the supervisor"

    # Output may still be growing, but the launch and exec evidence already
    # bind the live worker to the persisted expectation.
    interim = resolve.resolve(state_dir, job_id)
    assert interim.state == resolve.PENDING, interim
    assert interim.execve == evidence.EXECVE_CONFIRMED

    final = wait_state(state_dir, job_id, {resolve.SUCCEEDED}, timeout=30)
    assert final.state == resolve.SUCCEEDED
    assert final.exit_code == 0
    assert final.execve == evidence.EXECVE_CONFIRMED
    assert final.binding == {
        "job_id": job_id, "launch_tag": "a" * 32, "launch_generation": "generation-1",
    }
    assert final.evidence["exit"]["worker_log_bytes"] > 0
    assert marker.read_text().count("\n") == 1, "the job must never be replayed"


def test_nonzero_exit_is_a_failure_not_a_completion(
    state_dir, supervisors, stray_pids, tmp_path
):
    job_id = "job-nonzero"
    supervisor = start_supervisor(state_dir, job_id, stub_argv(
        "--lines", "1", "--interval", "0", "--hold", "0.8", "--exit-code", "7",
        "--marker", str(tmp_path / "marker"),
    ))
    supervisors.append(supervisor)
    stray_pids.append(worker_pid(state_dir, job_id))
    supervisor.kill()

    final = wait_state(state_dir, job_id, {resolve.FAILED}, timeout=30)
    assert final.state == resolve.FAILED
    assert final.exit_code == 7
    assert final.execve == evidence.EXECVE_CONFIRMED


def test_signal_termination_is_distinguished_from_a_normal_exit(
    state_dir, supervisors, stray_pids, tmp_path
):
    job_id = "job-signal"
    supervisor = start_supervisor(state_dir, job_id, stub_argv(
        "--lines", "1", "--interval", "0", "--hold", "0.3", "--signal", "9",
        "--marker", str(tmp_path / "marker"),
    ))
    supervisors.append(supervisor)
    stray_pids.append(worker_pid(state_dir, job_id))
    supervisor.kill()

    final = wait_state(state_dir, job_id, {resolve.SIGNALLED}, timeout=30)
    assert final.state == resolve.SIGNALLED
    assert final.signal == 9
    assert final.exit_code is None
    assert final.execve == evidence.EXECVE_CONFIRMED


def test_exec_refusal_is_durable_and_the_worker_task_never_runs(
    state_dir, supervisors
):
    job_id = "job-exec-refused"
    missing = str(state_dir.parent / "no-such-worker-command")
    supervisor = start_supervisor(
        state_dir, job_id, [missing], hold=30,
    )
    supervisors.append(supervisor)

    exec_payload = wait_record(state_dir, job_id, evidence.KIND_EXEC)
    assert exec_payload["execve"] == evidence.EXECVE_REFUSED
    assert exec_payload["basis"] == evidence.BASIS_ERRNO_REPORTED
    assert exec_payload["errno_name"] == "ENOENT"

    resolution = resolve.resolve(state_dir, job_id)
    assert resolution.state == resolve.EXEC_REFUSED, resolution
    assert record(state_dir, job_id, evidence.KIND_EXIT).state == evidence.MISSING
    assert evidence.worker_log_path(state_dir, job_id).stat().st_size == 0
    wait_until(lambda: not identity.is_running(supervisor.guardian_pid))


def _run_guardian(state_dir, job_id, worker_argv, *, tag="a" * 32,
                  generation="generation-1", extra_env=None):
    environment = child_env({
        "SWITCHYARD_EXIT_STATE_DIR": str(state_dir),
        "SWITCHYARD_EXIT_JOB_ID": job_id,
        "SWITCHYARD_LAUNCH_TAG": tag,
        "SWITCHYARD_LAUNCH_GENERATION": generation,
        "SWITCHYARD_WORKER_LOG": str(evidence.worker_log_path(state_dir, job_id)),
        **(extra_env or {}),
    })
    return subprocess.run(
        [sys.executable, "-P", str(launch.GUARDIAN), *worker_argv],
        cwd=str(ROOT), env=environment, capture_output=True, text=True, timeout=30,
    )


def test_launcher_refusal_is_recorded_and_never_starts_the_worker(state_dir, tmp_path):
    """A guardian whose worker command disagrees with the persisted expectation
    refuses, records why, and never forks the worker."""
    job_id = "job-preflight-refused"
    expected_argv = stub_argv("--lines", "1", "--marker", str(tmp_path / "marker"))
    launch.prepare(
        state_dir, job_id=job_id, launch_tag="a" * 32,
        launch_generation="generation-1", worker_argv=expected_argv,
    )
    completed = _run_guardian(
        state_dir, job_id, [*expected_argv, "--exit-code", "9"],
    )
    assert completed.returncode == 78, completed.stderr
    assert "worker command" in completed.stderr

    resolution = resolve.resolve(state_dir, job_id)
    assert resolution.state == resolve.REFUSED, resolution
    assert record(state_dir, job_id, evidence.KIND_LAUNCH).state == evidence.MISSING
    assert record(state_dir, job_id, evidence.KIND_EXEC).state == evidence.MISSING
    assert not (tmp_path / "marker").exists(), "no worker task may run"


def test_a_refusal_that_disagrees_with_the_expectation_is_not_evidence(
    state_dir, tmp_path
):
    """A refusal is bound to the authoritative launch identity like any other
    record: one that names a different launch tag stays unresolved."""
    job_id = "job-unbound-refusal"
    worker_argv = stub_argv("--lines", "1", "--marker", str(tmp_path / "marker"))
    launch.prepare(
        state_dir, job_id=job_id, launch_tag="a" * 32,
        launch_generation="generation-1", worker_argv=worker_argv,
    )
    completed = _run_guardian(state_dir, job_id, worker_argv, tag="b" * 32)
    assert completed.returncode == 78, completed.stderr

    resolution = resolve.resolve(state_dir, job_id)
    assert resolution.state == resolve.UNKNOWN, resolution
    assert "refusal record disagrees" in resolution.detail
    assert resolution.resolved is False
    assert not (tmp_path / "marker").exists(), "no worker task may run"


def test_successful_execve_and_normal_exit_are_confirmed(state_dir, supervisors):
    """The happy path is unchanged: execution is confirmed by a witness, and the
    normal exit status is recorded separately from that confirmation."""
    job_id = "job-confirmed"
    supervisor = start_supervisor(state_dir, job_id, stub_argv(
        "--lines", "1", "--interval", "0",
    ))
    supervisors.append(supervisor)

    final = wait_state(state_dir, job_id, {resolve.SUCCEEDED}, timeout=30)
    assert final.state == resolve.SUCCEEDED
    assert final.exit_code == 0
    assert final.execve == evidence.EXECVE_CONFIRMED

    exec_payload = record(state_dir, job_id, evidence.KIND_EXEC).payload
    assert exec_payload["execve"] == evidence.EXECVE_CONFIRMED
    # Whichever witness won the race, a closed pipe alone is never the reason.
    assert exec_payload["basis"] in {
        evidence.BASIS_CHILD_ALIVE, evidence.BASIS_CHILD_EXIT,
    }
    assert exec_payload["errno"] is None


def test_a_child_killed_before_execve_is_not_execution_evidence(state_dir, tmp_path):
    """A child that dies in the fork->execve window closes the close-on-exec
    pipe with no data.  That EOF must never be recorded as a successful exec."""
    job_id = "job-preexec-death"
    marker = tmp_path / "marker"
    worker = stub_argv("--lines", "1", "--marker", str(marker))
    launch.prepare(
        state_dir, job_id=job_id, launch_tag="a" * 32,
        launch_generation="generation-1", worker_argv=worker,
    )
    completed = _run_guardian(
        state_dir, job_id, worker,
        extra_env={guardian.PREEXEC_KILL_ENV: "9"},
    )
    assert completed.returncode == 0, completed.stderr

    exec_payload = wait_record(state_dir, job_id, evidence.KIND_EXEC)
    assert exec_payload["execve"] == evidence.EXECVE_AMBIGUOUS
    assert exec_payload["basis"] == evidence.BASIS_CHILD_SIGNALLED
    assert exec_payload["errno"] is None
    assert not marker.exists(), "the worker command must never have run"

    # The termination really was witnessed; it is recorded, not discarded.
    exit_payload = wait_record(state_dir, job_id, evidence.KIND_EXIT)
    termination = exit_payload["termination"]
    assert termination["outcome"] == "signalled"
    assert termination["signal"] == 9
    assert exit_payload["killed_by_guardian"] is False


def test_pre_exec_death_with_unavailable_liveness_stays_unknown(state_dir, tmp_path):
    """Regression: an unavailable process state used to answer "alive".

    ``identity.state`` returning ``None`` (``ps``/``procfs`` refused, or a
    process this user may not inspect) used to fall through the zombie check as
    ``True``.  Here the child dies before ``execve`` *and* no state is available:
    the same situation the earlier test covers, but with the liveness witness
    blind.  A blind witness must not confirm execution.
    """
    job_id = "job-preexec-blind"
    marker = tmp_path / "marker"
    worker = stub_argv("--lines", "1", "--marker", str(marker))
    launch.prepare(
        state_dir, job_id=job_id, launch_tag="a" * 32,
        launch_generation="generation-1", worker_argv=worker,
    )
    completed = _run_guardian(
        state_dir, job_id, worker,
        extra_env={
            guardian.PREEXEC_KILL_ENV: "9",
            identity.UNAVAILABLE_STATE_ENV: "1",
        },
    )
    assert completed.returncode == 0, completed.stderr
    assert not marker.exists(), "the worker command must never have run"

    exec_payload = wait_record(state_dir, job_id, evidence.KIND_EXEC)
    assert exec_payload["execve"] == evidence.EXECVE_AMBIGUOUS
    assert exec_payload["basis"] == evidence.BASIS_CHILD_SIGNALLED

    resolution = resolve.resolve(state_dir, job_id)
    assert resolution.state == resolve.UNKNOWN, resolution
    assert resolution.resolved is False
    assert resolution.execve == evidence.EXECVE_AMBIGUOUS
    assert resolution.exit_code is None
    assert resolution.signal is None


def test_unavailable_process_state_is_not_liveness(monkeypatch):
    """``state()`` answering ``None`` is "I cannot see it", never "it is alive"."""
    pid = os.getpid()
    token = identity.start_token(pid)
    assert identity.is_running(pid), "the probe must work before it is blinded"
    assert identity.same_process(pid, token)

    monkeypatch.setattr(identity, "state", lambda pid, system=None: None)
    assert identity.is_running(pid) is False
    assert identity.same_process(pid, token) is False


def test_ambiguous_execution_keeps_the_signal_but_resolves_unknown(
    state_dir, tmp_path
):
    """Independently witnessed termination is preserved, but it may not be
    attributed to a worker task whose execution was never confirmed."""
    job_id = "job-ambiguous-signal"
    marker = tmp_path / "marker"
    worker = stub_argv("--lines", "1", "--marker", str(marker))
    launch.prepare(
        state_dir, job_id=job_id, launch_tag="a" * 32,
        launch_generation="generation-1", worker_argv=worker,
    )
    completed = _run_guardian(
        state_dir, job_id, worker,
        extra_env={guardian.PREEXEC_KILL_ENV: "15"},
    )
    assert completed.returncode == 0, completed.stderr
    assert not marker.exists(), "the worker command must never have run"

    resolution = resolve.resolve(state_dir, job_id)
    assert resolution.state == resolve.UNKNOWN, resolution
    assert resolution.resolved is False
    assert resolution.execve == evidence.EXECVE_AMBIGUOUS
    assert "ambiguous" in resolution.detail
    assert "signalled 15" in resolution.detail
    # Unknown is not a hidden verdict: no exit status or signal is promoted.
    assert resolution.exit_code is None
    assert resolution.signal is None
    assert resolution.evidence["exit"]["termination"]["signal"] == 15


def _overwrite(path, payload: dict) -> None:
    """Rewrite archived evidence with a valid confirmation (test forgery)."""
    body = (json.dumps(payload, sort_keys=True) + "\n").encode("utf-8")
    path.write_bytes(body)
    evidence.commit_path(path).write_text(
        hashlib.sha256(body).hexdigest() + "\n", encoding="ascii",
    )


@pytest.mark.parametrize("execve,basis,detail", [
    ("ok", "child_alive_after_exec_close", "not a recognized value"),
    (evidence.EXECVE_CONFIRMED, evidence.BASIS_ERRNO_REPORTED, "contradictory basis"),
    (evidence.EXECVE_AMBIGUOUS, None, "contradictory basis"),
])
def test_contradictory_exec_evidence_is_rejected(
    state_dir, supervisors, execve, basis, detail
):
    """A durable exec record is not trusted just because it is durable: an
    unknown value, or a claim on the wrong kind of witness, is rejected."""
    job_id = f"job-forged-{execve}-{basis}"
    supervisor = start_supervisor(state_dir, job_id, stub_argv(
        "--lines", "1", "--interval", "0",
    ))
    supervisors.append(supervisor)
    wait_record(state_dir, job_id, evidence.KIND_EXIT)
    wait_until(lambda: not identity.is_running(supervisor.guardian_pid))

    path = evidence.exec_path(state_dir, job_id)
    payload = json.loads(path.read_text())
    payload["execve"] = execve
    payload["basis"] = basis
    _overwrite(path, payload)

    resolution = resolve.resolve(state_dir, job_id)
    assert resolution.state == resolve.UNKNOWN, resolution
    assert detail in resolution.detail
    assert resolution.resolved is False


def test_output_closure_alone_is_not_completion(state_dir, tmp_path, supervisors):
    """A worker that closes stdout/stderr early is *not* successful: only the
    durable exit record may say what happened."""
    job_id = "job-early-eof"
    ready = tmp_path / "output-closed"
    supervisor = start_supervisor(state_dir, job_id, stub_argv(
        "--lines", "1", "--interval", "0", "--close-early",
        "--hold", "1.5", "--ready", str(ready), "--exit-code", "4",
    ))
    supervisors.append(supervisor)
    wait_until(ready.exists, timeout=20)

    log = evidence.worker_log_path(state_dir, job_id)
    assert "line-0" in log.read_text(encoding="utf-8", errors="replace")
    closed_but_running = resolve.resolve(state_dir, job_id)
    assert closed_but_running.state == resolve.PENDING, closed_but_running
    assert closed_but_running.state != resolve.SUCCEEDED
    assert "exit evidence" in closed_but_running.detail

    final = wait_state(state_dir, job_id, {resolve.FAILED}, timeout=30)
    assert final.state == resolve.FAILED
    assert final.exit_code == 4


def test_missing_durability_confirmation_fails_closed(state_dir, supervisors):
    job_id = "job-unconfirmed"
    supervisor = start_supervisor(state_dir, job_id, stub_argv(
        "--lines", "1", "--interval", "0",
    ))
    supervisors.append(supervisor)
    wait_record(state_dir, job_id, evidence.KIND_EXIT)
    wait_until(lambda: not identity.is_running(supervisor.guardian_pid))

    exit_path = evidence.exit_path(state_dir, job_id)
    evidence.commit_path(exit_path).unlink()

    resolution = resolve.resolve(state_dir, job_id)
    assert resolution.state == resolve.UNKNOWN, resolution
    assert "unconfirmed" in resolution.detail
    assert resolution.resolved is False


def test_contradictory_worker_identity_fails_closed(state_dir, supervisors):
    job_id = "job-contradiction"
    supervisor = start_supervisor(state_dir, job_id, stub_argv(
        "--lines", "1", "--interval", "0",
    ))
    supervisors.append(supervisor)
    wait_record(state_dir, job_id, evidence.KIND_EXIT)
    wait_until(lambda: not identity.is_running(supervisor.guardian_pid))

    exit_path = evidence.exit_path(state_dir, job_id)
    payload = json.loads(exit_path.read_text())
    payload["worker"] = {
        **payload["worker"], "pid": payload["worker"]["pid"] + 1,
    }
    _overwrite(exit_path, payload)

    resolution = resolve.resolve(state_dir, job_id)
    assert resolution.state == resolve.UNKNOWN, resolution
    assert "different worker" in resolution.detail


def test_a_killed_guardian_leaves_the_outcome_unknown(state_dir, supervisors, stray_pids):
    """Killing the only process that could ``waitpid`` the worker must make the
    outcome unknowable - never a success inferred from the log."""
    job_id = "job-dead-guardian"
    supervisor = start_supervisor(state_dir, job_id, stub_argv(
        "--lines", "1", "--interval", "0", "--hold", "30",
    ))
    supervisors.append(supervisor)
    pid = worker_pid(state_dir, job_id)
    stray_pids.append(pid)

    os.kill(supervisor.guardian_pid, signal.SIGKILL)
    supervisor.kill()  # so the guardian is reparented and reaped, as after a crash
    wait_until(lambda: not identity.is_running(supervisor.guardian_pid))
    assert identity.is_running(pid), "the worker is still running"

    resolution = resolve.resolve(state_dir, job_id)
    assert resolution.state == resolve.UNKNOWN, resolution
    assert "guardian is gone" in resolution.detail
    assert resolution.resolved is False


def test_resolution_never_replays_and_does_not_rewrite_evidence(
    state_dir, supervisors, tmp_path
):
    job_id = "job-no-replay"
    marker = tmp_path / "marker"
    supervisor = start_supervisor(state_dir, job_id, stub_argv(
        "--lines", "1", "--interval", "0", "--marker", str(marker),
    ))
    supervisors.append(supervisor)
    final = wait_state(state_dir, job_id, {resolve.SUCCEEDED}, timeout=30)

    def snapshot() -> set[str]:
        return {
            str(path.relative_to(state_dir))
            for path in state_dir.rglob("*") if path.is_file()
        }

    before = snapshot()
    again = resolve.resolve(state_dir, job_id)
    # ``guardian_alive`` is a transient observation of the *observer*, not part
    # of the verdict: the exit record can be durable a moment before the
    # guardian process is reaped.  Everything that decides the outcome must be
    # identical on a second read.
    assert again.state == final.state == resolve.SUCCEEDED
    assert again.exit_code == final.exit_code == 0
    assert again.signal == final.signal is None
    assert again.execve == final.execve == evidence.EXECVE_CONFIRMED
    assert again.binding == final.binding
    assert again.evidence == final.evidence
    assert snapshot() == before, "resolving must not create or rewrite evidence"
    assert marker.read_text().count("\n") == 1

    # A second launch of the same job is refused before any process starts,
    # and the refusal must not damage the evidence that already exists.
    with pytest.raises(evidence.EvidenceExists):
        launch.prepare(
            state_dir, job_id=job_id, launch_tag="a" * 32,
            launch_generation="generation-1", worker_argv=stub_argv("--lines", "1"),
        )
    repeated = resolve.resolve(state_dir, job_id)
    assert (repeated.state, repeated.exit_code) == (resolve.SUCCEEDED, 0)
    assert repeated.evidence == final.evidence
    assert snapshot() == before


def test_missing_expectation_is_unknown_not_success(state_dir):
    resolution = resolve.resolve(state_dir, "never-launched")
    assert resolution.state == resolve.UNKNOWN
    assert "expectation" in resolution.detail
    assert not list(state_dir.rglob("*.json")), "resolving must not write evidence"


class _PausedPublication:
    """Run one evidence publication in a thread, stopped at a directory fsync.

    The pause is a barrier, not a sleep: the test thread learns that the writer
    reached the fsync before it reads anything, so what it observes is exactly
    the window this protocol has to close.  Stage 1 is the record's own fsync
    (name visible, no confirmation); stage 2 is the confirmation's (record and
    confirmation both visible while the writer can still revoke them).
    """

    def __init__(self, monkeypatch, path, *, stage: int = 2, fail: bool = False):
        self.path = path
        self.directory = path.parent
        self.stage = stage
        self.fail = fail
        self.calls = 0
        self.entered = threading.Event()
        self.release = threading.Event()
        self.payload = {
            "version": evidence.VERSION, "kind": evidence.KIND_EXIT,
            "note": "paused-publication",
        }
        self.outcome: dict = {}
        self._real = evidence._fsync_dir
        monkeypatch.setattr(evidence, "_fsync_dir", self._paused)

    def _paused(self, directory):
        if directory == self.directory:
            self.calls += 1
            if self.calls == self.stage and not self.entered.is_set():
                self.entered.set()
                assert self.release.wait(30), "the test never released the writer"
                if self.fail:
                    raise evidence.EvidenceError("injected directory fsync failure")
        return self._real(directory)

    def __enter__(self):
        self.thread = threading.Thread(target=self._publish, daemon=True)
        self.thread.start()
        assert self.entered.wait(30), "the writer never reached the directory fsync"
        return self

    def _publish(self):
        try:
            self.outcome["payload"] = evidence.write(self.path, self.payload)
        except BaseException as exc:  # noqa: BLE001 - reported to the test thread
            self.outcome["error"] = exc

    def __exit__(self, *exc_info):
        self.release.set()
        self.thread.join(30)
        return False


def test_a_reader_never_accepts_evidence_mid_publication(state_dir, monkeypatch):
    """Regression: the confirmation was visible before its fsync was durable.

    A writer paused in front of the confirmation's directory fsync has already
    published both the record and a matching confirmation, so validation by
    content alone says "yes" - and then the fsync fails and the writer removes
    both.  The publication lock is what keeps a reader out of that window.
    """
    job_id = "job-visible-early"
    path = evidence.exit_path(state_dir, job_id)
    publication = _PausedPublication(monkeypatch, path, stage=2)
    with publication:
        assert path.exists()
        assert evidence.commit_path(path).exists(), (
            "the pause is meant to be after the confirmation was published"
        )
        mid = evidence.read(path, kind=evidence.KIND_EXIT)
        assert mid.state == evidence.UNCONFIRMED, mid
        assert not mid.ok
        assert mid.payload is None, "unconfirmed bytes are not evidence"
        assert "publish" in mid.detail

    assert "error" not in publication.outcome, publication.outcome.get("error")
    settled = evidence.read(path, kind=evidence.KIND_EXIT)
    assert settled.state == evidence.OK, settled
    assert settled.payload == publication.payload


def test_publishing_one_record_does_not_hide_another(state_dir, monkeypatch):
    """The lock is per record, not per directory.

    A job directory holds ``launch``, ``exec`` and ``exit`` as independent
    evidence.  Coordination is only needed against a publication of *the same*
    record: a durable launch record must stay readable while the exec record is
    being published, or a live job would flap to ``unknown``.
    """
    job_id = "job-independent-records"
    launched = evidence.launch_path(state_dir, job_id)
    evidence.write(
        launched, {"version": evidence.VERSION, "kind": evidence.KIND_LAUNCH},
    )
    assert evidence.read(launched, kind=evidence.KIND_LAUNCH).state == evidence.OK

    exit_path = evidence.exit_path(state_dir, job_id)
    publication = _PausedPublication(monkeypatch, exit_path, stage=2)
    with publication:
        assert evidence.read(exit_path, kind=evidence.KIND_EXIT).state == evidence.UNCONFIRMED
        still_there = evidence.read(launched, kind=evidence.KIND_LAUNCH)
        assert still_there.state == evidence.OK, still_there
    assert "error" not in publication.outcome


def test_a_confirmation_fsync_failure_leaves_no_evidence(state_dir, monkeypatch):
    """When the confirmation's fsync fails the writer revokes both files, and no
    reader may have accepted them in the meantime."""
    job_id = "job-revoked"
    path = evidence.exit_path(state_dir, job_id)
    publication = _PausedPublication(monkeypatch, path, stage=2, fail=True)
    with publication:
        assert path.exists() and evidence.commit_path(path).exists()
        assert evidence.read(path, kind=evidence.KIND_EXIT).state == evidence.UNCONFIRMED

    assert isinstance(publication.outcome.get("error"), evidence.EvidenceError), (
        publication.outcome
    )
    assert not path.exists(), "an unconfirmable record must be removed"
    assert not evidence.commit_path(path).exists()
    assert evidence.read(path, kind=evidence.KIND_EXIT).state == evidence.MISSING
