"""End-to-end acceptance tests against a real supervisor and real stub workers.

Every test uses the harmless local stub (``experiments/supervisor/stub_worker.py``);
no AI CLI, account, network, Pipebridge checkout or production dispatch code is
involved.
"""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import signal
import socket
import sqlite3
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from experiments.supervisor.tests.conftest import ROOT, stub_argv
from experiments.supervisor import identity
from experiments.supervisor.client import SupervisorClient, SupervisorUnavailable
from experiments.supervisor.journal import Heartbeat, Journal
from experiments.supervisor.protocol import (
    OPS, ProtocolError, decode_response, encode,
)
from experiments.supervisor.runtime import group_exists
from experiments.supervisor.supervisor import Supervisor, load_config

TERMINAL = {"succeeded", "failed", "unknown", "interrupted", "orphaned"}


def child_env() -> dict:
    return {**os.environ, "PYTHONPATH": str(ROOT)}


def wait_until(predicate, timeout: float = 15.0, interval: float = 0.02) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(interval)
    raise AssertionError("condition not met before timeout")


def client_cli(harness, *args: str, timeout: float = 60) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "experiments.supervisor.client",
         "--config", str(harness.config_path), *args],
        cwd=str(ROOT), env=child_env(), capture_output=True, text=True, timeout=timeout,
    )


def operator_cli(harness, *args: str, timeout: float = 60) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "experiments.supervisor.operator",
         "--state-dir", str(harness.state_dir), *args],
        cwd=str(ROOT), env=child_env(), capture_output=True, text=True, timeout=timeout,
    )


def reconcile(harness, job_id: str, *, decision: str = "confirmed_stopped",
              evidence: str = "ps shows the worker and its group gone; git status clean",
              reason: str = "operator inspected the process tree",
              attest: bool = True) -> dict:
    args = [
        "reconcile", "--job-id", job_id, "--decision", decision,
        "--evidence", evidence, "--reason", reason,
    ]
    if attest:
        args.append("--confirm-worker-stopped")
    completed = operator_cli(harness, *args)
    assert completed.returncode == 0, completed.stderr
    return json.loads(completed.stdout)


def seed_jobs(harness, job_ids, *, root: Path, state: str | None = None,
              reason: str = "seeded unresolved outcome",
              launch_tag: str | None = "a" * 32,
              launch_generation: str | None = "seeded-generation") -> None:
    """Write journal rows a real supervisor will find at startup."""
    logs = harness.state_dir / "logs"
    logs.mkdir(mode=0o700, exist_ok=True)
    journal = Journal(harness.state_dir)
    journal.register_generation("seeded-generation", 1, "seeded-token")
    for job_id in job_ids:
        journal.create(
            job_id=job_id, worker="stub", workspace="w1", root=root,
            prompt=job_id, argv=stub_argv(), log_path=logs / f"{job_id}.log",
            deadline_at=time.time() + 60, generation="seeded-generation",
            launch_tag=launch_tag, launch_generation=launch_generation,
        )
        if state is not None:
            journal.transition(job_id, state, reason=reason)
    journal.close()


def raw_response(harness, op: str, **args) -> dict:
    """Send an arbitrary op, bypassing the client's supported API."""
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(5)
    try:
        sock.connect(str(harness.state_dir / "supervisor.sock"))
        sock.sendall(encode({
            "v": 1, "op": op, "args": args, "token": harness.client.token(),
        }))
        raw = b""
        while b"\n" not in raw:
            block = sock.recv(4096)
            if not block:
                break
            raw += block
    finally:
        sock.close()
    return json.loads(raw.split(b"\n", 1)[0])


def pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


# -- criterion 1 -----------------------------------------------------------
def test_worker_continues_after_submitting_client_process_disconnects(
    harness_factory, worktrees, tmp_path
):
    marker = tmp_path / "launches"
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv(
            "--lines", "3", "--interval", "0.05", "--hold", "0.8",
            "--marker", str(marker)), "timeout": 30}},
        {"w1": root},
    ).start()
    completed = client_cli(
        harness, "submit", "--worker", "stub", "--workspace", "w1",
        "--prompt", "survive my disconnect",
    )
    assert completed.returncode == 0, completed.stderr
    job_id = json.loads(completed.stdout)["job_id"]
    # The submitting MCP-side client process has fully exited at this point.
    assert pid_alive(harness.process.pid) is True
    payload = harness.wait_state(job_id, TERMINAL, timeout=20)
    assert payload["state"] == "succeeded"
    assert "survive my disconnect" in payload["output_chunk"]
    assert "stub finished" in payload["output_chunk"]
    assert marker.read_text().count("\n") == 1


# -- criterion 2 -----------------------------------------------------------
def test_second_client_reads_status_of_another_clients_job(harness_factory, worktrees):
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "2", "--interval", "0.05"), "timeout": 30}},
        {"w1": root},
    ).start()
    submitted = harness.client.submit("stub", "w1", "first client")
    other = SupervisorClient(harness.state_dir / "supervisor.sock", harness.state_dir)
    payload = other.result(submitted["job_id"])
    assert payload["job_id"] == submitted["job_id"]
    assert payload["worker"] == "stub"
    assert other.targets()["workspaces"] == ["w1"]
    assert other.wait(submitted["job_id"], timeout=20)["state"] == "succeeded"


# -- criterion 3 -----------------------------------------------------------
def test_multiple_clients_talk_to_one_supervisor_concurrently(harness_factory, worktrees):
    roots = {f"w{index}": worktrees(f"w{index}") for index in range(6)}
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "2", "--interval", "0.02"), "timeout": 30}},
        roots,
    ).start()
    supervisor_pid = harness.client.ping()["supervisor_pid"]

    def submit_and_wait(index: int) -> dict:
        client = SupervisorClient(harness.state_dir / "supervisor.sock", harness.state_dir)
        submitted = client.submit("stub", f"w{index}", f"task-{index}")
        payload = client.wait(submitted["job_id"], timeout=25)
        payload["prompt"] = f"task-{index}"
        return payload

    with ThreadPoolExecutor(max_workers=6) as pool:
        payloads = list(pool.map(submit_and_wait, range(6)))

    assert harness.client.ping()["supervisor_pid"] == supervisor_pid
    assert len({payload["job_id"] for payload in payloads}) == 6
    for payload in payloads:
        assert payload["state"] == "succeeded", payload
        assert payload["prompt"] in payload["output_chunk"]
    assert len(harness.client.list()["jobs"]) == 6


# -- criterion 4 -----------------------------------------------------------
def test_worker_output_is_collected_incrementally(harness_factory, worktrees):
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "6", "--interval", "0.12"), "timeout": 30}},
        {"w1": root},
    ).start()
    job_id = harness.client.submit("stub", "w1", "streaming")["job_id"]
    chunks: list[str] = []
    offset = 0
    observed_sizes: set[int] = set()
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        payload = harness.client.result(job_id, offset)
        observed_sizes.add(payload["total_bytes"])
        chunks.append(payload["output_chunk"])
        offset = payload["next_offset"]
        if payload["state"] in TERMINAL:
            break
        time.sleep(0.03)
    text = "".join(chunks)
    assert len(observed_sizes) >= 2, "output never grew between polls"
    assert "line-0" in text and "stub finished" in text
    assert text.startswith("stub started")
    # Nothing was duplicated across chunk boundaries.
    assert text.count("stub started") == 1


# -- criteria 5, 7 and 6 (indirect) ---------------------------------------
def test_supervisor_crash_is_detectable_and_job_is_not_replayed(
    harness_factory, worktrees, tmp_path
):
    marker = tmp_path / "launches"
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv(
            "--lines", "2", "--interval", "0.05", "--hold", "4.0",
            "--marker", str(marker)), "timeout": 30}},
        {"w1": root},
    ).start()
    job_id = harness.client.submit("stub", "w1", "crash me")["job_id"]
    wait_until(marker.exists)
    worker_pid = int(marker.read_text().split()[0])
    harness.kill()

    with pytest.raises(SupervisorUnavailable):
        harness.client.ping(timeout=0.5)
    assert pid_alive(worker_pid), "worker must outlive the supervisor that launched it"
    assert harness.client.heartbeat_age() is not None

    harness.start()
    adopted = harness.client.result(job_id)
    assert adopted["state"] == "running"
    assert "adopted" in adopted["history"][-1]["reason"]
    assert adopted["worker_alive"] is True

    final = harness.wait_state(job_id, TERMINAL, timeout=20)
    assert final["state"] == "unknown"
    assert final["verified"] is False
    assert final["total_bytes"] > 0
    assert marker.read_text().count("\n") == 1, "the job must never be replayed"
    assert final["quarantined"] is True
    with pytest.raises(ProtocolError) as excinfo:
        harness.client.submit("stub", "w1", "retry without ack")
    assert excinfo.value.code == "workspace_busy"

    # Only an operator reconciliation may release the workspace: no client op can.
    harness.stop()
    reconcile(harness, job_id)
    harness.start()
    resolved = harness.client.result(job_id)
    assert resolved["state"] == "reconciled"
    assert resolved["quarantined"] is False
    assert resolved["verified"] is False
    retry = harness.client.submit("stub", "w1", "explicit retry")
    assert retry["state"] == "running"


# -- criterion 6 -----------------------------------------------------------
def test_pid_alone_does_not_establish_process_identity(
    harness_factory, worktrees, tmp_path
):
    """A journal row pointing at a live, unrelated pid must not be adopted."""
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1"), "timeout": 30}},
        {"w1": root},
    )
    logs = harness.state_dir / "logs"
    logs.mkdir(mode=0o700)
    journal = Journal(harness.state_dir)
    journal.register_generation("old-generation", 1, "old-token")
    journal.create(
        job_id="forged-running", worker="stub", workspace="w1", root=root,
        prompt="forged", argv=stub_argv(), log_path=logs / "forged-running.log",
        deadline_at=time.time() + 60, generation="old-generation",
        launch_tag="a-tag-this-process-never-had",
        launch_generation="old-generation",
    )
    journal.transition(
        "forged-running", "running", pgid=os.getpid(), worker_pid=os.getpid(),
        worker_start="a-start-time-this-process-never-had",
        worker_tag="a-tag-this-process-never-had", reason="forged row",
    )
    journal.create(
        job_id="forged-queued", worker="stub", workspace="w1", root=root,
        prompt="forged", argv=stub_argv(), log_path=logs / "forged-queued.log",
        deadline_at=time.time() + 60, generation="old-generation",
        launch_tag="b" * 32, launch_generation="old-generation",
    )
    journal.close()
    harness.start()

    running = harness.client.result("forged-running")
    assert running["state"] == "unknown"
    assert running["verified"] is False
    assert running["worker_identity"]["pid"] == os.getpid()
    assert [event["state"] for event in running["history"]] == [
        "queued", "running", "unknown",
    ]
    assert "unverified" in running["history"][-1]["reason"]
    assert running["quarantined"] is True
    # The test process (the forged pid) is untouched: no signal was sent.
    assert pid_alive(os.getpid())

    queued = harness.client.result("forged-queued")
    assert queued["state"] == "unknown"
    assert "ambiguous" in queued["history"][-1]["reason"]


# -- process groups, descendants and deadlines ----------------------------
def test_deadline_terminates_the_whole_worker_group(harness_factory, worktrees, tmp_path):
    marker = tmp_path / "launches"
    descendant_file = tmp_path / "descendant.pid"
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv(
            "--lines", "200", "--interval", "0.1", "--marker", str(marker),
            "--descendant-file", str(descendant_file),
            "--ignore-sigterm", "--ignore-sigterm-descendant"), "timeout": 1.0}},
        {"w1": root},
    ).start()
    started = time.monotonic()
    job_id = harness.client.submit("stub", "w1", "run until deadline")["job_id"]
    wait_until(descendant_file.exists)
    descendant_pid = int(descendant_file.read_text())
    payload = harness.wait_state(job_id, TERMINAL, timeout=30)
    elapsed = time.monotonic() - started

    assert payload["state"] == "failed"
    assert payload["exit_code"] is not None and payload["exit_code"] < 0
    assert "deadline" in payload["history"][-1]["reason"]
    assert elapsed >= 2.0, "SIGTERM grace must be honoured before SIGKILL"
    worker_pid = int(marker.read_text().split()[0])
    wait_until(lambda: not group_exists(worker_pid), timeout=5)
    wait_until(lambda: not pid_alive(descendant_pid), timeout=5)


# -- secure local communication -------------------------------------------
def test_socket_permissions_and_token_boundary(harness_factory, worktrees):
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1"), "timeout": 30}},
        {"w1": root},
    ).start()

    assert harness.state_dir.stat().st_mode & 0o777 == 0o700
    for name in ("supervisor.sock", "token", "journal.sqlite3"):
        path = harness.state_dir / name
        assert path.stat().st_mode & 0o777 == 0o600, name

    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(5)
    try:
        sock.connect(str(harness.state_dir / "supervisor.sock"))
        sock.sendall(encode({"v": 1, "op": "ping", "args": {}, "token": "0" * 64}))
        raw = b""
        while b"\n" not in raw:
            raw += sock.recv(4096)
    finally:
        sock.close()
    with pytest.raises(ProtocolError) as excinfo:
        decode_response(raw.split(b"\n")[0])
    assert excinfo.value.code == "unauthorized"

    from experiments.supervisor.supervisor import peer_uid

    left, right = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        assert peer_uid(left) == os.getuid()
    finally:
        left.close()
        right.close()


# -- ownership, shutdown and adoption -------------------------------------
def test_graceful_shutdown_keeps_worker_running_and_next_supervisor_adopts(
    harness_factory, worktrees, tmp_path
):
    marker = tmp_path / "launches"
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv(
            "--lines", "2", "--interval", "0.05", "--hold", "4.0",
            "--marker", str(marker)), "timeout": 30}},
        {"w1": root},
    ).start()
    job_id = harness.client.submit("stub", "w1", "graceful stop")["job_id"]
    wait_until(marker.exists)
    worker_pid = int(marker.read_text().split()[0])
    harness.stop()
    assert pid_alive(worker_pid)
    with pytest.raises(SupervisorUnavailable):
        harness.client.ping(timeout=0.5)

    harness.start()
    adopted = harness.client.result(job_id)
    assert adopted["state"] == "running"
    assert "adopted" in adopted["history"][-1]["reason"]
    final = harness.wait_state(job_id, TERMINAL, timeout=20)
    assert final["state"] == "unknown"
    assert "not replayed" in final["history"][-1]["reason"]
    assert marker.read_text().count("\n") == 1


def test_second_supervisor_cannot_own_the_same_state_dir(harness_factory, worktrees):
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1"), "timeout": 30}},
        {"w1": root},
    ).start()
    second = subprocess.run(
        [sys.executable, "-m", "experiments.supervisor.supervisor", "run",
         "--config", str(harness.config_path)],
        cwd=str(ROOT), env=child_env(), capture_output=True, text=True, timeout=30,
    )
    assert second.returncode == 2
    assert "another supervisor" in second.stderr


# -- non-blocking submission and polling ----------------------------------
def test_wait_returns_promptly_while_the_worker_is_still_running(
    harness_factory, worktrees
):
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1", "--hold", "1.0"), "timeout": 30}},
        {"w1": root},
    ).start()
    started = time.monotonic()
    submitted = harness.client.submit("stub", "w1", "slow")
    assert submitted["state"] == "running"
    assert time.monotonic() - started < 1.0
    payload = harness.client.wait(submitted["job_id"], timeout=0.2)
    assert payload["state"] == "running"
    assert payload["has_more"] in (True, False)
    with pytest.raises(ProtocolError) as excinfo:
        harness.client.submit("no-such-worker", "w1", "x")
    assert excinfo.value.code == "unknown_worker"
    with pytest.raises(ProtocolError) as excinfo:
        harness.client.submit("stub", "no-such-workspace", "x")
    assert excinfo.value.code == "unknown_workspace"


# -- P1.1 defect 1: quarantine must survive every restart ------------------
def test_unknown_job_keeps_quarantine_across_a_second_restart(
    harness_factory, worktrees, tmp_path
):
    """Regression: a second restart rebuilt reservations from ``queued/running``
    only, so an already-``unknown`` job silently stopped owning its workspace."""
    marker = tmp_path / "launches"
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv(
            "--lines", "2", "--interval", "0.05", "--hold", "0.6",
            "--marker", str(marker)), "timeout": 30}},
        {"w1": root},
    ).start()
    job_id = harness.client.submit("stub", "w1", "restart me twice")["job_id"]
    wait_until(marker.exists)

    harness.kill()  # generation 1 dies while the worker is alive
    harness.start()
    first = harness.wait_state(job_id, TERMINAL, timeout=20)
    assert first["state"] == "unknown"
    assert first["quarantined"] is True

    harness.kill()  # generation 2 dies with the job already "unknown"
    harness.start()
    after = harness.client.result(job_id)
    assert after["state"] == "unknown"
    assert after["quarantined"] is True, "quarantine was lost on the second restart"
    with pytest.raises(ProtocolError) as excinfo:
        harness.client.submit("stub", "w1", "retry after restart")
    assert excinfo.value.code == "workspace_busy"
    assert job_id in excinfo.value.message
    assert marker.read_text().count("\n") == 1, "the job must never be replayed"

    # And an unresolved outcome still cannot be forgotten into a release.
    with pytest.raises(ProtocolError) as excinfo:
        harness.client.result(job_id, forget=True)
    assert excinfo.value.code == "unresolved_job"
    with pytest.raises(ProtocolError) as excinfo:
        harness.client.submit("stub", "w1", "still retrying")
    assert excinfo.value.code == "workspace_busy"

    harness.stop()
    reconcile(harness, job_id)
    harness.start()
    assert harness.client.result(job_id)["quarantined"] is False
    assert harness.client.submit("stub", "w1", "explicit retry")["state"] == "running"


# -- P1.1 defect 2: forgetting must not release another job ---------------
def test_forgetting_a_resolved_job_does_not_release_another_jobs_reservation(
    harness_factory, worktrees
):
    """Regression: forget popped the workspace key unconditionally, freeing a
    workspace that a newer job was still using."""
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1", "--hold", "0.8"), "timeout": 30}},
        {"w1": root},
    ).start()
    old = harness.client.submit("stub", "w1", "old job")["job_id"]
    assert harness.wait_state(old, TERMINAL, timeout=20)["state"] == "succeeded"

    holding = harness.client.submit("stub", "w1", "newer job")["job_id"]
    assert harness.client.result(holding)["quarantined"] is True

    forgotten = harness.client.result(old, forget=True)
    assert forgotten["job_id"] == old
    assert harness.client.result(holding)["quarantined"] is True
    with pytest.raises(ProtocolError) as excinfo:
        harness.client.submit("stub", "w1", "third job")
    assert excinfo.value.code == "workspace_busy"
    assert holding in excinfo.value.message

    final = harness.wait_state(holding, TERMINAL, timeout=20)
    assert final["state"] == "succeeded"
    # The newer job's own completion is what frees the workspace.
    assert harness.client.submit("stub", "w1", "third job")["state"] == "running"


# -- P1.1 defect 3: reconciling one job must not release another ---------
def test_reconciling_one_unresolved_job_keeps_another_jobs_reservation(
    harness_factory, worktrees
):
    """Regression: clearing one unresolved job released the workspace key
    unconditionally, freeing a newer unresolved job's workspace."""
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1"), "timeout": 30}},
        {"w1": root},
    )
    ids = ["unresolved-old", "unresolved-new"]
    seed_jobs(harness, ids, root=root)
    harness.start()

    for job_id in ids:
        payload = harness.client.result(job_id)
        assert payload["state"] == "unknown"
        assert payload["quarantined"] is True
    with pytest.raises(ProtocolError) as excinfo:
        harness.client.submit("stub", "w1", "blocked by two jobs")
    assert excinfo.value.code == "workspace_busy"

    harness.stop()
    reconcile(harness, ids[0], reason="older job inspected")
    harness.start()
    with pytest.raises(ProtocolError) as excinfo:
        harness.client.submit("stub", "w1", "blocked by the newer job")
    assert excinfo.value.code == "workspace_busy", "reconcile released another job's workspace"
    assert ids[1] in excinfo.value.message
    assert harness.client.result(ids[1])["quarantined"] is True

    harness.stop()
    reconcile(harness, ids[1], reason="newer job inspected")
    harness.start()
    assert harness.client.submit("stub", "w1", "now allowed")["state"] == "running"


def test_running_job_cannot_be_forgotten(harness_factory, worktrees):
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1", "--hold", "0.6"), "timeout": 30}},
        {"w1": root},
    ).start()
    job_id = harness.client.submit("stub", "w1", "forget me if you can")["job_id"]
    with pytest.raises(ProtocolError) as excinfo:
        harness.client.result(job_id, forget=True)
    assert excinfo.value.code == "unresolved_job"
    payload = harness.client.result(job_id)
    assert payload["quarantined"] is True

    assert harness.wait_state(job_id, TERMINAL, timeout=20)["state"] == "succeeded"
    assert harness.client.result(job_id, forget=True)["job_id"] == job_id
    assert [job["job_id"] for job in harness.client.list()["jobs"]] == []


# -- P1.2: unresolved outcomes own the workspace until reconciliation -------
@pytest.mark.parametrize("state", ["interrupted", "orphaned"])
def test_unresolved_state_keeps_quarantine_across_restarts(
    harness_factory, worktrees, state
):
    """Regression: reconstruction covered ``queued``/``running``/``unknown``
    only, so an ``interrupted`` or ``orphaned`` job stopped owning its workspace
    and its outcome could be released without any reconciliation."""
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1"), "timeout": 30}},
        {"w1": root},
    )
    job_id = f"{state}-job"
    seed_jobs(harness, [job_id], root=root, state=state)
    harness.start()

    first = harness.client.result(job_id)
    assert first["state"] == state
    assert first["quarantined"] is True, f"{state} lost its reservation at startup"
    with pytest.raises(ProtocolError) as excinfo:
        harness.client.submit("stub", "w1", "retry over an unresolved job")
    assert excinfo.value.code == "workspace_busy"
    assert job_id in excinfo.value.message
    with pytest.raises(ProtocolError) as excinfo:
        harness.client.result(job_id, forget=True)
    assert excinfo.value.code == "unresolved_job"

    harness.kill()
    harness.start()
    after = harness.client.result(job_id)
    assert after["state"] == state
    assert after["quarantined"] is True, f"{state} lost its reservation after a restart"
    assert after["history"][-1]["state"] == state, "recovery must not re-transition it"

    # Only an operator reconciliation releases it, and only after a restart
    # rebuilds the reservations from the journal.
    harness.stop()
    reconcile(harness, job_id)
    harness.start()
    assert harness.client.result(job_id)["quarantined"] is False
    assert harness.client.submit("stub", "w1", "allowed now")["state"] == "running"


# -- P1.2: acknowledgement is gone from the client protocol ----------------
def test_client_protocol_cannot_clear_a_quarantined_workspace(harness_factory, worktrees):
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1"), "timeout": 30}},
        {"w1": root},
    )
    seed_jobs(harness, ["unresolved"], root=root)
    harness.start()

    assert "acknowledge" not in OPS
    assert "reconcile" not in OPS
    assert not hasattr(harness.client, "acknowledge")
    refused = raw_response(harness, "acknowledge", job_id="unresolved", note="self-cleared")
    assert refused["ok"] is False
    assert refused["error"]["code"] == "unknown_op"
    assert harness.client.result("unresolved")["quarantined"] is True

    # The operator path is offline by construction: it cannot share the journal
    # with a running supervisor.
    running = operator_cli(
        harness, "reconcile", "--job-id", "unresolved",
        "--decision", "confirmed_stopped", "--evidence", "ps inspected",
        "--reason", "operator", "--confirm-worker-stopped",
    )
    assert running.returncode == 2
    assert "another supervisor" in running.stderr
    assert harness.client.result("unresolved")["quarantined"] is True


def test_reconcile_requires_attestation_evidence_and_a_reason(harness_factory, worktrees):
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1"), "timeout": 30}},
        {"w1": root},
    )
    seed_jobs(harness, ["unresolved"], root=root)

    no_attestation = operator_cli(
        harness, "reconcile", "--job-id", "unresolved",
        "--decision", "confirmed_stopped", "--evidence", "ps inspected",
        "--reason", "operator",
    )
    assert no_attestation.returncode == 2
    assert "attestation" in no_attestation.stderr

    blank_evidence = operator_cli(
        harness, "reconcile", "--job-id", "unresolved",
        "--decision", "confirmed_stopped", "--evidence", "   ",
        "--reason", "operator", "--confirm-worker-stopped",
    )
    assert blank_evidence.returncode == 2
    assert "evidence" in blank_evidence.stderr

    blank_reason = operator_cli(
        harness, "reconcile", "--job-id", "unresolved",
        "--decision", "confirmed_stopped", "--evidence", "ps inspected",
        "--reason", "", "--confirm-worker-stopped",
    )
    assert blank_reason.returncode == 2
    assert "reason" in blank_reason.stderr

    # Nothing above changed the journal: the job still holds its workspace.
    listed = json.loads(operator_cli(harness, "list").stdout)["jobs"]
    assert [(job["job_id"], job["state"]) for job in listed] == [("unresolved", "queued")]
    assert listed[0]["reconciliation"] is None


def test_reconcile_rejects_repeated_and_resolved_reconciliation(harness_factory, worktrees):
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1", "--interval", "0"), "timeout": 30}},
        {"w1": root},
    )
    seed_jobs(harness, ["already-resolved"], root=root, state="interrupted")
    record = reconcile(harness, "already-resolved")
    assert record["prior_state"] == "interrupted"
    assert record["verified"] is False

    again = operator_cli(
        harness, "reconcile", "--job-id", "already-resolved",
        "--decision", "abandoned", "--evidence", "second look",
        "--reason", "operator reconsidered", "--confirm-worker-stopped",
    )
    assert again.returncode == 2
    assert "already reconciled" in again.stderr

    harness.start()
    job_id = harness.client.submit("stub", "w1", "finished cleanly")["job_id"]
    assert harness.wait_state(job_id, {"succeeded"}, timeout=20)["state"] == "succeeded"
    harness.stop()
    terminal = operator_cli(
        harness, "reconcile", "--job-id", job_id,
        "--decision", "confirmed_stopped", "--evidence", "ps inspected",
        "--reason", "operator", "--confirm-worker-stopped",
    )
    assert terminal.returncode == 2
    assert "cannot be reconciled" in terminal.stderr


def test_reconcile_refuses_an_unhealthy_journal(harness_factory, worktrees):
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1"), "timeout": 30}},
        {"w1": root},
    )
    seed_jobs(harness, ["unresolved"], root=root)
    Heartbeat(harness.state_dir).write({
        "generation": "stopped-generation", "pid": 1, "start_token": "token",
        "state": "stopped", "journal_healthy": False,
    })

    refused = operator_cli(
        harness, "reconcile", "--job-id", "unresolved",
        "--decision", "confirmed_stopped", "--evidence", "ps inspected",
        "--reason", "operator", "--confirm-worker-stopped",
    )
    assert refused.returncode == 2
    assert "unhealthy" in refused.stderr
    listed = operator_cli(harness, "list")
    assert listed.returncode == 2
    assert "unhealthy" in listed.stderr

    journal = Journal(harness.state_dir)
    try:
        assert journal.get("unresolved")["state"] == "queued"
        assert journal.reconciliation("unresolved") is None
    finally:
        journal.close()


def test_reconciled_job_is_forgettable_but_the_audit_record_survives(
    harness_factory, worktrees
):
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1", "--interval", "0"), "timeout": 30}},
        {"w1": root},
    )
    seed_jobs(harness, ["reviewed"], root=root, state="orphaned")
    harness.start()
    assert harness.client.result("reviewed")["quarantined"] is True
    harness.stop()

    reconcile(
        harness, "reviewed", decision="abandoned",
        evidence="ps -ef shows no worker; git status clean in the worktree",
        reason="worktree inspected and reset by operator",
    )
    harness.start()
    payload = harness.client.result("reviewed")
    assert payload["state"] == "reconciled"
    assert payload["quarantined"] is False
    assert payload["reconciliation"]["evidence"].startswith("ps -ef")
    assert harness.client.result("reviewed", forget=True)["job_id"] == "reviewed"
    assert "reviewed" not in [job["job_id"] for job in harness.client.list()["jobs"]]
    assert harness.client.submit("stub", "w1", "after reconciliation")["state"] == "running"
    harness.stop()

    journal = Journal(harness.state_dir)
    try:
        audit = journal.reconciliation("reviewed")
        assert audit["decision"] == "abandoned"
        assert "reset by operator" in audit["reason"]
        assert journal.get("reviewed")["forgotten"] == 1
        assert journal.history("reviewed")[-1]["state"] == "reconciled"
    finally:
        journal.close()


# -- P1.2: process supervision --------------------------------------------
def test_orphaned_descendants_keep_the_workspace_quarantined(
    harness_factory, worktrees, tmp_path
):
    marker = tmp_path / "launches"
    descendant_file = tmp_path / "descendant.pid"
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv(
            "--lines", "1", "--interval", "0", "--marker", str(marker),
            "--descendant-file", str(descendant_file)), "timeout": 30}},
        {"w1": root},
    ).start()
    job_id = harness.client.submit("stub", "w1", "leave a descendant behind")["job_id"]
    try:
        payload = harness.wait_state(job_id, {"orphaned"}, timeout=20)
        descendant_pid = int(descendant_file.read_text())
        assert payload["state"] == "orphaned"
        assert payload["exit_code"] == 0
        assert payload["quarantined"] is True
        assert "descendants remain active" in payload["history"][-1]["reason"]
        worker_pid = int(marker.read_text().split()[0])
        assert pid_alive(worker_pid) is False, "the worker itself did exit"
        assert pid_alive(descendant_pid) is True
        with pytest.raises(ProtocolError) as excinfo:
            harness.client.submit("stub", "w1", "another job on the same tree")
        assert excinfo.value.code == "workspace_busy"
        with pytest.raises(ProtocolError) as excinfo:
            harness.client.result(job_id, forget=True)
        assert excinfo.value.code == "unresolved_job"
    finally:
        pgid = int(marker.read_text().split()[1])
        try:
            os.killpg(pgid, signal.SIGKILL)
        except OSError:
            pass


def test_identity_requires_a_nonempty_launch_tag(harness_factory, worktrees):
    """A pid + start token without a launch tag is an incomplete identity and
    must never be verified, adopted or signalled."""
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1"), "timeout": 30}},
        {"w1": root},
    )
    token = identity.start_token(os.getpid())
    assert token
    assert identity.identity_from_row(os.getpid(), token, "") is None
    assert identity.identity_from_row(os.getpid(), token, None) is None
    assert identity.capture(os.getpid(), "") is None
    assert identity.ProcessIdentity(os.getpid(), token, "").verify() is False

    seed_jobs(harness, ["tagless"], root=root)
    journal = Journal(harness.state_dir)
    journal.transition(
        "tagless", "running", pgid=os.getpid(), worker_pid=os.getpid(),
        worker_start=token, worker_tag="", reason="forged row without a launch tag",
    )
    journal.close()

    harness.start()
    payload = harness.client.result("tagless")
    assert payload["state"] == "unknown"
    assert payload["verified"] is False
    assert payload["quarantined"] is True
    assert "unverified" in payload["history"][-1]["reason"]
    assert pid_alive(os.getpid()), "an incomplete identity must never be signalled"


def test_journal_write_failure_is_exposed_without_a_durable_state(
    harness_factory, worktrees, monkeypatch
):
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1"), "timeout": 30}},
        {"w1": root},
    )
    supervisor = Supervisor(load_config(harness.config_path))
    try:
        job_id = "volatile"
        supervisor.journal.create(
            job_id=job_id, worker="stub", workspace="w1", root=root,
            prompt="volatile", argv=stub_argv(),
            log_path=harness.state_dir / "logs" / f"{job_id}.log",
            deadline_at=time.time() + 30, generation=supervisor.generation,
            launch_tag="c" * 32, launch_generation=supervisor.generation,
        )
        supervisor._reserve(root, job_id)

        def unavailable(*_args, **_kwargs):
            raise sqlite3.OperationalError("disk I/O error")

        monkeypatch.setattr(supervisor.journal, "transition", unavailable)
        supervisor._finish(job_id, root, "succeeded", exit_code=0, reason="completed")

        payload = supervisor._payload(supervisor.journal.get(job_id), 0)
        assert supervisor.journal_healthy is False
        assert payload["journal_healthy"] is False
        assert payload["state_persisted"] is False
        assert payload["state"] == "unknown"
        assert payload["last_durable_state"] == "queued"
        assert payload["quarantined"] is True
        assert job_id in supervisor._holders(root), "a failed write must not release"

        listed = supervisor._list()
        assert listed["journal_healthy"] is False
        assert listed["jobs"][0]["state"] == "unknown"
        assert listed["jobs"][0]["state_persisted"] is False
        assert listed["jobs"][0]["last_durable_state"] == "queued"

        waited = asyncio.run(supervisor._wait({"job_id": job_id, "offset": 0, "timeout": 10.0}))
        assert waited["state"] == "unknown"
        assert waited["state_persisted"] is False
        assert waited["last_durable_state"] == "queued"
        assert waited["quarantined"] is True
    finally:
        supervisor.journal.close()


def test_submit_fails_closed_when_the_running_transition_cannot_be_written(
    harness_factory, worktrees, monkeypatch
):
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "50", "--interval", "0.1"),
                  "timeout": 30}},
        {"w1": root},
    )
    supervisor = Supervisor(load_config(harness.config_path))
    supervisor.log_dir.mkdir(parents=True, exist_ok=True)
    from experiments.supervisor import supervisor as supervisor_module

    real_spawn = supervisor_module.spawn
    spawned: list[int] = []

    async def recording_spawn(*args, **kwargs):
        process = await real_spawn(*args, **kwargs)
        spawned.append(process.pid)
        return process

    monkeypatch.setattr(supervisor_module, "spawn", recording_spawn)
    try:
        durable_transition = supervisor.journal.transition

        def failing(job_id, state, **kwargs):
            if state == "running":
                raise sqlite3.OperationalError("disk I/O error")
            return durable_transition(job_id, state, **kwargs)

        monkeypatch.setattr(supervisor.journal, "transition", failing)
        with pytest.raises(ProtocolError) as excinfo:
            asyncio.run(supervisor._submit({
                "worker": "stub", "workspace": "w1", "prompt": "fail closed",
            }))
        assert excinfo.value.code == "journal_unavailable"
        assert "unknown" in excinfo.value.message
        assert supervisor.journal_healthy is False

        rows = supervisor.journal.visible()
        assert [row["state"] for row in rows] == ["queued"]
        job_id = rows[0]["job_id"]
        assert job_id in supervisor._holders(root), "the workspace must stay quarantined"

        result_payload = supervisor._result({"job_id": job_id, "offset": 0, "forget": False})
        assert result_payload["state"] == "unknown"
        assert result_payload["state_persisted"] is False
        assert result_payload["last_durable_state"] == "queued"
        list_payload = supervisor._list()
        assert list_payload["jobs"][0]["state"] == "unknown"
        assert list_payload["jobs"][0]["state_persisted"] is False
        assert list_payload["jobs"][0]["last_durable_state"] == "queued"

        # The launched worker was terminated via verified identity rather than left unwatched.
        assert spawned, "no worker was launched"
        wait_until(lambda: not group_exists(spawned[0]), timeout=10)
        assert pid_alive(spawned[0]) is False
    finally:
        supervisor.journal.close()


def test_identity_failure_does_not_signal_unverified_group_and_keeps_quarantine(
    harness_factory, worktrees, monkeypatch
):
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1", "--interval", "0"), "timeout": 30}},
        {"w1": root},
    )
    supervisor = Supervisor(load_config(harness.config_path))
    supervisor.log_dir.mkdir(parents=True, exist_ok=True)
    from experiments.supervisor import supervisor as supervisor_module

    signalled: list[tuple[int, object]] = []
    monkeypatch.setattr(
        supervisor_module,
        "terminate_group",
        lambda pgid, **kw: signalled.append((pgid, kw)) or True,
    )
    monkeypatch.setattr(supervisor_module.identity, "capture", lambda pid, tag=None: None)
    try:
        with pytest.raises(ProtocolError) as excinfo:
            asyncio.run(supervisor._submit({
                "worker": "stub", "workspace": "w1", "prompt": "unidentified",
            }))
        assert excinfo.value.code == "identity_unverified"
        assert "termination unverified" in excinfo.value.message
        assert signalled == [], "must never signal a process group without verified identity"
        rows = supervisor.journal.visible()
        assert len(rows) == 1
        assert rows[0]["job_id"] in supervisor._holders(root)
    finally:
        supervisor.journal.close()


def test_launch_journal_failure_reports_uncertainty_when_termination_unverified(
    harness_factory, worktrees, monkeypatch
):
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1", "--interval", "0"), "timeout": 30}},
        {"w1": root},
    )
    supervisor = Supervisor(load_config(harness.config_path))
    supervisor.log_dir.mkdir(parents=True, exist_ok=True)
    from experiments.supervisor import supervisor as supervisor_module

    durable_transition = supervisor.journal.transition

    def failing(job_id, state, **kwargs):
        if state == "running":
            raise sqlite3.OperationalError("disk I/O error")
        return durable_transition(job_id, state, **kwargs)

    monkeypatch.setattr(supervisor.journal, "transition", failing)
    monkeypatch.setattr(supervisor_module, "terminate_group", lambda pgid, **kw: False)
    try:
        with pytest.raises(ProtocolError) as excinfo:
            asyncio.run(supervisor._submit({
                "worker": "stub", "workspace": "w1", "prompt": "uncertain term",
            }))
        assert excinfo.value.code == "journal_unavailable"
        assert "termination could not be established" in excinfo.value.message
        rows = supervisor.journal.visible()
        assert rows[0]["job_id"] in supervisor._holders(root)
    finally:
        supervisor.journal.close()


def test_operator_checks_journal_health_under_lock_and_rejects_corrupt_journal_with_stale_heartbeat(
    harness_factory, worktrees
):
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1"), "timeout": 30}},
        {"w1": root},
    )
    seed_jobs(harness, ["stale-hb"], root=root, state="unknown")

    # 1. While supervisor holds the lock, operator must fail with lock error even if heartbeat is unhealthy.
    harness.start()
    Heartbeat(harness.state_dir).write({
        "generation": "live", "pid": 1, "start_token": "tok",
        "state": "running", "journal_healthy": False,
    })
    locked = operator_cli(harness, "list")
    assert locked.returncode == 2
    assert "another supervisor owns this state directory" in locked.stderr
    harness.stop()

    # 2. With a stale-healthy heartbeat and a corrupted SQLite journal, operator must refuse.
    Heartbeat(harness.state_dir).write({
        "generation": "stale", "pid": 1, "start_token": "tok",
        "state": "running", "journal_healthy": True,
    })
    (harness.state_dir / "journal.sqlite3").write_bytes(b"corrupted-sqlite-header")
    corrupted = operator_cli(
        harness, "reconcile", "--job-id", "stale-hb",
        "--decision", "confirmed_stopped", "--evidence", "ps inspected",
        "--reason", "operator", "--confirm-worker-stopped",
    )
    assert corrupted.returncode == 2
    assert "unhealthy" in corrupted.stderr


def test_submit_running_journal_failure_survives_transient_execve_verify_race(
    harness_factory, worktrees, monkeypatch
):
    """Transient execve() /proc/<pid>/environ misses must not leave the child unkilled/unreaped."""
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "50", "--interval", "0.1"), "timeout": 30}},
        {"w1": root},
    )
    supervisor = Supervisor(load_config(harness.config_path))
    supervisor.log_dir.mkdir(parents=True, exist_ok=True)
    from experiments.supervisor import identity as identity_module
    from experiments.supervisor import supervisor as supervisor_module

    real_spawn = supervisor_module.spawn
    spawned: list[int] = []

    async def recording_spawn(*args, **kwargs):
        process = await real_spawn(*args, **kwargs)
        spawned.append(process.pid)
        return process

    real_env_tag = identity_module.environment_tag
    env_calls = 0

    def flaky_env_tag(pid: int, *args, **kwargs):
        nonlocal env_calls
        env_calls += 1
        if env_calls <= 2:
            return None
        return real_env_tag(pid, *args, **kwargs)

    monkeypatch.setattr(supervisor_module, "spawn", recording_spawn)
    monkeypatch.setattr(identity_module, "environment_tag", flaky_env_tag)
    try:
        durable_transition = supervisor.journal.transition

        def failing(job_id, state, **kwargs):
            if state == "running":
                raise sqlite3.OperationalError("disk I/O error")
            return durable_transition(job_id, state, **kwargs)

        monkeypatch.setattr(supervisor.journal, "transition", failing)
        with pytest.raises(ProtocolError) as excinfo:
            asyncio.run(supervisor._submit({
                "worker": "stub", "workspace": "w1", "prompt": "execve race",
            }))
        assert excinfo.value.code == "journal_unavailable"
        assert "was terminated" in excinfo.value.message
        assert env_calls >= 3
        assert spawned
        wait_until(lambda: not group_exists(spawned[0]), timeout=5)
        assert pid_alive(spawned[0]) is False
    finally:
        supervisor.journal.close()


def test_submit_running_journal_failure_reaps_exited_zombie_when_terminate_reports_false(
    harness_factory, worktrees, monkeypatch
):
    """An exited child must still be reaped even when terminate_group returns False."""
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1", "--interval", "0"), "timeout": 30}},
        {"w1": root},
    )
    supervisor = Supervisor(load_config(harness.config_path))
    supervisor.log_dir.mkdir(parents=True, exist_ok=True)
    from experiments.supervisor import supervisor as supervisor_module

    real_spawn = supervisor_module.spawn
    spawned: list = []

    async def recording_spawn(*args, **kwargs):
        process = await real_spawn(*args, **kwargs)
        spawned.append(process)
        return process

    def kill_without_reap(pgid: int, **_kw) -> bool:
        os.killpg(pgid, signal.SIGKILL)
        # Allow the kernel to deliver SIGKILL without reaping so the child is a zombie.
        time.sleep(0.1)
        return False

    monkeypatch.setattr(supervisor_module, "spawn", recording_spawn)
    monkeypatch.setattr(supervisor_module, "terminate_group", kill_without_reap)
    try:
        durable_transition = supervisor.journal.transition

        def failing(job_id, state, **kwargs):
            if state == "running":
                raise sqlite3.OperationalError("disk I/O error")
            return durable_transition(job_id, state, **kwargs)

        monkeypatch.setattr(supervisor.journal, "transition", failing)
        with pytest.raises(ProtocolError) as excinfo:
            asyncio.run(supervisor._submit({
                "worker": "stub", "workspace": "w1", "prompt": "zombie reap",
            }))
        assert excinfo.value.code == "journal_unavailable"
        assert "termination could not be established" in excinfo.value.message
        assert spawned
        proc = spawned[0]
        assert proc.returncode is not None
        assert group_exists(proc.pid) is False
    finally:
        supervisor.journal.close()


def test_submit_running_journal_failure_reaps_late_exiting_child_without_signal(
    harness_factory, worktrees, tmp_path, monkeypatch
):
    """If termination is unverified and the child is still alive, track a reaper until late exit."""
    root = worktrees("w1")
    gate = tmp_path / "exit.gate"
    script = tmp_path / "gated_worker.py"
    script.write_text(
        "import pathlib, sys, time\n"
        f"gate = pathlib.Path({repr(str(gate))})\n"
        "while not gate.exists():\n"
        "    time.sleep(0.02)\n",
        encoding="utf-8",
    )
    harness = harness_factory(
        {"stub": {"argv": [sys.executable, str(script), "{prompt}"], "timeout": 30}},
        {"w1": root},
    )
    supervisor = Supervisor(load_config(harness.config_path))
    supervisor.log_dir.mkdir(parents=True, exist_ok=True)
    from experiments.supervisor import supervisor as supervisor_module

    real_spawn = supervisor_module.spawn
    spawned: list = []

    async def recording_spawn(*args, **kwargs):
        process = await real_spawn(*args, **kwargs)
        spawned.append(process)
        return process

    signals_sent: list[int] = []

    def unverified_no_signal(pgid: int, **_kw) -> bool:
        signals_sent.append(pgid)
        return False

    monkeypatch.setattr(supervisor_module, "spawn", recording_spawn)
    monkeypatch.setattr(supervisor_module, "terminate_group", unverified_no_signal)
    durable_transition = supervisor.journal.transition

    def failing(job_id, state, **kwargs):
        if state == "running":
            raise sqlite3.OperationalError("disk I/O error")
        return durable_transition(job_id, state, **kwargs)

    monkeypatch.setattr(supervisor.journal, "transition", failing)

    async def scenario() -> None:
        with pytest.raises(ProtocolError) as excinfo:
            await supervisor._submit({
                "worker": "stub", "workspace": "w1", "prompt": "late exit",
            })
        assert excinfo.value.code == "journal_unavailable"
        assert "termination could not be established" in excinfo.value.message
        assert len(signals_sent) == 1
        assert spawned
        proc = spawned[0]
        rows = supervisor.journal.visible()
        job_id = rows[0]["job_id"]
        assert job_id in supervisor._holders(root)
        assert pid_alive(proc.pid) is True
        assert proc.poll() is None
        assert job_id in supervisor.monitors

        # Let the child exit only after cleanup has returned; no signal or extra submit.
        gate.write_text("exit-now", encoding="utf-8")
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if not group_exists(proc.pid) and job_id not in supervisor.monitors:
                break
            await asyncio.sleep(0.02)
        assert proc.returncode == 0
        assert group_exists(proc.pid) is False
        assert pid_alive(proc.pid) is False
        assert job_id not in supervisor.monitors
        assert job_id in supervisor._holders(root)

    try:
        asyncio.run(scenario())
    finally:
        if spawned and spawned[0].poll() is None:
            try:
                os.killpg(spawned[0].pid, signal.SIGKILL)
                spawned[0].poll()
            except ProcessLookupError:
                pass
        supervisor.journal.close()
