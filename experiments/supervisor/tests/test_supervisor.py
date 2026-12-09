"""End-to-end acceptance tests against a real supervisor and real stub workers.

Every test uses the harmless local stub (``experiments/supervisor/stub_worker.py``);
no AI CLI, account, network, Pipebridge checkout or production dispatch code is
involved.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from conftest import ROOT, stub_argv
from experiments.supervisor.client import SupervisorClient, SupervisorUnavailable
from experiments.supervisor.journal import Journal
from experiments.supervisor.protocol import ProtocolError, decode_response, encode
from experiments.supervisor.runtime import group_exists

TERMINAL = {"succeeded", "failed", "unknown", "interrupted"}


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
            "--lines", "2", "--interval", "0.05", "--hold", "1.5",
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

    acknowledged = harness.client.acknowledge(job_id, "output inspected by operator")
    assert acknowledged["quarantined"] is False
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
            "--lines", "2", "--interval", "0.05", "--hold", "1.5",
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

    acknowledged = harness.client.acknowledge(job_id, "output inspected after restart")
    assert acknowledged["quarantined"] is False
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


# -- P1.1 defect 3: acknowledging one job must not release another -------
def test_acknowledging_one_unresolved_job_keeps_another_jobs_reservation(
    harness_factory, worktrees
):
    """Regression: acknowledge popped the workspace key unconditionally, so
    clearing an older unresolved job freed a newer unresolved job's workspace."""
    root = worktrees("w1")
    harness = harness_factory(
        {"stub": {"argv": stub_argv("--lines", "1"), "timeout": 30}},
        {"w1": root},
    )
    logs = harness.state_dir / "logs"
    logs.mkdir(mode=0o700)
    journal = Journal(harness.state_dir)
    journal.register_generation("generation-a", 1, "token-a")
    ids = ["unresolved-old", "unresolved-new"]
    for job_id in ids:
        journal.create(
            job_id=job_id, worker="stub", workspace="w1", root=root,
            prompt=job_id, argv=stub_argv(), log_path=logs / f"{job_id}.log",
            deadline_at=time.time() + 60, generation="generation-a",
        )
    journal.close()
    harness.start()

    for job_id in ids:
        payload = harness.client.result(job_id)
        assert payload["state"] == "unknown"
        assert payload["quarantined"] is True
    with pytest.raises(ProtocolError) as excinfo:
        harness.client.submit("stub", "w1", "blocked by two jobs")
    assert excinfo.value.code == "workspace_busy"

    harness.client.acknowledge(ids[0], "older job inspected")
    with pytest.raises(ProtocolError) as excinfo:
        harness.client.submit("stub", "w1", "blocked by the newer job")
    assert excinfo.value.code == "workspace_busy", "ack released another job's workspace"
    assert ids[1] in excinfo.value.message
    assert harness.client.result(ids[1])["quarantined"] is True

    harness.client.acknowledge(ids[1], "newer job inspected")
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
