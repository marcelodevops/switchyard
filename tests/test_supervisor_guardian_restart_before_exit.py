"""Acceptance test: a supervisor restarted before its guardian worker exits.

This adapts the MCP crash scenario from
``test_supervisor_guardian_recovery_mcp.py`` to the other ordering of events.
There, the worker finishes while the supervisor is down and the restarted
supervisor finds a resolved outcome in the guardian evidence.  Here the
supervisor restarts while the worker is still gated:

1. submit a gated job with an idempotency key;
2. wait for the worker's start marker and the guardian's durable launch record;
3. ``SIGKILL`` the supervisor and reap it;
4. restart the supervisor on the same state directory while the gate is still
   closed, so startup recovery sees a pending guardian job;
5. over MCP, the original job must still be unresolved and quarantined;
6. release the gate, so the worker writes output and exits ``7``;
7. without another restart, MCP must eventually report ``failed`` with exit
   code ``7``, finalized output, and ``verified=false``;
8. resubmitting with the same idempotency key must return the original job id
   and the worker's launch log must still hold exactly one entry.

Everything is real: a supervisor with ``[supervisor] guardian_enabled = true``,
its guardian, a collector, a stub worker, and a real MCP server over stdio.
"""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time

from mcp import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client

from switchyard.supervisor import SupervisorClient
from switchyard.supervisor import execution_evidence as evidence
from switchyard.supervisor import identity

#: The stub's exit code.  Nonzero and distinctive, so a confirmed exit cannot be
#: mistaken for a success or for any incidental termination.
WORKER_EXIT_CODE = 7

#: Stable across both submissions, so the second one is a replay by construction.
IDEMPOTENCY_KEY = "guardian-restart-before-exit"

SRC = Path(__file__).resolve().parents[1] / "src"


def _make_state_dir() -> Path:
    return Path(tempfile.mkdtemp(prefix="sy-guardian-restart-", dir="/tmp")).resolve()


def _write_worker(
    path: Path, *, started: Path, gate: Path, launches: Path
) -> Path:
    """A stub worker that proves it started, waits, then fails after restart."""
    path.write_text(
        f"#!{sys.executable}\n"
        "import os\n"
        "import pathlib\n"
        "import sys\n"
        "import time\n"
        f"with pathlib.Path({str(launches)!r}).open('a') as log:\n"
        "    log.write(f'{os.getpid()}\\n')\n"
        f"pathlib.Path({str(started)!r}).write_text(str(os.getpid()))\n"
        "sys.stdout.write('before-kill\\n')\n"
        "sys.stdout.flush()\n"
        f"gate = pathlib.Path({str(gate)!r})\n"
        "deadline = time.monotonic() + 60.0\n"
        "while not gate.exists() and time.monotonic() < deadline:\n"
        "    time.sleep(0.02)\n"
        "sys.stdout.write('during-downtime\\n')\n"
        "sys.stdout.flush()\n"
        "sys.stderr.write('downtime-stderr\\n')\n"
        "sys.stderr.flush()\n"
        f"raise SystemExit({WORKER_EXIT_CODE})\n",
        encoding="utf-8",
    )
    os.chmod(path, 0o755)
    return path


def _write_workers_toml(path: Path, bin_path: Path) -> Path:
    path.write_text(
        "\n".join([
            "[[workers]]",
            'name = "fake-agy"',
            'kind = "agy"',
            'capabilities = ["code"]',
            f"bin_path = {json.dumps(str(bin_path))}",
            "timeout = 30",
        ]) + "\n",
        encoding="utf-8",
    )
    return path


def _write_supervisor_toml(
    state_dir: Path, workspace: Path, workers_cfg: Path
) -> Path:
    lines = [
        "[supervisor]",
        f"state_dir = {json.dumps(str(state_dir))}",
        f"state_db = {json.dumps(str(state_dir / 'dispatch.sqlite3'))}",
        f"socket = {json.dumps(str(state_dir / 'supervisor.sock'))}",
        f"workers_config = {json.dumps(str(workers_cfg))}",
        "guardian_enabled = true",
        "heartbeat_interval = 0.05",
        "[workspaces]",
        f"w1 = {json.dumps(str(workspace))}",
    ]
    cfg = state_dir / "supervisor.toml"
    cfg.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return cfg


def _start_supervisor(
    cfg_path: Path, state_dir: Path
) -> tuple[subprocess.Popen, SupervisorClient]:
    log_path = state_dir / "supervisor-test.log"
    with log_path.open("ab") as log_file:
        proc = subprocess.Popen(
            [
                sys.executable, "-m", "switchyard.supervisor.server",
                "run", "--config", str(cfg_path),
            ],
            stdout=log_file,
            stderr=log_file,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
            env={**os.environ, "PYTHONPATH": str(SRC)},
        )
    client = SupervisorClient(state_dir / "supervisor.sock", state_dir)
    deadline = time.monotonic() + 15.0
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            try:
                log = log_path.read_text(encoding="utf-8")
            except OSError:
                log = ""
            raise AssertionError(
                f"supervisor exited early ({proc.returncode}): {log}"
            )
        try:
            client.ping(timeout=1.0)
            return proc, client
        except Exception:
            time.sleep(0.05)
    _stop_supervisor(proc, client)
    raise AssertionError("supervisor did not become ready")


def _stop_supervisor(
    proc: subprocess.Popen, client: SupervisorClient | None
) -> None:
    if proc.poll() is not None:
        return
    if client is not None:
        try:
            client.stop(timeout=2.0)
            proc.wait(timeout=5)
            return
        except Exception:
            pass
    proc.kill()
    proc.wait(timeout=5)


def _kill_identity(pid, token: str | None) -> None:
    """SIGKILL a process this test started, but only while it is still that process."""
    if not isinstance(pid, int) or pid <= 0 or not token:
        return
    if identity.start_token(pid) != token:
        return
    try:
        os.kill(pid, signal.SIGKILL)
    except OSError:
        pass


def _mcp_params(socket_path: Path, state_dir: Path) -> StdioServerParameters:
    return StdioServerParameters(
        command=sys.executable,
        args=[
            "-m", "switchyard.supervisor_mcp",
            "--supervisor-socket", str(socket_path),
            "--supervisor-state-dir", str(state_dir),
        ],
        env={**os.environ, "PYTHONPATH": str(SRC)},
    )


def _payload(result) -> dict:
    assert not result.is_error, f"unexpected MCP tool error: {result.content}"
    return json.loads(result.content[0].text)


def _await_guardian_evidence(
    state_dir: Path, job_id: str, *, timeout: float = 30.0
) -> None:
    """Wait until the guardian has recorded the worker's confirmed exit."""
    deadline = time.monotonic() + timeout
    while True:
        observed = evidence.inspect(state_dir, job_id)
        if observed.resolved and observed.execution_confirmed:
            return
        if time.monotonic() >= deadline:
            raise AssertionError(
                f"the guardian did not record a confirmed outcome "
                f"({observed.outcome}: {observed.detail})"
            )
        time.sleep(0.05)


async def test_restarted_supervisor_resolves_gated_guardian_job_without_another_restart(
    tmp_path: Path,
) -> None:
    """Restart while the worker is gated, then let it exit 7 and ask MCP."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    (workspace / ".git").mkdir(parents=True)
    started = tmp_path / "worker.started"
    gate = tmp_path / "worker.gate"
    launches = tmp_path / "worker.launches"

    worker_bin = _write_worker(
        tmp_path / "worker_restart_before_exit.py",
        started=started, gate=gate, launches=launches,
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    supervisor: subprocess.Popen | None = None
    client: SupervisorClient | None = None
    job_id: str | None = None
    collector_owned: tuple[int | None, str | None] = (None, None)
    guardian_owned: tuple[int | None, str | None] = (None, None)
    try:
        supervisor, client = _start_supervisor(cfg_path, state_dir)
        submitted = client.submit(
            "fake-agy", "w1", "restart before exit",
            idempotency_key=IDEMPOTENCY_KEY,
        )
        job_id = submitted["job_id"]
        collector_pid = submitted.get("collector_pid")
        if isinstance(collector_pid, int) and collector_pid > 0:
            collector_owned = (collector_pid, identity.start_token(collector_pid))

        # Both facts must hold before the crash proves anything: the worker says
        # it started, and the guardian durably claims ownership of its launch.
        deadline = time.monotonic() + 15.0
        while not started.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert started.exists(), "the stub worker never started"
        launch = evidence.read_record(
            evidence.record_path(state_dir, job_id, evidence.LAUNCH),
            kind=evidence.LAUNCH,
        )
        assert launch.ok, f"the guardian did not publish a launch record: {launch.detail}"
        guardian = (launch.payload or {}).get("guardian") or {}
        guardian_owned = (guardian.get("pid"), guardian.get("start_token"))

        supervisor.send_signal(signal.SIGKILL)
        assert supervisor.wait(timeout=5) == -signal.SIGKILL
        supervisor = None
        client = None

        # Restart while the worker is still gated.  Startup journal recovery now
        # sees the guardian job as pending; it must stay unresolved and hold the
        # workspace quarantine while the worker is still running.
        supervisor, client = _start_supervisor(cfg_path, state_dir)

        async with stdio_client(
            _mcp_params(state_dir / "supervisor.sock", state_dir)
        ) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()

                before = _payload(
                    await session.call_tool("dispatch_result", {"job_id": job_id})
                )
                assert not gate.exists(), "the gate was released too early"
                assert before["job_id"] == job_id, before
                assert before["state"] == "unknown", before
                assert before["quarantined"] is True, before
                assert before["verified"] is False, before

                # Let the gated worker finish while the restarted supervisor is up.
                gate.write_text("go", encoding="utf-8")
                _await_guardian_evidence(state_dir, job_id)

                # Without another restart, the live supervisor must observe the
                # guardian's outcome and report it through MCP.
                result: dict = {}
                deadline = time.monotonic() + 30.0
                while True:
                    result = _payload(
                        await session.call_tool("dispatch_result", {"job_id": job_id})
                    )
                    if result["state"] == "failed":
                        break
                    if time.monotonic() >= deadline:
                        break
                    await asyncio.sleep(0.05)

                # Same idempotency key: the original job, and no new launch.
                replay = _payload(
                    await session.call_tool(
                        "dispatch_submit",
                        {
                            "worker": "fake-agy",
                            "workspace": "w1",
                            "prompt": "restart before exit",
                            "idempotency_key": IDEMPOTENCY_KEY,
                        },
                    )
                )
                assert replay["job_id"] == job_id, replay
                assert replay["created"] is False, replay
                assert replay["replayed"] is True, replay

        launches_seen = launches.read_text(encoding="utf-8").split()
        assert len(launches_seen) == 1, (
            f"the guardian launched the worker {len(launches_seen)} times"
        )

        assert result["job_id"] == job_id, result
        last_reason = (result.get("history") or [{}])[-1].get("reason")
        collector_status = (result.get("collector") or {}).get("state")
        assert result["state"] == "failed", (
            f"MCP still reports state={result.get('state')!r}, "
            f"quarantined={result.get('quarantined')!r}, "
            f"collector_status={collector_status!r}, "
            f"journal_reason={last_reason!r} "
            f"for the job after the worker exited, without another restart: {result}"
        )
        assert result["execution_evidence"]["exit_code"] == WORKER_EXIT_CODE, result
        assert result["verified"] is False, result
        assert result["finalized"] is True, result
        assert result["output_incomplete"] is False, result
        assert result["output"] == (
            "before-kill\nduring-downtime\ndowntime-stderr\n"
        ), result
    finally:
        # Release the worker even when an assertion fired before the gate, then
        # take down the processes this test owns in dependency order.  Every
        # kill is identity-checked, so a reused pid is never signalled.
        try:
            gate.write_text("release", encoding="utf-8")
        except OSError:
            pass
        if supervisor is not None:
            _stop_supervisor(supervisor, client)
        worker_owned: tuple[int | None, str | None] = (None, None)
        if job_id is not None:
            exec_record = evidence.read_record(
                evidence.record_path(state_dir, job_id, evidence.EXEC),
                kind=evidence.EXEC,
            )
            if exec_record.ok:
                worker = (exec_record.payload or {}).get("worker") or {}
                worker_owned = (worker.get("pid"), worker.get("start_token"))
        for pid, token in (worker_owned, guardian_owned, collector_owned):
            _kill_identity(pid, token)
        shutil.rmtree(state_dir, ignore_errors=True)
