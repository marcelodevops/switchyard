"""Tests for opt-in guardian-backed supervisor dispatch."""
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

import pytest

from switchyard.supervisor import ProtocolError, Supervisor, SupervisorClient, load_config
from switchyard.supervisor import execution_evidence, guardian, server as server_module
from switchyard.workspace_lock import WorkspaceLockStore


def _make_state_dir() -> Path:
    path = Path(tempfile.mkdtemp(prefix="sy-gdisp-", dir="/tmp")).resolve()
    os.chmod(path, 0o700)
    return path


def _make_worker_script(path: Path, body: str) -> Path:
    path.write_text(f"#!{sys.executable}\n{body}\n", encoding="utf-8")
    os.chmod(path, 0o755)
    return path


def _write_workers_toml(path: Path, worker_bin: Path, *, kind: str = "codex") -> Path:
    path.write_text(
        "[[workers]]\n"
        'name = "fake-worker"\n'
        f'kind = "{kind}"\n'
        f'bin_path = "{str(worker_bin).replace(chr(92), chr(92) * 2)}"\n'
        'capabilities = ["code"]\n'
        "timeout = 30\n",
        encoding="utf-8",
    )
    return path


def _write_supervisor_toml(
    state_dir: Path,
    workspace: Path,
    workers_cfg: Path,
    *,
    guardian_enabled: bool | None = None,
) -> Path:
    extra = ""
    if guardian_enabled is not None:
        extra = f"guardian_enabled = {'true' if guardian_enabled else 'false'}\n"
    cfg = state_dir / "supervisor.toml"
    cfg.write_text(
        "[supervisor]\n"
        f'state_dir = "{state_dir}"\n'
        f'state_db = "{state_dir / "dispatch.sqlite3"}"\n'
        f'socket = "{state_dir / "supervisor.sock"}"\n'
        f'workers_config = "{workers_cfg}"\n'
        "heartbeat_interval = 0.05\n"
        "max_jobs = 16\n"
        f"{extra}"
        "\n"
        "[workspaces]\n"
        f'w1 = "{workspace}"\n',
        encoding="utf-8",
    )
    return cfg


def _start_supervisor_proc(cfg_path: Path, state_dir: Path) -> tuple[subprocess.Popen, SupervisorClient]:
    proc = subprocess.Popen(
        [sys.executable, "-m", "switchyard.supervisor.server", "run", "--config", str(cfg_path)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    cfg = load_config(cfg_path)
    client = SupervisorClient(cfg.socket_path, state_dir)
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            out, err = proc.communicate(timeout=2)
            raise RuntimeError(f"supervisor exited early ({proc.returncode}): {out}\n{err}")
        try:
            client.ping()
            return proc, client
        except Exception:
            time.sleep(0.02)
    proc.kill()
    proc.wait(timeout=5)
    raise RuntimeError("supervisor did not become ready")


def _stop_proc(proc: subprocess.Popen, client: SupervisorClient) -> None:
    if proc.poll() is None:
        try:
            client.stop(timeout=2.0)
            proc.wait(timeout=5)
        except Exception:
            proc.kill()
            proc.wait(timeout=5)


def test_guardian_enabled_config_defaults_false_and_validates_bool(tmp_path: Path) -> None:
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", tmp_path / "noop.py")
    try:
        default_cfg = load_config(_write_supervisor_toml(state_dir, workspace, workers_cfg))
        assert default_cfg.guardian_enabled is False

        enabled_cfg = load_config(
            _write_supervisor_toml(state_dir, workspace, workers_cfg, guardian_enabled=True)
        )
        assert enabled_cfg.guardian_enabled is True

        bad_cfg = state_dir / "bad.toml"
        bad_cfg.write_text(
            "[supervisor]\n"
            f'state_dir = "{state_dir}"\n'
            'guardian_enabled = "yes"\n'
            "[workspaces]\n"
            f'w1 = "{workspace}"\n',
            encoding="utf-8",
        )
        with pytest.raises(ValueError, match="guardian_enabled"):
            load_config(bad_cfg)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_guardian_expectation_persisted_before_spawn_and_preserves_env_cwd_stdin(
    tmp_path: Path, monkeypatch
) -> None:
    """Expectation is durably written with persisted job_id/tag/generation/argv before guardian spawn."""
    state_dir = _make_state_dir()
    workspace = (tmp_path / "ws").resolve()
    workspace.mkdir()
    (workspace / ".git").mkdir()

    worker_bin = _make_worker_script(
        tmp_path / "codex_stub.py",
        "import json, os, sys\n"
        "prompt = sys.stdin.read()\n"
        "print(json.dumps({'cwd': os.getcwd(), 'tag': os.environ.get('SWITCHYARD_SUPERVISOR_TAG'), "
        "'job_id': os.environ.get('SWITCHYARD_JOB_ID'), 'prompt': prompt}), flush=True)\n"
        "print('stderr-line', file=sys.stderr, flush=True)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin, kind="codex")
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg, guardian_enabled=True)
    sup = Supervisor(load_config(cfg_path))

    seen_expectation_before_spawn: list[dict] = []
    real_spawn = guardian.spawn

    def checking_spawn(config: guardian.Config, **kwargs):
        exp = execution_evidence.read_record(
            execution_evidence.expectation_path(state_dir, config.job_id),
            kind=execution_evidence.EXPECTATION,
        )
        assert exp.ok, f"expectation must be durable before spawn: {exp}"
        seen_expectation_before_spawn.append(exp.payload)
        return real_spawn(config, **kwargs)

    monkeypatch.setattr(server_module.guardian, "spawn", checking_spawn)

    async def scenario() -> None:
        sub = await sup._submit({"worker": "fake-worker", "workspace": "w1", "prompt": "hello stdin"})
        assert sub["state"] == "running"
        job_id = sub["job_id"]
        assert len(seen_expectation_before_spawn) == 1
        exp_payload = seen_expectation_before_spawn[0]

        row = sup.store.get(job_id)
        assert row is not None
        assert exp_payload["job_id"] == job_id
        assert exp_payload["launch_tag"] == row["launch_tag"]
        assert exp_payload["launch_generation"] == row["launch_generation"]
        assert exp_payload["worker_argv_sha256"] == execution_evidence.argv_digest(
            [str(worker_bin), "exec", "--json", "--ephemeral", "--sandbox", "workspace-write",
             "-c", "mcp_servers.switchyard-dispatch.enabled=false", "--cd", str(workspace), "-"]
        )

        waited = await sup._wait({"job_id": job_id, "timeout_seconds": 10.0})
        assert waited["state"] == "succeeded"
        assert waited["verified"] is False
        assert waited["quarantined"] is False
        assert waited["finalized"] is True
        assert "stderr-line" in waited["output"]
        first_line = waited["output"].splitlines()[0]
        observed = json.loads(first_line)
        assert observed["cwd"] == str(workspace)
        assert observed["tag"] == row["launch_tag"]
        assert observed["job_id"] == job_id
        assert observed["prompt"] == "hello stdin"
        assert WorkspaceLockStore().owner(workspace) is None

    try:
        asyncio.run(scenario())
    finally:
        sup.close()
        shutil.rmtree(state_dir, ignore_errors=True)


def test_guardian_refuses_spawn_when_expectation_write_fails(tmp_path: Path, monkeypatch) -> None:
    """If write_expectation fails, guardian is never spawned and workspace stays quarantined."""
    state_dir = _make_state_dir()
    workspace = (tmp_path / "ws").resolve()
    workspace.mkdir()
    (workspace / ".git").mkdir()

    worker_bin = _make_worker_script(tmp_path / "worker.py", "print('never')")
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin, kind="codex")
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg, guardian_enabled=True)
    sup = Supervisor(load_config(cfg_path))

    def failing_expectation(*_args, **_kwargs):
        raise OSError("simulated expectation write failure")

    def forbidden_spawn(*_args, **_kwargs):
        raise AssertionError("guardian.spawn must never be called when expectation write fails")

    monkeypatch.setattr(server_module.execution_evidence, "write_expectation", failing_expectation)
    monkeypatch.setattr(server_module.guardian, "spawn", forbidden_spawn)

    async def scenario() -> None:
        with pytest.raises(ProtocolError) as excinfo:
            await sup._submit({"worker": "fake-worker", "workspace": "w1", "prompt": "fail expectation"})
        assert excinfo.value.code == "evidence_unavailable"
        rows = sup.store.visible()
        assert len(rows) == 1
        job_id = rows[0]["job_id"]
        assert rows[0]["state"] == "unknown"
        assert job_id in sup._holders(workspace)
        assert WorkspaceLockStore().owner(workspace) is not None

    try:
        asyncio.run(scenario())
    finally:
        sup.close()
        shutil.rmtree(state_dir, ignore_errors=True)


def test_guardian_retains_quarantine_when_worker_descendant_closes_output_and_stays_alive(
    tmp_path: Path,
) -> None:
    """If worker exits 0 with a surviving descendant that closed output, retain quarantine."""
    state_dir = _make_state_dir()
    workspace = (tmp_path / "ws").resolve()
    workspace.mkdir()
    (workspace / ".git").mkdir()

    descendant_pid_file = tmp_path / "descendant.pid"
    worker_bin = _make_worker_script(
        tmp_path / "agy_descendant.py",
        "import json, pathlib, subprocess, sys\n"
        f"pid_file = pathlib.Path({repr(str(descendant_pid_file))})\n"
        "child = subprocess.Popen(\n"
        "    [sys.executable, '-c', 'import time; time.sleep(30)'],\n"
        "    stdin=subprocess.DEVNULL,\n"
        "    stdout=subprocess.DEVNULL,\n"
        "    stderr=subprocess.DEVNULL,\n"
        ")\n"
        "pid_file.write_text(str(child.pid), encoding='utf-8')\n"
        "print(json.dumps({'response': 'worker-exited-0'}), flush=True)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin, kind="agy")
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg, guardian_enabled=True)

    descendant_pid: int | None = None
    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            sub = client.submit("fake-worker", "w1", "spawn surviving descendant")
            job_id = sub["job_id"]

            res = client.wait(job_id, timeout_seconds=10.0)
            descendant_pid = int(descendant_pid_file.read_text(encoding="utf-8").strip())
            assert res["state"] == "orphaned"
            assert res["verified"] is False
            assert res["quarantined"] is True
            assert WorkspaceLockStore().owner(workspace) is not None

            with pytest.raises(Exception) as exc_busy:
                client.submit("fake-worker", "w1", "competing submission")
            assert "workspace_busy" in str(exc_busy.value) or getattr(exc_busy.value, "code", None) == "workspace_busy"
        finally:
            _stop_proc(proc, client)
    finally:
        if descendant_pid is not None:
            try:
                os.kill(descendant_pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        shutil.rmtree(state_dir, ignore_errors=True)


def test_guardian_completes_after_short_lived_worker_descendant_drains(
    tmp_path: Path,
) -> None:
    """A guardian-backed job succeeds when a helper child drains within the grace."""
    state_dir = _make_state_dir()
    workspace = (tmp_path / "ws").resolve()
    workspace.mkdir()
    (workspace / ".git").mkdir()

    worker_bin = _make_worker_script(
        tmp_path / "agy_short_child.py",
        "import json, subprocess, sys\n"
        "subprocess.Popen(\n"
        "    [sys.executable, '-c', 'import time; time.sleep(0.3)'],\n"
        "    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,\n"
        ")\n"
        "print(json.dumps({'response': 'guardian-descendant-drained'}), flush=True)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin, kind="agy")
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg, guardian_enabled=True)

    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            sub = client.submit("fake-worker", "w1", "spawn short-lived helper")
            res = client.wait(sub["job_id"], timeout_seconds=10.0)
            assert res["state"] == "succeeded"
            assert res["verified"] is False
            assert res["quarantined"] is False
            assert res["finalized"] is True
            assert "guardian-descendant-drained" in res["output"]
            assert execution_evidence.inspect(state_dir, sub["job_id"]).outcome == "succeeded"
            assert WorkspaceLockStore().owner(workspace) is None
        finally:
            _stop_proc(proc, client)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_guardian_opt_in_end_to_end_completion_via_real_supervisor(tmp_path: Path) -> None:
    """Opt-in guardian_enabled = true completes end-to-end through real Supervisor UDS server."""
    state_dir = _make_state_dir()
    workspace = (tmp_path / "ws").resolve()
    workspace.mkdir()
    (workspace / ".git").mkdir()

    worker_bin = _make_worker_script(
        tmp_path / "agy_stub.py",
        "import json, sys\n"
        "print(json.dumps({'response': 'guardian-e2e-ok'}), flush=True)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin, kind="agy")
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg, guardian_enabled=True)

    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            sub = client.submit("fake-worker", "w1", "run via guardian")
            assert sub["state"] == "running"
            assert "guardian_pid" in sub
            job_id = sub["job_id"]

            res = client.wait(job_id, timeout_seconds=10.0)
            assert res["state"] == "succeeded"
            assert res["verified"] is False
            assert res["quarantined"] is False
            assert res["finalized"] is True
            assert "guardian-e2e-ok" in res["output"]
            assert execution_evidence.inspect(state_dir, job_id).outcome == "succeeded"
            assert WorkspaceLockStore().owner(workspace) is None
        finally:
            _stop_proc(proc, client)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_guardian_exit_and_collector_eof_alone_do_not_establish_success(
    tmp_path: Path, monkeypatch
) -> None:
    """Insufficient execution evidence keeps unknown state and quarantine despite exit 0 + EOF."""
    state_dir = _make_state_dir()
    workspace = (tmp_path / "ws").resolve()
    workspace.mkdir()
    (workspace / ".git").mkdir()

    worker_bin = _make_worker_script(
        tmp_path / "agy_stub.py",
        "import json\nprint(json.dumps({'response': 'done'}), flush=True)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin, kind="agy")
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg, guardian_enabled=True)
    sup = Supervisor(load_config(cfg_path))

    def insufficient_evidence(_state_dir: Path, job_id: str) -> execution_evidence.Evidence:
        return execution_evidence.Evidence(
            job_id=job_id,
            expectation=execution_evidence.Record(execution_evidence.EXPECTATION, execution_evidence.OK, "ok"),
            records={},
            outcome=execution_evidence.UNKNOWN,
            detail="missing exit record",
        )

    monkeypatch.setattr(server_module.execution_evidence, "inspect", insufficient_evidence)

    async def scenario() -> None:
        sub = await sup._submit({"worker": "fake-worker", "workspace": "w1", "prompt": "insufficient ev"})
        job_id = sub["job_id"]
        waited = await sup._wait({"job_id": job_id, "timeout_seconds": 10.0})
        assert waited["state"] == "unknown"
        assert waited["verified"] is False
        assert waited["quarantined"] is True
        assert waited["finalized"] is True
        assert job_id in sup._holders(workspace)
        assert WorkspaceLockStore().owner(workspace) is not None

    try:
        asyncio.run(scenario())
    finally:
        sup.close()
        shutil.rmtree(state_dir, ignore_errors=True)


def test_guardian_retains_quarantine_when_worker_descendant_closes_output_and_stays_alive(
    tmp_path: Path,
) -> None:
    """If worker exits 0 with a surviving descendant that closed output, retain quarantine."""
    state_dir = _make_state_dir()
    workspace = (tmp_path / "ws").resolve()
    workspace.mkdir()
    (workspace / ".git").mkdir()

    descendant_pid_file = tmp_path / "descendant.pid"
    worker_bin = _make_worker_script(
        tmp_path / "agy_descendant.py",
        "import json, pathlib, subprocess, sys\n"
        f"pid_file = pathlib.Path({repr(str(descendant_pid_file))})\n"
        "child = subprocess.Popen(\n"
        "    [sys.executable, '-c', 'import time; time.sleep(30)'],\n"
        "    stdin=subprocess.DEVNULL,\n"
        "    stdout=subprocess.DEVNULL,\n"
        "    stderr=subprocess.DEVNULL,\n"
        ")\n"
        "pid_file.write_text(str(child.pid), encoding='utf-8')\n"
        "print(json.dumps({'response': 'worker-exited-0'}), flush=True)\n",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin, kind="agy")
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg, guardian_enabled=True)

    descendant_pid: int | None = None
    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        try:
            sub = client.submit("fake-worker", "w1", "spawn surviving descendant")
            job_id = sub["job_id"]

            res = client.wait(job_id, timeout_seconds=10.0)
            descendant_pid = int(descendant_pid_file.read_text(encoding="utf-8").strip())
            assert res["state"] == "orphaned"
            assert res["verified"] is False
            assert res["quarantined"] is True
            assert WorkspaceLockStore().owner(workspace) is not None

            with pytest.raises(Exception) as exc_busy:
                client.submit("fake-worker", "w1", "competing submission")
            assert "workspace_busy" in str(exc_busy.value) or getattr(exc_busy.value, "code", None) == "workspace_busy"
        finally:
            _stop_proc(proc, client)
    finally:
        if descendant_pid is not None:
            try:
                os.kill(descendant_pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        shutil.rmtree(state_dir, ignore_errors=True)


def test_guardian_dispatch_enforces_configured_worker_deadline(tmp_path: Path) -> None:
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    (workspace / ".git").mkdir()
    worker_bin = _make_worker_script(
        tmp_path / "stub.py",
        "import time\nprint('started', flush=True)\ntime.sleep(15)",
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin, kind="agy")
    workers_cfg.write_text(workers_cfg.read_text().replace("timeout = 30", "timeout = 1"))
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg, guardian_enabled=True)
    proc = client = None
    try:
        proc, client = _start_supervisor_proc(cfg_path, state_dir)
        job_id = client.submit("fake-worker", "w1", "deadline test")["job_id"]
        result = client.wait(job_id, timeout_seconds=8)
        assert result["state"] == "unknown"
        assert result["quarantined"] is True
        assert result["finalized"] is True
        assert "deadline exceeded" in result["history"][-1]["reason"]
        exit_record = execution_evidence.read_record(
            execution_evidence.record_path(state_dir, job_id, execution_evidence.EXIT),
            kind=execution_evidence.EXIT,
        )
        assert exit_record.ok
        assert exit_record.payload["execution_timed_out"] is True
        assert exit_record.payload["termination"]["signal"] == signal.SIGKILL
    finally:
        if proc is not None and client is not None:
            _stop_proc(proc, client)
        shutil.rmtree(state_dir, ignore_errors=True)
