"""Tests for reusable local supervisor setup, readiness, and CLI lifecycle."""
from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
import time

import pytest

from switchyard.supervisor import (
    LocalSupervisorSession,
    SupervisorUnavailable,
    load_config,
    write_local_configs,
)
from switchyard.supervisor.local import (
    load_parallel_spec,
    main as local_main,
    parse_workspace_arg,
    run_parallel_tasks,
)


def _make_state_dir() -> Path:
    path = Path(tempfile.mkdtemp(prefix="sy-loc-", dir="/tmp")).resolve()
    os.chmod(path, 0o700)
    return path


def _make_git_ws(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    (path / ".git").mkdir()
    return path.resolve()


def test_write_local_configs_creates_private_state_and_guardian_defaults(tmp_path: Path) -> None:
    state_dir = _make_state_dir()
    ws = _make_git_ws(tmp_path / "repo")
    try:
        cfg_path, workers_path = write_local_configs(state_dir, {"repo": ws})
        assert cfg_path == state_dir / "supervisor.toml"
        assert workers_path == state_dir / "workers.toml"
        assert (os.stat(state_dir).st_mode & 0o777) == 0o700

        cfg = load_config(cfg_path)
        assert cfg.guardian_enabled is True
        assert cfg.workspaces == {"repo": ws}
        assert cfg.workers_config == workers_path
        workers_text = workers_path.read_text(encoding="utf-8")
        assert 'name = "agy"' in workers_text
        assert 'kind = "agy"' in workers_text
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_parse_workspace_arg_rejects_invalid_and_non_git(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        parse_workspace_arg("missing-equals")
    non_git = tmp_path / "plain"
    non_git.mkdir()
    with pytest.raises(ValueError):
        parse_workspace_arg(f"plain={non_git}")
    ws = _make_git_ws(tmp_path / "gitws")
    alias, resolved = parse_workspace_arg(f"w1={ws}")
    assert alias == "w1"
    assert resolved == ws


def test_local_supervisor_session_starts_waits_and_stops_cleanly(tmp_path: Path) -> None:
    state_dir = _make_state_dir()
    ws = _make_git_ws(tmp_path / "repo")
    env = os.environ.copy()
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[1] / "src")
    try:
        with LocalSupervisorSession(
            {"repo": ws},
            state_dir=state_dir,
            heartbeat_interval=0.05,
        ) as session:
            client = session.client
            assert client is not None
            ping = client.ping()
            assert ping["journal_healthy"] is True
            assert isinstance(ping["supervisor_pid"], int)
            targets = client.targets()
            assert targets["workspaces"] == ["repo"]
            assert any(w["name"] == "agy" for w in targets["workers"])
            mcp_cmd = session.mcp_command()
            assert "--supervisor-socket" in mcp_cmd
            assert str(session.socket_path) in mcp_cmd
            assert (state_dir / "supervisor.stdout.log").exists()
            assert (state_dir / "supervisor.stderr.log").exists()
        with pytest.raises(SupervisorUnavailable):
            client.ping()
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_local_cli_up_status_stop_and_run(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    state_dir = _make_state_dir()
    ws = _make_git_ws(tmp_path / "repo")
    try:
        assert local_main(
            [
                "up",
                "--state-dir",
                str(state_dir),
                "--workspace",
                f"repo={ws}",
                "--heartbeat-interval",
                "0.05",
            ]
        ) == 0
        up_out = json.loads(capsys.readouterr().out)
        assert up_out["state_dir"] == str(state_dir)
        assert Path(up_out["socket_path"]).exists()

        assert local_main(["status", "--state-dir", str(state_dir)]) == 0
        st_out = json.loads(capsys.readouterr().out)
        assert st_out["ping"]["journal_healthy"] is True

        assert local_main(["stop", "--state-dir", str(state_dir)]) == 0
        stop_out = json.loads(capsys.readouterr().out)
        assert stop_out["stopping"] is True

        # Wait briefly for background process to unlink socket and exit cleanly.
        state_dir2 = _make_state_dir()
        try:
            rc = local_main(
                [
                    "run",
                    "--state-dir",
                    str(state_dir2),
                    "--workspace",
                    f"repo={ws}",
                    "--heartbeat-interval",
                    "0.05",
                    "--",
                    sys.executable,
                    "-c",
                    "import os; assert os.environ['SWITCHYARD_SUPERVISOR_SOCKET'].endswith('supervisor.sock')",
                ]
            )
            assert rc == 0
        finally:
            shutil.rmtree(state_dir2, ignore_errors=True)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_up_and_run_reject_occupied_state_dir_without_modifying_configs_or_stopping_existing(
    tmp_path: Path,
) -> None:
    state_dir = _make_state_dir()
    ws_a = _make_git_ws(tmp_path / "repo_a")
    ws_b = _make_git_ws(tmp_path / "repo_b")
    try:
        with LocalSupervisorSession(
            {"repo_a": ws_a},
            state_dir=state_dir,
            heartbeat_interval=0.05,
        ) as session_a:
            assert session_a.client is not None
            ping_before = session_a.client.ping()
            sup_toml_before = (state_dir / "supervisor.toml").read_bytes()
            workers_toml_before = (state_dir / "workers.toml").read_bytes()

            with pytest.raises(RuntimeError, match="occupied"):
                local_main(
                    [
                        "up",
                        "--state-dir",
                        str(state_dir),
                        "--workspace",
                        f"repo_b={ws_b}",
                    ]
                )

            with pytest.raises(RuntimeError, match="occupied"):
                local_main(
                    [
                        "run",
                        "--state-dir",
                        str(state_dir),
                        "--workspace",
                        f"repo_b={ws_b}",
                        "--",
                        sys.executable,
                        "-c",
                        "pass",
                    ]
                )

            newcomer = LocalSupervisorSession(
                {"repo_b": ws_b},
                state_dir=state_dir,
                heartbeat_interval=0.05,
            )
            with pytest.raises(RuntimeError, match="occupied"):
                newcomer.start()
            newcomer.stop()

            ping_after = session_a.client.ping()
            assert ping_after["supervisor_pid"] == ping_before["supervisor_pid"]
            assert ping_after["supervisor_generation"] == ping_before["supervisor_generation"]
            assert (state_dir / "supervisor.toml").read_bytes() == sup_toml_before
            assert (state_dir / "workers.toml").read_bytes() == workers_toml_before
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_concurrent_launchers_on_same_state_dir_are_serialized(tmp_path: Path) -> None:
    state_dir = _make_state_dir()
    ws_a = _make_git_ws(tmp_path / "repo_a")
    ws_b = _make_git_ws(tmp_path / "repo_b")
    barrier = threading.Barrier(2)
    results: list[tuple[str, LocalSupervisorSession | None, BaseException | None]] = []
    lock = threading.Lock()

    def _launch(name: str, workspaces: dict[str, Path]) -> None:
        session = LocalSupervisorSession(workspaces, state_dir=state_dir, heartbeat_interval=0.05)
        barrier.wait(timeout=5.0)
        try:
            session.start()
            with lock:
                results.append((name, session, None))
        except BaseException as exc:
            session.stop()
            with lock:
                results.append((name, None, exc))

    t1 = threading.Thread(target=_launch, args=("a", {"repo_a": ws_a}))
    t2 = threading.Thread(target=_launch, args=("b", {"repo_b": ws_b}))
    try:
        t1.start()
        t2.start()
        t1.join(timeout=15.0)
        t2.join(timeout=15.0)
        winners = [r for r in results if r[1] is not None]
        losers = [r for r in results if r[2] is not None]
        assert len(winners) == 1
        assert len(losers) == 1
        winner_session = winners[0][1]
        assert winner_session is not None
        assert winner_session.client is not None
        assert winner_session.client.ping()["journal_healthy"] is True
        winner_session.stop()
    finally:
        for _, sess, _ in results:
            if sess is not None:
                sess.stop()
        shutil.rmtree(state_dir, ignore_errors=True)


def test_helper_and_direct_server_run_coordinate_lock_across_config_write(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Direct ``server run`` cannot claim state_dir between helper lock check and config write."""
    from switchyard.supervisor import local as local_mod

    state_dir = _make_state_dir()
    ws_a = _make_git_ws(tmp_path / "repo_a")
    ws_b = _make_git_ws(tmp_path / "repo_b")
    try:
        cfg_a, _ = write_local_configs(state_dir, {"repo_a": ws_a}, heartbeat_interval=0.05)

        entered = threading.Event()
        proceed = threading.Event()
        real_write = local_mod.write_local_configs

        def _paused_write(*args, **kwargs):
            entered.set()
            assert proceed.wait(timeout=10.0)
            return real_write(*args, **kwargs)

        monkeypatch.setattr(local_mod, "write_local_configs", _paused_write)

        helper_result: list[tuple[LocalSupervisorSession | None, BaseException | None]] = []

        def _run_helper() -> None:
            sess = LocalSupervisorSession({"repo_b": ws_b}, state_dir=state_dir, heartbeat_interval=0.05)
            try:
                sess.start()
                helper_result.append((sess, None))
            except BaseException as exc:
                sess.stop()
                helper_result.append((None, exc))

        t = threading.Thread(target=_run_helper)
        t.start()
        try:
            assert entered.wait(timeout=5.0)
            # Helper holds supervisor.lock; a direct `server run` must fail closed.
            direct_proc = subprocess.Popen(
                [sys.executable, "-m", "switchyard.supervisor.server", "run", "--config", str(cfg_a)],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            _, direct_err = direct_proc.communicate(timeout=5.0)
            assert direct_proc.returncode != 0
            assert "another supervisor owns this state directory" in direct_err

            proceed.set()
            t.join(timeout=10.0)
            assert len(helper_result) == 1
            sess, err = helper_result[0]
            assert err is None
            assert sess is not None
            assert sess.client is not None
            assert sess.client.ping()["journal_healthy"] is True
            expected_sup_toml = (state_dir / "supervisor.toml").read_bytes()
            expected_workers_toml = (state_dir / "workers.toml").read_bytes()
            assert str(ws_b) in expected_sup_toml.decode("utf-8")
            assert (state_dir / "supervisor.toml").read_bytes() == expected_sup_toml
            assert (state_dir / "workers.toml").read_bytes() == expected_workers_toml
            sess.stop()
        finally:
            proceed.set()
            t.join(timeout=5.0)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


class _FakeParallelClient:
    def __init__(self, states_by_job: dict[str, list[str]]):
        self.states_by_job = states_by_job
        self.submits: list[dict] = []
        self.polls: list[str] = []
        self._index = {job_id: 0 for job_id in states_by_job}

    def submit(self, worker, workspace, prompt, *, idempotency_key=None):
        job_id = f"job-{len(self.submits) + 1}"
        self.submits.append(
            {
                "worker": worker,
                "workspace": workspace,
                "prompt": prompt,
                "idempotency_key": idempotency_key,
                "job_id": job_id,
            }
        )
        return {"job_id": job_id, "state": "queued", "created": True, "replayed": False}

    def list(self):
        jobs = []
        for job_id, states in self.states_by_job.items():
            idx = self._index[job_id]
            state = states[min(idx, len(states) - 1)]
            jobs.append({"job_id": job_id, "state": state})
        return {"jobs": jobs}

    def result(self, job_id):
        self.polls.append(job_id)
        states = self.states_by_job[job_id]
        state = states[min(self._index[job_id], len(states) - 1)]
        self._index[job_id] += 1
        return {"job_id": job_id, "state": state}


def test_run_parallel_tasks_submits_all_polls_all_and_reports_overlap() -> None:
    client = _FakeParallelClient(
        {
            "job-1": ["running", "running", "succeeded"],
            "job-2": ["running", "succeeded"],
        }
    )
    tasks = [
        {
            "name": "a",
            "worker": "codex",
            "workspace": "wt-a",
            "prompt": "task a",
            "idempotency_key": "key-a",
        },
        {"name": "b", "worker": "codex", "workspace": "wt-b", "prompt": "task b"},
    ]
    report = run_parallel_tasks(client, tasks, poll_interval=0.005, timeout=5.0)
    assert report["verdict"] == "PASS"
    assert report["overlapped"] is True
    assert report["overlapping_tasks"] == [["a", "b"]]
    assert [record["state"] for record in report["tasks"]] == ["succeeded", "succeeded"]
    assert [submit["idempotency_key"] for submit in client.submits] == ["key-a", None]
    assert set(client.polls) == {"job-1", "job-2"}
    assert any(event["event"] == "finished" for event in report["timeline"])


def test_run_parallel_tasks_times_out_and_validates_spec(tmp_path: Path) -> None:
    client = _FakeParallelClient({"job-1": ["running"]})
    report = run_parallel_tasks(
        client,
        [{"worker": "w", "workspace": "ws", "prompt": "p"}],
        poll_interval=0.005,
        timeout=0.02,
    )
    assert report["verdict"] == "FAIL"
    assert report["tasks"][0]["timed_out"] is True
    assert report["tasks"][0]["timeout"] is True
    assert report["tasks"][0]["poll_timed_out"] is True
    assert report["tasks"][0]["poll_timeout"] is True
    assert report["tasks"][0]["job_id"] == "job-1"
    assert report["tasks"][0]["last_observed_state"] == "running"
    assert report["tasks"][0]["state"] == "running"
    assert "timed out" in report["tasks"][0]["error"]

    with pytest.raises(ValueError):
        run_parallel_tasks(client, [])
    with pytest.raises(ValueError):
        run_parallel_tasks(client, [{"worker": "w", "workspace": "ws"}])
    with pytest.raises(ValueError):
        run_parallel_tasks(
            client,
            [
                {"name": "x", "worker": "w", "workspace": "ws", "prompt": "p"},
                {"name": "x", "worker": "w", "workspace": "ws", "prompt": "q"},
            ],
        )

    spec_path = tmp_path / "tasks.json"
    spec_path.write_text(
        json.dumps({"tasks": [{"worker": "w", "workspace": "ws", "prompt": "p"}]}),
        encoding="utf-8",
    )
    assert len(load_parallel_spec(spec_path)) == 1


def test_run_parallel_tasks_does_not_report_overlap_for_duplicate_job_ids() -> None:
    class _ReplayClient:
        def __init__(self) -> None:
            self.submits: list[dict] = []
            self.polls: list[str] = []
            self._states = ["running", "running", "succeeded"]
            self._index = 0

        def submit(self, worker, workspace, prompt, *, idempotency_key=None):
            self.submits.append(
                {
                    "worker": worker,
                    "workspace": workspace,
                    "prompt": prompt,
                    "idempotency_key": idempotency_key,
                }
            )
            return {"job_id": "job-1", "state": "queued", "created": False, "replayed": True}

        def list(self):
            state = self._states[min(self._index, len(self._states) - 1)]
            return {"jobs": [{"job_id": "job-1", "state": state}]}

        def result(self, job_id: str):
            self.polls.append(job_id)
            state = self._states[min(self._index, len(self._states) - 1)]
            self._index += 1
            return {"job_id": job_id, "state": state}

    client = _ReplayClient()
    tasks = [
        {"name": "a", "worker": "codex", "workspace": "wt-a", "prompt": "task a"},
        {"name": "b", "worker": "codex", "workspace": "wt-b", "prompt": "task b"},
    ]
    report = run_parallel_tasks(client, tasks, poll_interval=0.005, timeout=5.0)
    assert report["verdict"] == "PASS"
    assert report["overlapped"] is False
    assert report["overlapping_tasks"] == []
    assert len({record["job_id"] for record in report["tasks"]}) == 1


def test_run_parallel_tasks_does_not_report_overlap_for_sequential_jobs() -> None:
    client = _FakeParallelClient(
        {
            "job-1": ["running", "succeeded"],
            "job-2": ["queued", "running", "succeeded"],
        }
    )
    tasks = [
        {"name": "a", "worker": "codex", "workspace": "wt-a", "prompt": "task a"},
        {"name": "b", "worker": "codex", "workspace": "wt-b", "prompt": "task b"},
    ]
    report = run_parallel_tasks(client, tasks, poll_interval=0.005, timeout=5.0)
    assert report["verdict"] == "PASS"
    assert report["overlapped"] is False
    assert report["overlapping_tasks"] == []


def test_run_parallel_tasks_does_not_report_overlap_from_separate_result_calls() -> None:
    class _SeparateRunningClient:
        def __init__(self) -> None:
            self.submits: list[dict] = []
            self.polls: list[str] = []
            self._poll = 0
            self._result_index = {"job-1": 0, "job-2": 0}
            self._result_states = {
                "job-1": ["running", "succeeded"],
                "job-2": ["queued", "running", "succeeded"],
            }
            self._list_states = [
                {"job-1": "running", "job-2": "queued"},
                {"job-1": "succeeded", "job-2": "running"},
                {"job-1": "succeeded", "job-2": "succeeded"},
            ]

        def submit(self, worker, workspace, prompt, *, idempotency_key=None):
            job_id = f"job-{len(self.submits) + 1}"
            self.submits.append(
                {
                    "worker": worker,
                    "workspace": workspace,
                    "prompt": prompt,
                    "idempotency_key": idempotency_key,
                    "job_id": job_id,
                }
            )
            return {"job_id": job_id, "state": "queued", "created": True, "replayed": False}

        def list(self):
            idx = min(self._poll, len(self._list_states) - 1)
            states = self._list_states[idx]
            self._poll += 1
            return {"jobs": [{"job_id": jid, "state": st} for jid, st in states.items()]}

        def result(self, job_id: str):
            self.polls.append(job_id)
            states = self._result_states[job_id]
            idx = self._result_index[job_id]
            state = states[min(idx, len(states) - 1)]
            self._result_index[job_id] += 1
            return {"job_id": job_id, "state": state}

    client = _SeparateRunningClient()
    tasks = [
        {"name": "a", "worker": "codex", "workspace": "wt-a", "prompt": "task a"},
        {"name": "b", "worker": "codex", "workspace": "wt-b", "prompt": "task b"},
    ]
    report = run_parallel_tasks(client, tasks, poll_interval=0.005, timeout=5.0)
    assert report["verdict"] == "PASS"
    assert report["overlapped"] is False
    assert report["overlapping_tasks"] == []


def test_run_parallel_tasks_ignores_overlap_when_list_raises() -> None:
    class _ListRaisesClient(_FakeParallelClient):
        def list(self):
            raise RuntimeError("list unavailable")

    client = _ListRaisesClient(
        {
            "job-1": ["running", "succeeded"],
            "job-2": ["running", "succeeded"],
        }
    )
    tasks = [
        {"name": "a", "worker": "codex", "workspace": "wt-a", "prompt": "task a"},
        {"name": "b", "worker": "codex", "workspace": "wt-b", "prompt": "task b"},
    ]
    report = run_parallel_tasks(client, tasks, poll_interval=0.005, timeout=5.0)
    assert report["verdict"] == "PASS"
    assert report["overlapped"] is False
    assert report["overlapping_tasks"] == []


def test_run_parallel_tasks_ignores_overlap_when_list_omits_a_job() -> None:
    class _ListOmitsJobClient(_FakeParallelClient):
        def list(self):
            jobs = []
            for job_id in list(self.states_by_job)[:1]:
                states = self.states_by_job[job_id]
                idx = self._index[job_id]
                state = states[min(idx, len(states) - 1)]
                jobs.append({"job_id": job_id, "state": state})
            return {"jobs": jobs}

    client = _ListOmitsJobClient(
        {
            "job-1": ["running", "succeeded"],
            "job-2": ["running", "succeeded"],
        }
    )
    tasks = [
        {"name": "a", "worker": "codex", "workspace": "wt-a", "prompt": "task a"},
        {"name": "b", "worker": "codex", "workspace": "wt-b", "prompt": "task b"},
    ]
    report = run_parallel_tasks(client, tasks, poll_interval=0.005, timeout=5.0)
    assert report["verdict"] == "PASS"
    assert report["overlapped"] is False
    assert report["overlapping_tasks"] == []


def test_local_cli_parallel_submits_two_workspaces_to_one_supervisor(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    state_dir = _make_state_dir()
    ws_a = _make_git_ws(tmp_path / "repo_a")
    ws_b = _make_git_ws(tmp_path / "repo_b")
    gate = tmp_path / "overlap.gate"
    worker_bin = tmp_path / "fake-agy.py"
    worker_bin.write_text(
        f"#!{sys.executable}\n"
        "import json, pathlib, time\n"
        f"gate = pathlib.Path({str(gate)!r})\n"
        "deadline = time.monotonic() + 10.0\n"
        "while not gate.exists() and time.monotonic() < deadline:\n"
        "    time.sleep(0.05)\n"
        "print(json.dumps({'response': 'ok'}), flush=True)\n",
        encoding="utf-8",
    )
    os.chmod(worker_bin, 0o755)
    workers_cfg = tmp_path / "workers.toml"
    workers_cfg.write_text(
        "\n".join(
            [
                "[[workers]]",
                'name = "fake-agy"',
                'kind = "agy"',
                'capabilities = ["coding"]',
                f"bin_path = {json.dumps(str(worker_bin))}",
                "timeout = 30",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    spec_path = tmp_path / "tasks.json"
    spec_path.write_text(
        json.dumps(
            {
                "tasks": [
                    {
                        "name": "a",
                        "worker": "fake-agy",
                        "workspace": "repo_a",
                        "prompt": "first",
                        "idempotency_key": "par-a",
                    },
                    {
                        "name": "b",
                        "worker": "fake-agy",
                        "workspace": "repo_b",
                        "prompt": "second",
                        "idempotency_key": "par-b",
                    },
                ]
            }
        ),
        encoding="utf-8",
    )
    out_path = tmp_path / "parallel-report.json"

    def _release_when_overlap() -> None:
        from switchyard.supervisor.client import SupervisorClient

        socket_path = state_dir / "supervisor.sock"
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and not socket_path.exists():
            time.sleep(0.05)
        client = SupervisorClient(socket_path, state_dir)
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            try:
                jobs = client.list().get("jobs", [])
            except Exception:
                time.sleep(0.05)
                continue
            running = [job for job in jobs if job.get("state") == "running"]
            if len(running) >= 2:
                time.sleep(0.2)
                gate.write_text("go", encoding="utf-8")
                return
            time.sleep(0.05)
        # Bounded cleanup: release even if overlap was never observed.
        gate.write_text("go", encoding="utf-8")

    import threading

    releaser = threading.Thread(target=_release_when_overlap, daemon=True)
    releaser.start()
    try:
        rc = local_main(
            [
                "parallel",
                "--state-dir",
                str(state_dir),
                "--workspace",
                f"repo_a={ws_a}",
                "--workspace",
                f"repo_b={ws_b}",
                "--workers-config",
                str(workers_cfg),
                "--no-guardian",
                "--heartbeat-interval",
                "0.05",
                "--poll-interval",
                "0.05",
                "--timeout",
                "20",
                "--spec",
                str(spec_path),
                "--output",
                str(out_path),
            ]
        )
        assert rc == 0
        report = json.loads(capsys.readouterr().out)
        assert report["verdict"] == "PASS"
        assert report["overlapped"] is True
        assert [record["state"] for record in report["tasks"]] == ["succeeded", "succeeded"]
        assert len({record["job_id"] for record in report["tasks"]}) == 2
        assert report["state_dir"] == str(state_dir)
        assert json.loads(out_path.read_text(encoding="utf-8"))["verdict"] == "PASS"
    finally:
        gate.write_text("go", encoding="utf-8")
        releaser.join(timeout=5.0)
        shutil.rmtree(state_dir, ignore_errors=True)


def test_inherited_unowned_lock_fd_is_rejected_before_touching_socket(tmp_path: Path) -> None:
    """A second startup given a separately opened supervisor.lock fd must fail flock()."""
    state_dir = _make_state_dir()
    ws = _make_git_ws(tmp_path / "repo")
    try:
        with LocalSupervisorSession(
            {"repo": ws},
            state_dir=state_dir,
            heartbeat_interval=0.05,
        ) as session_a:
            assert session_a.client is not None
            ping_before = session_a.client.ping()
            sock_stat_before = os.lstat(session_a.socket_path)

            sep_fd = os.open(state_dir / "supervisor.lock", os.O_RDWR)
            os.set_inheritable(sep_fd, True)
            try:
                env = os.environ.copy()
                env["SWITCHYARD_SUPERVISOR_LOCK_FD"] = str(sep_fd)
                proc2 = subprocess.Popen(
                    [
                        sys.executable,
                        "-m",
                        "switchyard.supervisor.server",
                        "run",
                        "--config",
                        str(session_a.config_path),
                    ],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    env=env,
                    pass_fds=(sep_fd,),
                )
            finally:
                os.close(sep_fd)

            _, err2 = proc2.communicate(timeout=5.0)
            assert proc2.returncode != 0
            assert "another supervisor owns this state directory" in err2

            sock_stat_after = os.lstat(session_a.socket_path)
            assert (sock_stat_after.st_dev, sock_stat_after.st_ino) == (
                sock_stat_before.st_dev,
                sock_stat_before.st_ino,
            )
            ping_after = session_a.client.ping()
            assert ping_after["supervisor_pid"] == ping_before["supervisor_pid"]
            assert ping_after["supervisor_generation"] == ping_before["supervisor_generation"]
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)
