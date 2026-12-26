"""Regression tests for independent guardian execution deadlines."""
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import tempfile
import tomllib

from switchyard.supervisor import guardian, write_local_configs
from switchyard.worker_setup import add_worker


def test_guardian_reaps_overdue_child_without_waiting_for_natural_exit():
    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(10)"],
        start_new_session=True,
    )
    try:
        started = time.monotonic()
        status, deadline_reached = guardian._reap_with_deadline(
            proc.pid, started + 0.2
        )
        assert deadline_reached is True
        assert os.WIFSIGNALED(status)
        assert os.WTERMSIG(status) == signal.SIGKILL
        assert time.monotonic() - started < 4
        proc.returncode = -signal.SIGKILL
    finally:
        if proc.returncode is None:
            proc.kill()
            proc.wait(timeout=4)


def test_guardian_preserves_normal_exit_before_deadline():
    proc = subprocess.Popen(
        [sys.executable, "-c", "raise SystemExit(7)"],
        start_new_session=True,
    )
    try:
        status, deadline_reached = guardian._reap_with_deadline(
            proc.pid, time.monotonic() + 4
        )
        assert deadline_reached is False
        assert os.WEXITSTATUS(status) == 7
        proc.returncode = 7
    finally:
        if proc.returncode is None:
            proc.kill()
            proc.wait(timeout=4)


def test_generated_worker_configuration_uses_thirty_minute_timeout(tmp_path):
    ws = tmp_path / "repo"
    ws.mkdir()
    (ws / ".git").mkdir()
    with tempfile.TemporaryDirectory(prefix="sy-timeout-", dir="/tmp") as state:
        _, workers = write_local_configs(Path(state), {"repo": ws})
        assert tomllib.loads(workers.read_text())["workers"][0]["timeout"] == 1800


def test_interactive_setup_uses_thirty_minute_timeout(tmp_path):
    workers = tmp_path / "workers.toml"
    add_worker(workers, kind="agy", name="agy", binary=sys.executable, model="")
    add_worker(workers, kind="codex", name="codex", binary=sys.executable, model="")
    assert [entry["timeout"] for entry in tomllib.loads(workers.read_text())["workers"]] == [1800, 1800]


def test_guardian_cli_preserves_configured_deadlines(tmp_path):
    config = guardian.Config(
        tmp_path, "job-1", "tag-1", "generation-1", None,
        (sys.executable, "-c", "pass"),
        execution_timeout=17.5, startup_timeout=3.0,
    )
    reconstructed = guardian._config_from_args(guardian.guardian_argv(config)[3:])
    assert reconstructed == config


def test_guardian_default_deadlines(tmp_path):
    config = guardian.Config(
        tmp_path, "job-1", "tag-1", "generation-1", None, (sys.executable,)
    )
    assert config.execution_timeout == 1800
    assert config.startup_timeout == 60
