"""Tests for reusable local supervisor setup, readiness, and CLI lifecycle."""
from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

import pytest

from switchyard.supervisor import (
    LocalSupervisorSession,
    SupervisorUnavailable,
    load_config,
    write_local_configs,
)
from switchyard.supervisor.local import main as local_main, parse_workspace_arg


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
            assert session.client is not None
            ping = session.client.ping()
            assert ping["journal_healthy"] is True
            assert isinstance(ping["supervisor_pid"], int)
            targets = session.client.targets()
            assert targets["workspaces"] == ["repo"]
            assert any(w["name"] == "agy" for w in targets["workers"])
            mcp_cmd = session.mcp_command()
            assert "--supervisor-socket" in mcp_cmd
            assert str(session.socket_path) in mcp_cmd
        with pytest.raises(SupervisorUnavailable):
            session.client.ping()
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
