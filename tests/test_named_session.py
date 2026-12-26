"""Exercise named sessions using real Git worktrees."""
from pathlib import Path
import subprocess

import pytest

from switchyard.cli import main
from switchyard.named_session import prepare_worktree
from switchyard.supervisor import interactive


def _repo(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
         "-c", "commit.gpgsign=false", "commit", "--allow-empty", "-qm", "initial"],
        check=True,
    )
    return repo


def test_init_opens_and_reopens_the_same_worktree_and_state(tmp_path, monkeypatch):
    repo = _repo(tmp_path)
    monkeypatch.chdir(repo)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    calls = []

    def launch(args):
        worktree = Path(args[0])
        assert Path.cwd() == worktree.resolve()
        assert args[3:] == []
        branch = subprocess.check_output(
            ["git", "branch", "--show-current"], text=True,
        ).strip()
        assert branch == "switchyard/first-task"
        calls.append((worktree, Path(args[2])))
        return 0

    monkeypatch.setattr(interactive, "main", launch)
    assert main(["init", "first-task"]) == 0
    worktree, state = calls[0]
    (worktree / "draft.txt").write_text("keep me")
    state.mkdir(parents=True)
    (state / "history").write_text("keep this too")

    assert main(["init", "first-task"]) == 0
    assert calls == [(worktree, state), (worktree, state)]
    assert (worktree / "draft.txt").read_text() == "keep me"
    assert (state / "history").read_text() == "keep this too"
    assert Path.cwd() == repo.resolve()


def test_init_rejects_invalid_name_and_unrelated_worktree(tmp_path):
    repo = _repo(tmp_path)
    storage = tmp_path / "sessions"
    with pytest.raises(ValueError, match="name must"):
        prepare_worktree("../escape", repo, storage)
    worktree, _ = prepare_worktree("first-task", repo, storage)
    subprocess.run(["git", "-C", str(worktree), "switch", "--detach"], check=True)
    with pytest.raises(ValueError):
        prepare_worktree("first-task", repo, storage)


def test_init_detached_creates_isolated_worktrees_and_uses_saved_workers(tmp_path, monkeypatch):
    from switchyard.supervisor import local

    repo = _repo(tmp_path)
    monkeypatch.chdir(repo)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    config = tmp_path / ".switchyard" / "workers.toml"
    config.parent.mkdir()
    config.write_text("workers = []\n")
    calls = []

    def launch(args):
        calls.append(args)
        return 0

    monkeypatch.setattr(local, "main", launch)
    assert main([
        "init", "acceptance", "--detach", "--additional-worktree", "codex-task",
        "--additional-worktree", "agy-task",
    ]) == 0
    assert len(calls) == 1
    args = calls[0]
    assert args[0] == "up"
    assert args[args.index("--workers-config") + 1] == str(config)
    workspaces = dict(
        args[i + 1].split("=", 1)
        for i, arg in enumerate(args)
        if arg == "--workspace"
    )
    assert set(workspaces) == {"workspace", "codex-task", "agy-task"}
    assert len(set(workspaces.values())) == 3
    for alias, path in workspaces.items():
        branch = subprocess.check_output(
            ["git", "-C", path, "branch", "--show-current"], text=True
        ).strip()
        expected = "acceptance" if alias == "workspace" else alias
        assert branch == "switchyard/" + expected
        (Path(path) / "deliverable.txt").write_text(alias)
    for alias, path in workspaces.items():
        assert (Path(path) / "deliverable.txt").read_text() == alias
    assert Path.cwd() == repo.resolve()
    assert not (repo / "deliverable.txt").exists()


def test_init_rejects_duplicate_additional_names_before_creating_worktree(tmp_path, monkeypatch):
    repo = _repo(tmp_path)
    monkeypatch.chdir(repo)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    assert main([
        "init", "acceptance", "--detach", "--additional-worktree", "acceptance",
    ]) == 1
    assert not (tmp_path / ".switchyard").exists()


def test_init_connect_codex_implies_detached_and_registers_session(tmp_path, monkeypatch):
    from switchyard.supervisor import local
    repo = _repo(tmp_path)
    monkeypatch.chdir(repo)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    calls = []
    monkeypatch.setattr(local, "main", lambda args: calls.append(args) or 0)
    assert main(["init", "acceptance", "--connect", "codex",
                 "--additional-worktree", "codex-task"]) == 0
    args = calls[0]
    assert args[0] == "up"
    session_id = Path(args[args.index("--state-dir") + 1]).name
    assert args[args.index("--connect-codex") + 1] == f"switchyard-{session_id}"


def test_connect_existing_session_verifies_supervisor_before_registration(tmp_path, monkeypatch):
    import tempfile
    from switchyard import codex_connection
    from switchyard.supervisor import SupervisorClient, write_local_configs

    # Keep state paths short enough for macOS Unix socket validation.
    with tempfile.TemporaryDirectory(prefix="syc-", dir="/tmp") as raw:
        home = Path(raw)
        repo = _repo(tmp_path)
        monkeypatch.chdir(repo)
        monkeypatch.setattr(Path, "home", lambda: home)
        worktree, state = prepare_worktree("pilot", repo, home / ".switchyard")
        write_local_configs(state, {"workspace": worktree})
        socket = state.resolve() / "supervisor.sock"
        calls = []

        def ping(self):
            return {
                "supervisor_pid": 123,
                "state_dir": str(state.resolve()),
                "socket_path": str(socket),
                "journal_healthy": True,
                "output_healthy": True,
            }

        monkeypatch.setattr(SupervisorClient, "ping", ping)
        monkeypatch.setattr(codex_connection, "register_codex_mcp",
                            lambda *args: calls.append(args) or {"created": True})
        assert main(["connect", "pilot"]) == 0
        assert calls == [(f"switchyard-{state.name}", state.resolve(), socket)]

        monkeypatch.setattr(SupervisorClient, "ping",
                            lambda self: {**ping(self), "journal_healthy": False})
        assert main(["connect", "pilot"]) == 1
        assert len(calls) == 1


def test_connect_missing_session_does_not_create_worktree(tmp_path, monkeypatch):
    repo = _repo(tmp_path)
    monkeypatch.chdir(repo)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    assert main(["connect", "missing"]) == 1
    assert not (tmp_path / ".switchyard").exists()
