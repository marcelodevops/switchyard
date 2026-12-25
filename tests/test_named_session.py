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
        assert args[3:] == ["--worker", "agy"]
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
