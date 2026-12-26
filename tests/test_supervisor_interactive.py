"""Tests for the installed interactive supervisor entry point."""
from contextlib import contextmanager

from switchyard.supervisor import interactive


def test_shell_dispatches_prompts_and_reads_incremental_output(tmp_path, monkeypatch, capsys):
    (tmp_path / ".git").mkdir()
    monkeypatch.chdir(tmp_path)
    prompts = iter(["first prompt", "/result job-1", "second prompt", "/quit"])
    monkeypatch.setattr("builtins.input", lambda _: next(prompts))
    submissions = []
    lifecycle = []
    reads = []

    class Client:
        def submit(self, worker, workspace, prompt, *, idempotency_key):
            submissions.append((worker, workspace, prompt, idempotency_key))
            return {"job_id": f"job-{len(submissions)}"}

        def wait(self, job_id, *, timeout_seconds):
            assert timeout_seconds == 5.0
            return {"state": "succeeded"}

        def result(self, job_id, *, offset=0):
            reads.append((job_id, offset))
            if offset == 0:
                return {
                    "state": "succeeded", "output": "first page\n",
                    "has_more": True, "next_offset": 11,
                }
            assert offset == 11
            return {"state": "succeeded", "output": "second page\n", "has_more": False}

    @contextmanager
    def local_session(workspaces, *, state_dir, workers_config):
        assert workspaces == {"workspace": tmp_path}
        assert state_dir is None and workers_config is None
        lifecycle.append("start")
        yield type("Session", (), {"client": Client(), "state_dir": tmp_path})()
        lifecycle.append("stop")

    monkeypatch.setattr(interactive, "LocalSupervisorSession", local_session)
    assert interactive.main([]) == 0
    assert lifecycle == ["start", "stop"]
    assert [entry[:3] for entry in submissions] == [
        ("agy", "workspace", "first prompt"),
        ("agy", "workspace", "second prompt"),
    ]
    assert submissions[0][3] != submissions[1][3]
    assert reads == [
        ("job-1", 0), ("job-1", 11), ("job-1", 0),
        ("job-1", 11), ("job-2", 0), ("job-2", 11),
    ]
    output = capsys.readouterr().out
    assert "Job job-2 · succeeded" in output
    assert "first page\nsecond page" in output
