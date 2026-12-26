"""Detached init acceptance: two supervised CLI adapters and real worktrees."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time

from switchyard.cli import main
from switchyard.supervisor import SupervisorClient, load_config
from switchyard.supervisor.local import main as local_main, run_parallel_tasks


def test_detached_init_dispatches_two_distinct_workers_in_isolated_worktrees(monkeypatch, capsys):
    # Use a short /tmp path: macOS Unix sockets have a 104-byte path limit.
    with tempfile.TemporaryDirectory(prefix="sy-init-accept-", dir="/tmp") as raw:
        root = Path(raw).resolve()
        repo = root / "repo"
        subprocess.run(["git", "init", "-q", str(repo)], check=True)
        subprocess.run([
            "git", "-C", str(repo), "-c", "user.name=Test",
            "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false",
            "commit", "--allow-empty", "-qm", "base",
        ], check=True)
        monkeypatch.chdir(repo)
        monkeypatch.setattr(Path, "home", lambda: root)
        gate = root / "release"
        entries = []
        for kind in ("agy", "codex"):
            binary = root / (kind + "-stub")
            binary.write_text(
                f"#!{sys.executable}\n"
                "import pathlib, sys, time\n"
                f"kind = {kind!r}\n"
                "prompt = sys.stdin.read() if kind == 'codex' else sys.argv[sys.argv.index('-p') + 1]\n"
                "pathlib.Path('acceptance.txt').write_text(prompt + '\\n')\n"
                f"gate = pathlib.Path({str(gate)!r})\n"
                "end = time.monotonic() + 20\n"
                "while not gate.exists() and time.monotonic() < end: time.sleep(0.02)\n"
                "raise SystemExit(0 if gate.exists() else 4)\n"
            )
            os.chmod(binary, 0o755)
            entries.append(
                f'[[workers]]\nname = "{kind}"\nkind = "{kind}"\n'
                'capabilities = ["coding"]\n'
                f'bin_path = {json.dumps(str(binary))}\ntimeout = 30\n'
            )
        config = root / "workers.toml"
        config.write_text("\n".join(entries))
        assert main([
            "--config", str(config), "init", "pilot", "--detach",
            "--additional-worktree", "codex-task",
        ]) == 0
        setup = json.loads(capsys.readouterr().out)
        state = Path(setup["state_dir"])
        client = SupervisorClient(Path(setup["socket_path"]), state)
        release_thread = None
        try:
            cfg = load_config(Path(setup["config_path"]))
            assert cfg.guardian_enabled
            assert set(cfg.workspaces) == {"workspace", "codex-task"}
            assert cfg.workspaces["workspace"] != cfg.workspaces["codex-task"]
            assert setup["workspaces"] == {alias: str(path) for alias, path in cfg.workspaces.items()}
            def release_when_running():
                try:
                    end = time.monotonic() + 15
                    while time.monotonic() < end:
                        active = [j for j in client.list()["jobs"] if j["state"] == "running"]
                        if len(active) == 2:
                            time.sleep(0.25)
                            break
                        time.sleep(0.05)
                finally:
                    gate.touch()
            release_thread = threading.Thread(target=release_when_running, daemon=True)
            release_thread.start()
            tasks = [
                {"name": "agy", "worker": "agy", "workspace": "workspace",
                 "prompt": "agy-marker", "idempotency_key": "named-accept-agy"},
                {"name": "codex", "worker": "codex", "workspace": "codex-task",
                 "prompt": "codex-marker", "idempotency_key": "named-accept-codex"},
            ]
            report = run_parallel_tasks(client, tasks, poll_interval=0.05, timeout=25)
            assert report["verdict"] == "PASS"
            assert report["overlapped"] is True
            assert len({task["job_id"] for task in report["tasks"]}) == 2
            for task in report["tasks"]:
                result = client.result(task["job_id"])
                assert result["state"] == "succeeded"
                assert result["finalized"] is True
                assert result["quarantined"] is False
            assert (cfg.workspaces["workspace"] / "acceptance.txt").read_bytes() == b"agy-marker\n"
            assert (cfg.workspaces["codex-task"] / "acceptance.txt").read_bytes() == b"codex-marker\n"
            assert not (repo / "acceptance.txt").exists()
        finally:
            gate.touch()
            if release_thread is not None:
                release_thread.join(timeout=16)
            local_main(["stop", "--state-dir", str(state)])
