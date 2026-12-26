from pathlib import Path
import sys
import tomllib

from switchyard.cli import main
from switchyard.config import build_registry_from_config


def test_setup_persists_workers_and_protects_existing_names(tmp_path, monkeypatch):
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    answers = iter(["agy", "", sys.executable, "", "codex", "", sys.executable, "example-model"])
    monkeypatch.setattr("builtins.input", lambda _: next(answers))
    assert main(["setup"]) == 0
    assert main(["setup"]) == 0
    config = tmp_path / ".switchyard" / "workers.toml"
    registry = build_registry_from_config(config)
    assert [worker.name for worker in registry.get_available_workers()] == ["agy", "codex"]
    assert tomllib.loads(config.read_text())["workers"][1]["model"] == "example-model"
    saved = config.read_bytes()
    answers = iter(["agy", "", sys.executable, ""])
    assert main(["setup"]) == 1
    assert config.read_bytes() == saved
