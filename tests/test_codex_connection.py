"""Exercise registration against a disposable Codex CLI configuration double."""
import json
from pathlib import Path
import sys

import pytest

from switchyard.codex_connection import register_codex_mcp


@pytest.fixture
def fake_codex(tmp_path, monkeypatch):
    registry = tmp_path / "registry.json"
    registry.write_text("[]")
    binary = tmp_path / "codex"
    binary.write_text(
        f"#!{sys.executable}\n"
        "import json, pathlib, sys\n"
        f"registry = pathlib.Path({str(registry)!r})\n"
        "rows = json.loads(registry.read_text())\n"
        "args = sys.argv[1:]\n"
        "if args == ['mcp', 'list', '--json']:\n"
        "    print(json.dumps(rows)); raise SystemExit(0)\n"
        "if args[:3] != ['mcp', 'add', '--env']:\n"
        "    raise SystemExit(2)\n"
        "key, value = args[3].split('=', 1)\n"
        "name = args[4]\n"
        "assert args[5] == '--'\n"
        "rows = [x for x in rows if x['name'] != name]\n"
        "rows.append({'name': name, 'enabled': True, 'transport': {'type': 'stdio', "
        "'command': args[6], 'args': args[7:], 'env': {key: value}}})\n"
        "registry.write_text(json.dumps(rows))\n"
    )
    binary.chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path))
    return registry


def test_register_named_supervisor_and_reuse_exact_registration(tmp_path, fake_codex):
    state = tmp_path / "state"
    state.mkdir()
    socket = state / "supervisor.sock"
    expected = "switchyard-abcdef0123456789"
    first = register_codex_mcp(expected, state, socket)
    assert first["name"] == expected
    assert first["created"] is True
    rows = json.loads(fake_codex.read_text())
    assert len(rows) == 1
    assert rows[0]["transport"]["command"] == sys.executable
    assert rows[0]["transport"]["args"] == [
        "-m", "switchyard.supervisor_mcp", "--supervisor-socket", str(socket),
        "--supervisor-state-dir", str(state),
    ]
    saved = fake_codex.read_bytes()
    assert register_codex_mcp(expected, state, socket)["created"] is False
    assert fake_codex.read_bytes() == saved


def test_registration_refuses_to_replace_conflicting_existing_server(tmp_path, fake_codex):
    name = "switchyard-abcdef0123456789"
    fake_codex.write_text(json.dumps([
        {"name": name, "enabled": True, "transport":{"type":"stdio","command":"/another/server","args":[],"env":{}}},
        {"name": "unrelated", "enabled": True, "transport":{"type":"stdio","command":"/unrelated"}},
    ]))
    before = fake_codex.read_bytes()
    with pytest.raises(ValueError, match="already exists"):
        register_codex_mcp(name, tmp_path, tmp_path / "supervisor.sock")
    assert fake_codex.read_bytes() == before
