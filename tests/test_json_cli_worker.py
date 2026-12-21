"""New CLI adapters: deterministic protocol parsing and local executable stubs."""
import asyncio
import json
from pathlib import Path
from unittest.mock import patch

import pytest

from switchyard.config import build_registry_from_config
from switchyard.dispatch_tools import DispatchBridge
from switchyard.json_cli_worker import CodexWorker, OpenCodeWorker, _parse_events
from switchyard.models import Cost, Speed, Task
from switchyard.registry import WorkerRegistry


def make_worker(cls, **kwargs):
    return cls("worker", {"coding"}, Speed.FAST, Cost.MEDIUM, **kwargs)


@pytest.mark.parametrize("cls", [CodexWorker, OpenCodeWorker])
@pytest.mark.parametrize("timeout", [True, 0, -1, float("inf"), float("nan"), 7201])
def test_timeout_bounds(cls, timeout):
    with pytest.raises(ValueError):
        make_worker(cls, timeout=timeout)


@pytest.mark.parametrize("kind,events", [
    ("codex", [{"type":"thread.started","thread_id":"t1"},
               {"type":"item.completed","item":{"type":"agent_message","text":"done"}},
               {"type":"turn.completed"}]),
    ("opencode", [{"type":"text","sessionID":"s1","part":{"text":"done"}},
                  {"type":"step_finish","part":{"reason":"stop"}}]),
])
def test_completed_jsonl(kind, events):
    output, session = _parse_events("\n".join(json.dumps(x) for x in events), kind)
    assert output == "done" and session in ("t1", "s1")


@pytest.mark.parametrize("kind", ["codex", "opencode"])
@pytest.mark.parametrize("raw", ["", "not json", "[]", '{"type":"error"}',
                                  '{"type":"text","part":{"text":"partial"}}'])
def test_protocol_errors_fail_closed(kind, raw):
    with pytest.raises(ValueError):
        _parse_events(raw, kind)


@pytest.mark.asyncio
@pytest.mark.parametrize("cls", [CodexWorker, OpenCodeWorker])
async def test_executable_cwd_prompt_model_and_flags(tmp_path, cls):
    executable = tmp_path / "stub"
    executable.write_text("""#!/usr/bin/env python3
import sys,os,json
from pathlib import Path
args = sys.argv[1:]
prompt = sys.stdin.read() if args[-1] == '-' else args[-1]
Path('invocation.json').write_text(json.dumps({'args':args,'prompt':prompt,'cwd':os.getcwd(),'pwd':os.environ.get('PWD')}))
if args[0] == 'exec':
    print(json.dumps({'type':'item.completed','item':{'type':'agent_message','text':'ok'}}))
    print(json.dumps({'type':'turn.completed'}))
else:
    print(json.dumps({'type':'text','part':{'text':'ok'}}))
    print(json.dumps({'type':'step_finish','part':{'reason':'stop'}}))
""")
    executable.chmod(0o700)
    prompt = "-literal $(touch SHOULD_NOT_EXIST) 'quoted'\nnext"
    worker = make_worker(cls, bin_path=str(executable), model="provider/model")
    result = await worker.execute(Task(prompt=prompt, working_directory=str(tmp_path)))
    assert result.success and result.output == "ok"
    invocation = json.loads((tmp_path / "invocation.json").read_text())
    assert invocation["prompt"] == prompt and invocation["cwd"] == str(tmp_path)
    assert invocation["pwd"] == str(tmp_path)
    assert not (tmp_path / "SHOULD_NOT_EXIST").exists()
    args = invocation["args"]
    assert args[args.index("--model")+1] == "provider/model"
    assert "--dangerously-bypass-approvals-and-sandbox" not in args and "--auto" not in args
    if cls is OpenCodeWorker:
        assert "--standalone" in args


@pytest.mark.asyncio
@pytest.mark.parametrize("cls", [CodexWorker, OpenCodeWorker])
async def test_timeout_nonzero_and_missing_binary(tmp_path, cls):
    absent = make_worker(cls, bin_path=str(tmp_path / "absent"))
    assert not (await absent.execute(Task(prompt="x"))).success
    script = tmp_path / "slow"
    script.write_text("#!/usr/bin/env python3\nimport time\ntime.sleep(30)\n")
    script.chmod(0o700)
    result = await make_worker(cls, bin_path=str(script), timeout=0.05).execute(
        Task(prompt="x", working_directory=str(tmp_path)))
    assert not result.success
    script.write_text("#!/usr/bin/env python3\nimport sys\nprint('PRIVATE_SENTINEL',file=sys.stderr)\nsys.exit(9)\n")
    result = await make_worker(cls, bin_path=str(script)).execute(Task(prompt="x"))
    assert not result.success and "PRIVATE_SENTINEL" not in result.output


def test_supervisor_opencode_worker_command_uses_standalone(tmp_path):
    from switchyard.supervisor.server import _worker_command

    worker = make_worker(OpenCodeWorker, bin_path="opencode", model="provider/model")
    cmd, stdin_bytes = _worker_command(worker, tmp_path, "Check workspace")
    assert stdin_bytes is None
    assert "--standalone" in cmd
    assert cmd[cmd.index("--model") + 1] == "provider/model"
    assert cmd[-1] == "Check workspace"
    assert "--auto" not in cmd


@pytest.mark.parametrize("kind,cls", [("codex", CodexWorker), ("opencode", OpenCodeWorker)])
def test_config_and_targets(tmp_path, kind, cls):
    config = tmp_path / "workers.toml"
    config.write_text(f'[[workers]]\nname = "{kind}"\nkind = "{kind}"\ncapabilities = ["coding"]\n')
    registry = build_registry_from_config(config)
    assert isinstance(registry.get(kind), cls)
    (tmp_path / ".git").mkdir()
    targets = DispatchBridge(registry, {"pb": tmp_path}, tmp_path / "jobs.sqlite3").targets()
    assert targets["workers"][0]["name"] == kind


def test_freebuff_explicitly_unsupported(tmp_path):
    config = tmp_path / "workers.toml"
    config.write_text('[[workers]]\nname = "freebuff"\nkind = "freebuff"\ncapabilities = ["coding"]\n')
    with pytest.raises(ValueError, match="interactive-only"):
        build_registry_from_config(config)
