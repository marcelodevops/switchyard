"""Noninteractive Codex and OpenCode adapters with bounded JSONL output."""
from __future__ import annotations

import asyncio
import json
import math
import os
from pathlib import Path
import shutil
import signal

from .models import Result, Task
from .worker import Worker, verify_process_group_terminated

MAX_STREAM_BYTES = 2 * 1024 * 1024


async def _read_bounded(stream):
    data = bytearray()
    while True:
        chunk = await stream.read(65536)
        if not chunk:
            return bytes(data)
        data.extend(chunk)
        if len(data) > MAX_STREAM_BYTES:
            raise ValueError("worker output exceeded 2 MiB")


async def _stop(process):
    if os.name == "posix":
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    elif process.returncode is None:
        process.kill()
    await process.wait()


async def _run(cmd, cwd, timeout, stdin=None):
    session_isolated = os.name == "posix"
    env = {**os.environ, "PWD": cwd} if cwd is not None else None
    process = await asyncio.create_subprocess_exec(
        *cmd, cwd=cwd, env=env,
        stdin=asyncio.subprocess.PIPE if stdin is not None else asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        **({"start_new_session": True} if session_isolated else {}),
    )
    async def communicate():
        if stdin is not None:
            process.stdin.write(stdin)
            await process.stdin.drain()
            process.stdin.close()
        stdout, stderr, _ = await asyncio.gather(
            _read_bounded(process.stdout), _read_bounded(process.stderr), process.wait())
        return stdout, stderr
    pending = asyncio.create_task(communicate())
    try:
        out, err = await asyncio.wait_for(pending, timeout)
        if process.returncode != 0:
            raise ValueError(f"worker exited with code {process.returncode}")
        return out.decode("utf-8"), verify_process_group_terminated(process, session_isolated=session_isolated)
    except BaseException:
        await _stop(process)
        pending.cancel()
        await asyncio.gather(pending, return_exceptions=True)
        raise


def _parse_events(stdout, kind):
    texts = []
    completed = False
    session = None
    for line in stdout.splitlines():
        if not line.strip():
            continue
        event = json.loads(line)
        if not isinstance(event, dict):
            raise ValueError("worker event must be an object")
        typ = event.get("type")
        if typ in ("error", "turn.failed", "session.error"):
            raise ValueError("worker reported an error")
        if kind == "codex":
            if typ == "thread.started":
                session = event.get("thread_id")
            if typ == "item.completed":
                item = event.get("item", {})
                if isinstance(item, dict) and item.get("type") == "agent_message":
                    if not isinstance(item.get("text"), str):
                        raise ValueError("invalid agent message")
                    texts.append(item["text"])
            if typ == "turn.completed":
                completed = True
        else:
            session = event.get("sessionID", session)
            part = event.get("part", {})
            if typ == "text":
                if not isinstance(part, dict) or not isinstance(part.get("text"), str):
                    raise ValueError("invalid text event")
                texts.append(part["text"])
            if typ == "step_finish" and isinstance(part, dict) and part.get("reason") == "stop":
                completed = True
    if not completed or not texts or not any(t.strip() for t in texts):
        raise ValueError("worker did not return a completed text response")
    return "\n".join(texts), session


class JsonCliWorker(Worker):
    """Adapter base: no shell, no permission-bypass flags, no inferred model."""
    kind = ""

    def __init__(self, name, capabilities, speed, cost, available=True,
                 timeout=1800, bin_path=None, model=None):
        super().__init__(name, capabilities, speed, cost, available)
        if (isinstance(timeout, bool) or not isinstance(timeout, (int, float))
                or not math.isfinite(timeout) or not 0 < timeout <= 7200):
            raise ValueError("timeout must be finite and within 0..7200 seconds")
        self.timeout = timeout
        self.bin_path = bin_path or self.kind
        if not isinstance(self.bin_path, str) or not self.bin_path.strip():
            raise ValueError("bin_path must be nonempty")
        if model is not None and (not isinstance(model, str) or not model.strip()):
            raise ValueError("model must be nonempty when supplied")
        self.model = model

    async def execute(self, task: Task) -> Result:
        binary = shutil.which(self.bin_path)
        if binary is None:
            return Result(
                output="Worker executable is unavailable.",
                worker_name=self.name,
                success=False,
                termination_verified=True,
            )
        cwd = str(Path(task.working_directory).resolve(strict=True)) if task.working_directory else None
        if self.kind == "codex":
            cmd = [binary, "exec", "--json", "--ephemeral", "--sandbox", "workspace-write",
                   "-c", "mcp_servers.switchyard-dispatch.enabled=false"]
            if cwd:
                cmd += ["--cd", cwd]
            if self.model:
                cmd += ["--model", self.model]
            cmd += ["-"]
            stdin = task.prompt.encode("utf-8")
        else:
            cmd = [binary, "run", "--standalone", "--format", "json"]
            if self.model:
                cmd += ["--model", self.model]
            cmd += ["--", task.prompt]
            stdin = None
        try:
            raw, termination_verified = await _run(cmd, cwd, self.timeout, stdin)
            output, session = _parse_events(raw, self.kind)
        except asyncio.CancelledError:
            raise
        except (OSError, ValueError, asyncio.TimeoutError):
            return Result(
                output="Worker execution failed (process, timeout, or JSONL protocol error); inspect local CLI configuration.",
                worker_name=self.name,
                success=False,
                termination_verified=False,
            )
        metadata = {"adapter": self.kind}
        if self.model:
            metadata["requested_model"] = self.model
        if isinstance(session, str):
            metadata["session_id"] = session
        return Result(
            output=output,
            worker_name=self.name,
            termination_verified=termination_verified,
            metadata=metadata,
        )


class CodexWorker(JsonCliWorker):
    kind = "codex"


class OpenCodeWorker(JsonCliWorker):
    kind = "opencode"
