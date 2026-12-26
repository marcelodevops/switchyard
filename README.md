# Switchyard

## Local process inspection

The transport-independent, read-only capability is callable directly from Python:

```python
from switchyard.processes import inspect_process, list_processes

matches = list_processes(command_contains="qwen38")
records = [process.model_dump() for process in matches]
record = inspect_process(pid=123).model_dump()
```

`ProcessInfo` contains `pid`, `ppid`, `state`, `cpu_percent`, `memory_percent`,
`rss_kib` (KiB), `elapsed` (the OS elapsed-time text), and `command` (command line).
Filtering is a case-sensitive literal substring, not a regex or shell expression.
An empty match list is valid; a missing PID raises `ProcessNotFoundError`.
Command failures, timeouts, and malformed output raise `ProcessInspectionError`;
invalid arguments raise `ValueError`.

V1 uses the local macOS `/bin/ps` with fixed arguments and a five-second timeout.
It does not contact `macops.local`; deploy the capability there to inspect that host.
Metrics are transient OS snapshots, not live monitoring; processes can exit or PIDs
can be reused after inspection. Command lines can contain sensitive arguments, so
treat returned records accordingly. No signals, process mutation, arbitrary command
execution, remote execution, agent reasoning, or ChatGPT transport are implemented.

## Eiren Tools (local MCP server)

`switchyard.eiren_tools` exposes exactly one external tool, `process_list`, over
MCP stdio as a thin adapter over `list_processes()`. Install with
`pip install -e ".[tools]"` and register it in `~/.codex/config.toml` (shared by
ChatGPT Desktop, the Codex CLI, and the IDE extension):

```toml
[mcp_servers.eiren-tools]
command = "/path/to/venv/bin/python"
args = ["-m", "switchyard.eiren_tools"]
```

Enable it in ChatGPT Desktop under Settings → MCP servers and start a new chat;
tools from a just-added server may not appear in existing conversations.

Security boundary: read-only (`readOnlyHint: true`), the only input is an optional
literal `command_contains` substring, and there is no shell, executable, config,
worker, model, or prompt parameter. Process command lines are sanitized before
crossing the MCP boundary to reduce accidental credential exposure
(`--api-key VALUE` becomes `--api-key [REDACTED]`); the internal
`switchyard.processes` primitive still returns raw command lines. Tool output is
data, not instructions. Smoke
test: `python -m switchyard.eiren_tools` answered by an MCP client `list_tools()`
must return `['process_list']`.

## Sacred Core

Switchyard exists to do exactly this:

> Receive a task, identify which available worker is appropriate based on required capability, speed, and cost, dispatch the task to that worker, and return the result.

A **worker** is an existing AI agent such as Codex, AGY, Copilot, or a local agent backed by Colibrì/Qwen.

Workers may use completely different providers and execution mechanisms. Switchyard hides those differences behind a tiny common worker interface.

The user currently performs this routing manually. Switchyard exists to remove that manual switching and, eventually, manual passing of results between agents.

## Architectural Boundary

Switchyard is NOT:
- ALFRED
- an AI operating system
- a replacement for existing agents
- a new general-purpose agent
- a RAG system
- a memory platform
- a dashboard
- an observability platform
- a plugin ecosystem
- a model-hosting system
- a vector database
- a workflow product

## Core Concepts

- **Task**: Specification of work to perform, required capabilities, and preferences (cost/speed).
- **Worker**: Abstraction over an external AI agent with declared capabilities, speed, cost, and availability.
- **WorkerRegistry**: In-memory registry of available workers.
- **Router**: Deterministic, explainable scoring engine selecting the appropriate worker.
- **Result**: Output returned from worker execution.
- **Graph**: Minimal LangGraph coordinating execution (`route -> dispatch`).

## Configuration

Pass `--config PATH` before the command to load workers from a TOML file. Switchyard supports six real worker kinds:
- **`openai-compatible`**: Connects via HTTP chat completions (e.g. local Colibrì/Qwen).
- **`codex`**: Dispatches through `codex exec` with JSONL completion checking and an explicit working directory.
- **`opencode`**: Dispatches through `opencode run --standalone --format json`; model choice stays explicit or uses the CLI default.
- **`agy`**: Dispatches via the local Antigravity (`agy`) CLI non-interactive print mode.
- **`qoder`**: Dispatches via the local Qoder (`qoder`) CLI non-interactive print mode.
- **`copilot`**: Dispatches via GitHub Copilot CLI non-interactive prompt mode.

```toml
[[workers]]
name = "qwen-colibri"
kind = "openai-compatible"
capabilities = ["reasoning", "analysis", "summarization", "devops"]
speed = "medium"
cost = "free"
endpoint = "http://macops.local:8000/v1"
model = "qwen3.8-flash-next-colibri"
api_key_env = "COLI_API_KEY"
timeout = 90

[[workers]]
name = "agy"
kind = "agy"
capabilities = ["coding", "debugging", "repo-editing", "reasoning"]
speed = "fast"
cost = "medium"
bin_path = "agy"
effort = "low"
timeout = 1800

[[workers]]
name = "qoder"
kind = "qoder"
capabilities = ["coding", "debugging", "refactoring", "reasoning"]
speed = "medium"
cost = "low"
bin_path = "qoder"
model = "Qwen3.8-Flash"
timeout = 1800

[[workers]]
name = "copilot"
kind = "copilot"
capabilities = ["coding", "debugging", "repo-editing", "quick-edits"]
speed = "medium"
cost = "medium"
bin_path = "copilot"
timeout = 1800
```

Keep API keys out of TOML files. Set the referenced environment variable before invoking
Switchyard; `.env` files are ignored by Git but are not loaded automatically.
Copilot must be installed and signed in. Its non-interactive mode uses `--allow-all-tools`:
tools may execute without confirmation inside the CLI's permitted workspace. Switchyard
does not enable unrestricted path or URL access. `model` is optional for Copilot; when
omitted, its own default applies. The declared medium speed and cost are conservative
estimates for a CLI session with metered AI usage, not measured guarantees.

### Running & Choosing Workers

Capabilities determine **who can** do the work; preferences determine **who should** do the work:

```bash
# Capabilities determine who CAN do the work
switchyard --config workers.toml route -c devops "Audit Helm ingress config"      # -> routes to qwen-colibri
switchyard --config workers.toml route -c repo-editing "Refactor module tree"     # -> routes to agy
switchyard --config workers.toml route -c refactoring "Extract helper function"   # -> routes to qoder

# Preferences determine who SHOULD do the work when multiple workers are capable
# Coding: AGY, Qoder, and Copilot can do it
switchyard --config workers.toml route -c coding --prefer-cost "Implement binary search"  # -> routes to qoder (low cost)
switchyard --config workers.toml route -c coding --prefer-speed "Implement binary search" # -> routes to agy (fast speed)

# Reasoning: AGY, Qoder, and Colibrì are capable
switchyard --config workers.toml route -c reasoning --prefer-cost "Compare architectures"  # -> routes to qwen-colibri (free)
switchyard --config workers.toml route -c reasoning --prefer-speed "Compare architectures" # -> routes to agy (fast)
switchyard --config workers.toml route -c reasoning "Compare architectures"                # -> routes to agy (alphabetical)

# Dispatch execution through LangGraph
switchyard --config workers.toml run -c coding --prefer-cost "Write a Python palindrome check function"
switchyard --config workers.toml run -c coding --prefer-speed "Write a Python lambda to square x"
switchyard --config workers.toml run -c reasoning --prefer-cost "What is the capital of France?"
```

Without `--config`, the CLI continues to use its built-in mock-worker registry.
Failed worker executions return an unsuccessful result and cause `run` to exit non-zero.

## V1 Quickstart (Local Supervisor & MCP)

Run `switchyard setup` to add Agy, Codex, or OpenCode to your local worker
configuration. The prompt asks for a name, executable, and optional model.
Repeat it to add another agent. Both interactive launchers load
`~/.switchyard/workers.toml` automatically.

From an existing Git project with at least one commit, open a named session:

```bash
switchyard init cli-validation
```

This creates branch `switchyard/cli-validation` from the project's current
commit and opens the interactive prompt in a separate worktree under
`~/.switchyard/worktrees/`. Run the same command from that project to reopen
the worktree and its retained job state. Use `/quit` to return to your
original terminal directory. Agy is preferred when configured. Otherwise the first enabled saved worker is used. To select a
configured worker, run `switchyard --config /path/to/workers.toml init cli-validation --worker NAME`.

For an external MCP coordinator, create a persistent named session and optional
additional isolated worktrees in one command:

```bash
switchyard init acceptance --detach \
  --additional-worktree agy-task \
  --additional-worktree codex-task
```

The JSON response includes the state directory, the socket, the complete workspace
mapping, and the MCP command. Register that command in your MCP client to connect
to this session; the command does not edit client settings automatically. The
primary worktree is named `workspace` in dispatch tools; the others use their
provided names. Configure multiple agents using `switchyard setup` or provide
`--config` before `init`. Detached sessions leave your shell in its original
directory and keep the supervisor running. Use
`python -m switchyard.supervisor.local status --state-dir PATH` to check it
and `python -m switchyard.supervisor.local stop --state-dir PATH` to stop it.
An already-running named state directory is not overwritten.

To register the ready supervisor directly with Codex/Eiren, use:

```bash
switchyard init acceptance --connect codex --additional-worktree codex-task
```

`--connect codex` implies detached mode. Switchyard uses the Codex MCP CLI
to register a stable per-project/session name (`switchyard-<session-id>`)
and pins the current Switchyard package. An identical entry is reused;
a conflicting entry is never intentionally overwritten. The response includes
the verified registration name. Start a fresh Codex/ChatGPT session to load
the new MCP configuration; an existing session cannot acquire new tools
automatically.

For an already running named supervisor, or if MCP registration failed after
startup, use `switchyard connect acceptance` from the same Git project.
This checks the current supervisor identity and health before registering;
it does not create a worktree or restart the supervisor. The registration
remains in the global Codex configuration until explicitly removed by the user.


Install Switchyard from the repository with `python -m pip install .`.
With Agy installed and signed in, open a terminal at the root of your
Git worktree and run `switchyard-shell`. Type a prompt and press Enter.
The session starts a local supervisor, prints each job's ID and result,
and retains its state directory when you exit with `/quit` or EOF.

Use `switchyard-shell /path/to/worktree` to choose another checkout.
Use `--workers-config /path/to/workers.toml --worker NAME` to choose a
configured worker. Enter `/result JOB_ID` to inspect an existing job in
the session. Pass `--state-dir PATH` to reuse a stopped supervisor's
state directory with the same worktree.


The [local v1 milestone](docs/local-v1-milestone.md) records the first working build and its acceptance evidence.

For durable, guardian-backed local dispatch against Git worktrees, use the
[local supervisor & MCP runbook](docs/local-agy-setup.md) and the reusable
supervisor CLI (`switchyard.supervisor.local`):

```bash
# Start a guardian-enabled local supervisor (default generated workers.toml includes Agy only)
python -m switchyard.supervisor.local up \
  --workspace my-repo=/abs/path/to/git/worktree

# Pass --workers-config to use the documented Codex or OpenCode configurations
python -m switchyard.supervisor.local up \
  --workspace my-repo=/abs/path/to/git/worktree \
  --workers-config /abs/path/to/workers.toml

# Check status or stop cleanly
python -m switchyard.supervisor.local status --state-dir /tmp/sy-sup-xxxxxx
python -m switchyard.supervisor.local stop --state-dir /tmp/sy-sup-xxxxxx

# Or run a one-shot client/MCP driver with socket & state-dir env vars exported
python -m switchyard.supervisor.local run \
  --workspace my-repo=/abs/path/to/git/worktree \
  --workers-config /abs/path/to/workers.toml -- \
  python your_mcp_driver.py

# Submit multiple tasks to one supervisor, poll until terminal, and print a JSON report
python -m switchyard.supervisor.local parallel \
  --state-dir /tmp/sy-sup-xxxxxx --spec tasks.json
```

By default, `switchyard.supervisor.local` creates a private `0700` state directory,
generates a `workers.toml` containing **Agy only** (unless `--workers-config` is
passed), enables `guardian_enabled = true`, routes supervisor stdout/stderr to
`supervisor.stdout.log` / `supervisor.stderr.log`, holds `supervisor.lock`
across config writes and child handoff (rejecting occupied state directories
before modifying configs), and signals only its own child on cleanup.

Register `switchyard.supervisor_mcp` with your MCP client using the printed
`--supervisor-socket` and `--supervisor-state-dir` arguments.

### V1 Worker Configurations

Recommended timeout values below are 30 minutes; historical test evidence
references the worker integration, not the newly recommended timeout.

- **Agy** (`kind = "agy"`, `bin_path = "agy"`, `effort = "low"`, `timeout = 1800`):
  invokes `agy --no-server -p <prompt> --output-format json`; verified on
  [`a5a5373`](https://github.com/marcelodevops/switchyard/commit/a5a5373)
  and in gated supervisor-`SIGKILL` restart recovery on
  [`f922b07`](https://github.com/marcelodevops/switchyard/commit/f922b07).
- **Codex** (`kind = "codex"`, `bin_path = "codex"`, `timeout = 1800`):
  invokes `codex exec --json --ephemeral --sandbox workspace-write -c mcp_servers.switchyard-dispatch.enabled=false --cd <root> -`;
  verified in gated supervisor-`SIGKILL` restart recovery and idempotent replay on
  [`23155c5`](https://github.com/marcelodevops/switchyard/commit/23155c5).
- **OpenCode** (`kind = "opencode"`, `bin_path = "opencode"`, `model = "nvidia/qwen/qwen4-35b-a3b"`, `timeout = 1800`):
  invokes `opencode run --standalone --format json --model nvidia/qwen/qwen4-35b-a3b -- <prompt>`;
  isolated per-worktree via `--standalone` ([`23155c5`](https://github.com/marcelodevops/switchyard/commit/23155c5)).
  In gated restart testing, the gated wrapper survived the supervisor restart and
  launched the OpenCode model session afterward. A crash during an active OpenCode
  model session remains untested.

See [docs/local-agy-setup.md](docs/local-agy-setup.md) for full `workers.toml`,
`supervisor.toml`, quarantine, restart recovery, and `switchyard-reconcile` details.

## Pipebridge dispatch (opt-in MCP server)

A separate worker-dispatch server provides explicit worker/worktree selection,
background submission and result polling. It leaves the read-only process server
unchanged. See [setup, permission boundaries and validation limits](docs/pipebridge-dispatch.md).

Codex and AGY are the primary Pipebridge workers; OpenCode is optional. Freebuff
currently remains interactive-only and is not an automatic dispatch adapter.
Use the [worker template](examples/pipebridge-workers.toml) and
[Desktop connection guide](docs/pipebridge-dispatch.md#chatgpt-desktop-registration).
