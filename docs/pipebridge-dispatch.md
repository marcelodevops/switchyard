# Pipebridge worker dispatch bridge

This opt-in MCP server dispatches to existing configured AGY, Qoder and Copilot
CLI workers, plus Codex and OpenCode JSONL adapters. The read-only
`switchyard.eiren_tools` server remains unchanged.

## Local setup

Install Switchyard with `pip install -e ".[tools]"`. Existing CLI sign-in and
worker configuration must already work. Create a local TOML file with explicit
worktree aliases (paths are examples; create the worktrees separately):

```toml
[workspaces]
pipebridge-agy = "/Users/mac/ops/repos/pipebridge/.worktrees/when-fix"
pipebridge-review = "/Users/mac/ops/repos/pipebridge/.worktrees/review"
```

Use your existing workers TOML. Executables, models, credentials and timeouts are
startup configuration, never tool inputs. For coding tasks choose an adequate
worker timeout; the README's 60-second example is usually too short.

Register a **separate** stdio server in the MCP client you actually use:

```toml
[mcp_servers.switchyard-dispatch]
command = "/absolute/path/to/venv/bin/python"
args = ["-m", "switchyard.dispatch_tools", "--workers", "/absolute/path/workers.toml", "--workspaces", "/absolute/path/workspaces.toml"]
```

This is a Codex-client configuration example, not a claim that a cloud ChatGPT
conversation can reach your local stdio server. Client-specific connection or
transport setup is required. Confirm the tools are visible in the intended
session before expecting dispatch. This PR does not edit global configuration.

## Workflow

1. `dispatch_targets` lists configured CLI workers and workspace aliases.
   Availability is a configured flag, not an authentication or executable probe.
2. `dispatch_submit(worker, workspace, prompt)` starts an explicitly authorized
   task and immediately returns a job ID.
3. `dispatch_result(job_id)` returns queued/running/succeeded/failed/interrupted
   state and the worker report. Poll while running. Worker reports require
   independent review; successful worker execution is not verified task completion.
4. `dispatch_result(job_id, forget=true)` frees a terminal result.

Only startup-approved aliases can select a directory. Symlink aliases resolve
to the same busy key. Simultaneous requests to that worktree are rejected.
Other terminals, other server processes and other worktrees are not locked.
The server retains at most 128 jobs and 64 KiB of each completed output,
marking truncation explicitly. Prompts are limited to 32 KiB UTF-8.

**Working directory is not a sandbox.** Workers retain their installed tools,
network access, credentials and CLI permissions; they may act outside cwd.
Copilot's existing adapter uses `--allow-all-tools`. Allowlist only worktrees
and workers you intend to authorize. Do not send secrets in prompts or assume
worker output is secret-free. There is no automatic merge/release prohibition
enforced by this adapter: task scope and worker permissions govern actions.

Jobs are in memory, with no persistence or automatic retry. Restart loses job
IDs/results. An unknown ID or disconnected client does not establish that no
work occurred: inspect the worktree and worker processes before retrying.
Cancellation reaps the direct CLI child; descendant cleanup and crash recovery
are not guaranteed. This bridge is a bounded handoff, not a durable orchestrator.

## Validation boundary

Tests use fake workers and real local stub executables to check cwd, literal
prompt transport, busy aliases, results, errors and the separate MCP tool
surface. No real AGY/Copilot/Qoder account or Marcelo's Mac is contacted by
these tests. A live connection and a harmless local dispatch are still required
before operational use for Pipebridge.

## Main staff and optional workers

The [worker template](../examples/pipebridge-workers.toml) explicitly defines
Codex and AGY as the main staff and OpenCode as an optional worker. Copy only
installed, authenticated workers into your local config. Availability remains
an operator flag, not proof of an authenticated account. Neither OpenCode nor
Freebuff implies DeepSeek: no model is inferred. Set an explicit model only
after checking the installed CLI's model list, or retain its own default.

Codex uses `exec --json --ephemeral --sandbox workspace-write`, reads the prompt
from stdin, and disables the documented `switchyard-dispatch` MCP entry in its
child config to avoid immediate self-dispatch recursion. Other custom bridge
names must also be disabled in the worker's configuration. OpenCode uses
`run --format json -- <prompt>` with the process cwd. It does not add `--auto`
or permission bypass flags. Both require a completed text event, reject
malformed/error JSONL, cap each stdout/stderr stream at 2 MiB, and terminate
their POSIX process group on timeout/cancellation. Existing CLI defaults and
credentials apply; terminal permissions may cause a headless task to fail or
time out rather than being auto-approved.

Freebuff's official CLI docs currently describe an interactive client without
an initial-prompt argument or scriptable JSON mode. It remains a manual staff
option; `kind = "freebuff"` fails explicitly. No fake success or guessed
headless flags are provided. Revisit only against the installed version's
supported interface.
Sources checked 2026-12-08:
[OpenCode CLI](https://opencode.ai/docs/cli/commands/),
[Freebuff CLI](https://docs.freebuff.page/cli/).
Codex flags were checked against local `codex exec --help`.

## ChatGPT Desktop registration

OpenAI documents local MCP configuration shared by ChatGPT Desktop and Codex
clients on the same Codex host:
[local MCP setup](https://learn.chatgpt.com/docs/extend/mcp?surface=app).
On the **Mac host**, after installing this source revision and creating the
worker/workspace files, register:

```sh
codex mcp add switchyard-dispatch -- /absolute/path/to/venv/bin/python -m switchyard.dispatch_tools --workers /absolute/path/workers.toml --workspaces /absolute/path/workspaces.toml
codex mcp get switchyard-dispatch
```

Open a new Desktop conversation using that local Mac host and confirm
`dispatch_targets`, `dispatch_submit`, and `dispatch_result` are actually
present. A cloud-hosted session or browser conversation does not automatically
inherit local tools. Registering a server is not proof that the current chat
can call it. Do not expose an unauthenticated HTTP dispatch server to bridge
that gap.

First live smoke task, only after the tools appear: explicitly choose the
Codex or AGY worker and a disposable Pipebridge worktree. Ask it to read the
current Git branch and return it without edits, commits, pushes or dispatching
other workers. Poll the job to completion, independently check the worktree
remained unchanged, then repeat for the other main worker. This test has not
been run on Marcelo's Mac by the cloud test environment.

The suite also includes a real MCP stdio client/server submit-and-poll round
trip against a local **stub** Codex executable. That validates transport and
background job survival between calls, not provider authentication or model
availability.
