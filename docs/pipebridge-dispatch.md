# Pipebridge worker dispatch bridge

This opt-in MCP server dispatches to existing configured AGY, Qoder and Copilot
CLI workers. It does not add a Codex CLI adapter. The read-only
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
