# Local Agy Supervisor & MCP Setup

This guide covers the verified **local Agy dispatch** setup using Switchyard's production supervisor (`switchyard.supervisor.server`) and stateless MCP adapter (`switchyard.supervisor_mcp`).

> **Scope:** Local Agy (`kind = "agy"`) dispatch against local Git worktrees only. Remote Pipebridge dispatch and other worker backends are outside the scope of this guide.

## Prerequisites

- Python 3.12+ with Switchyard and its `tools` / `dev` dependencies installed (providing `mcp` and `switchyard-reconcile`).
- The `agy` CLI installed and available on `PATH` (or configured via `bin_path`).
- A private state directory (mode `0700`, e.g. `/tmp/switchyard-state` or `~/.local/state/switchyard`) and one or more existing Git checkouts/worktrees containing `.git`.

## Quickstart (Reusable Supervisor Lifecycle)

Instead of generating `workers.toml`, `supervisor.toml`, and readiness polling loops for each task, use `switchyard.supervisor.local` (defaults to `guardian_enabled = true` and a local `agy` worker):

```bash
# Start in the background, generate configs, wait for ping() readiness, and print MCP details:
python -m switchyard.supervisor.local up \
  --workspace my-repo=/abs/path/to/git/worktree

# Check status or stop cleanly by state_dir:
python -m switchyard.supervisor.local status --state-dir /tmp/sy-sup-xxxxxx
python -m switchyard.supervisor.local stop --state-dir /tmp/sy-sup-xxxxxx

# Or run a one-shot client/driver with SWITCHYARD_SUPERVISOR_SOCKET and
# SWITCHYARD_SUPERVISOR_STATE_DIR exported automatically, then stop on exit:
python -m switchyard.supervisor.local run \
  --workspace my-repo=/abs/path/to/git/worktree -- \
  python your_mcp_driver.py
```

In Python, `switchyard.supervisor.LocalSupervisorSession` provides the same config generation, readiness wait, `.client`, `.mcp_command()`, and clean teardown as a context manager. Keep target repository test environments (for example, a separate `.venv`) isolated to their own repositories.

## 1. Worker Configuration (`workers.toml`)

Define the local `agy` worker:

```toml
[[workers]]
name = "agy"
kind = "agy"
capabilities = ["coding", "debugging", "repo-editing", "reasoning"]
speed = "fast"
cost = "medium"
bin_path = "agy"
effort = "low"
timeout = 120
```

## 2. Supervisor Configuration (`supervisor.toml`) with Guardian Opt-In

Create a supervisor configuration with `guardian_enabled = true` (the default is `false`):

```toml
[supervisor]
state_dir = "/abs/path/to/state_dir"
state_db = "/abs/path/to/state_dir/dispatch.sqlite3"
socket = "/abs/path/to/state_dir/supervisor.sock"
workers_config = "/abs/path/to/workers.toml"
heartbeat_interval = 0.25
max_jobs = 16
guardian_enabled = true
# Optional bound (seconds) for online recovery polling of startup-unresolved guardian jobs:
# guardian_recovery_timeout = 3600.0

[workspaces]
my-repo = "/abs/path/to/git/worktree"
```

### Why `guardian_enabled = true` is opt-in

When `guardian_enabled = true`, the supervisor:

1. Persists a create-only launch expectation (`job_id`, `launch_tag`, `launch_generation`, and `worker_argv_sha256`) before spawning.
2. Starts a crash-independent output collector before launching the worker.
3. Spawns a per-job execution guardian in its own session so worker `exec` and `exit` evidence survive a supervisor `SIGKILL`.

The legacy direct launcher remains the default (`guardian_enabled = false`) for callers that do not opt in.

## 3. Running the Supervisor and Stateless MCP Adapter

Start the supervisor:

```bash
python -m switchyard.supervisor.server run --config /abs/path/to/supervisor.toml
```

Check status or stop cleanly:

```bash
python -m switchyard.supervisor.server status --config /abs/path/to/supervisor.toml
python -m switchyard.supervisor.server stop --config /abs/path/to/supervisor.toml
```

Point your MCP client at the stateless supervisor adapter (`switchyard.supervisor_mcp`):

```bash
python -m switchyard.supervisor_mcp \
  --supervisor-socket /abs/path/to/state_dir/supervisor.sock \
  --supervisor-state-dir /abs/path/to/state_dir
```

In supervisor-backed mode, the MCP server owns no worker processes, `JobStore`, or workspace locks; every `dispatch_*` tool call delegates over the Unix domain socket and fails closed if the supervisor is unavailable.

## 4. Agy `--no-server` Behavior

Both `AgyWorker` and `supervisor.server._worker_command()` invoke `agy` as:

```text
agy --no-server -p <prompt> --output-format json [--effort <effort>] [--model <model>]
```

with the subprocess working directory (`cwd`) set to the canonicalized workspace root.

- `--no-server` runs `agy` with an embedded language server rather than attaching to or starting a shared local CLI server (`agy server`).
- Even with `--no-server`, prompts that instruct the agent to write deliverables should still name paths inside the assigned worktree explicitly when strict path placement matters.

## 5. Operator Expectations

### Workspace Quarantine & `verified = false`

- Active, `unknown`, and `orphaned` jobs hold an exclusive cross-supervisor workspace lock (`WorkspaceLockStore`). Competing `dispatch_submit` calls targeting the same canonical Git worktree fail closed with `workspace_busy`.
- If a worker exits while descendants remain alive in its process group, the job transitions to `orphaned` and stays quarantined.
- Workspace ownership is released only after a terminal transition commits and collector EOF + worker process-group checks pass.
- `verified` is always `false`: an exit code of `0` records observed process exit, not independently verified task completion.
- To clear a quarantined (`unknown` or `orphaned`) job after confirming all worker and descendant processes have stopped, stop the supervisor (so the CLI can acquire exclusive `JobStore` ownership) and run:

```bash
switchyard-reconcile --state-db /abs/path/to/state_dir/dispatch.sqlite3 list

switchyard-reconcile --state-db /abs/path/to/state_dir/dispatch.sqlite3 reconcile \
  --job-id <job_id> \
  --decision abandoned \
  --evidence "<process and workspace inspection evidence>" \
  --reason "<operator reason>" \
  --confirm-worker-stopped
```

(Available as `switchyard-reconcile` or `python -m switchyard.reconcile_cli`.)

### Restart Recovery

- On startup, `Supervisor` identifies guardian-backed jobs from persisted `execution_evidence` (bound to the journal's `job_id`, `launch_tag`, and `launch_generation`), even if `guardian_enabled` is subsequently `false`.
- If the guardian or collector is still active at startup (or in the middle of an `unconfirmed` exit publication window), the job is reported as `unknown` with its workspace reserved/quarantined, and a bounded periodic recheck polls until the terminal outcome is published and all safety checks pass—without requiring a second restart and without ever replaying the worker.
- Permanently inconclusive or identity-mismatched evidence remains `unknown` and quarantined for operator reconciliation.

### Idempotent Resubmission & Acknowledgement

- Passing `idempotency_key` to `dispatch_submit` binds the key and canonical request fingerprint atomically in `JobStore`.
- Resubmitting with the same `idempotency_key` and identical request returns the original `job_id` with `created: false` and `replayed: true` (including after supervisor restarts or `dispatch_acknowledge`, where `forgotten: true` is preserved) without launching another worker.
- Reusing an existing `idempotency_key` with a different request fails closed with `idempotency_conflict`.

## 6. Verified Merged-Build Smoke Test (`a5a5373`)

Verified on `origin/main` at commit `a5a5373` (macOS, disposable Git worktree, isolated `0700` state directory, `guardian_enabled = true`, `switchyard.supervisor_mcp`):

- `dispatch_health` → `connected: true`
- `dispatch_submit` + `dispatch_wait` (`worker = "agy"`) → `job_id = 96ec7189f5924eb28a7cea2845f7adec`, `state = "succeeded"`, `exit_code = 0`, `verified = false`, `quarantined = false`, `finalized = true`, `execution_confirmed = true`, deliverable created inside the disposable worktree
- Resubmit with original `idempotency_key` → `job_id = 96ec7189f5924eb28a7cea2845f7adec`, `created = false`, `replayed = true`, `forgotten = false`
- `dispatch_acknowledge` → `acknowledged = true`, `forgotten = true`
