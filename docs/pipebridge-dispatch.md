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
   or unknown state and the worker report. Poll while running. Worker reports require
   independent review; successful worker execution is not verified task completion.
4. `dispatch_jobs()` lists recoverable job IDs, states and timestamps, including
   jobs whose submit response was lost.
5. `dispatch_result(job_id, forget=true)` hides a succeeded/failed/reconciled
   result from normal polling and frees capacity, but retains its journal
   evidence. Active and unresolved (`unknown`, `interrupted`, `orphaned`) jobs
   cannot be forgotten.
6. Operator reconciliation is **not** exposed on the MCP tool surface. To
   reconcile an `unknown`, `interrupted`, or `orphaned` job, stop the dispatch
   server and run the separate local administrative CLI:

   ```sh
   switchyard-reconcile --state-db /absolute/private/path/jobs.sqlite3 reconcile \
     --job-id <id> --decision confirmed_stopped \
     --evidence "ps confirmed worker and descendants exited; git status clean" \
     --reason "operator verified worker stopped" \
     --confirm-worker-stopped
   ```

   Allowed decisions are `confirmed_stopped`, `abandoned`, and
   `completed_externally`. Non-empty documented `--evidence`, `--reason`, and
   explicit `--confirm-worker-stopped` attestation are required regardless of
   decision. The workspace quarantine is released only after the SQLite
   reconciliation transaction commits. Reconciliation never retries execution and
   does not mark task completion as independently verified (`verified` remains
   `false`).

   **Trust boundary:** Removing reconciliation from MCP prevents MCP callers
   from self-clearing quarantined workspaces. The administrative CLI relies on
   local OS user-level file permissions (`0600` DB/lock files, `0700` state
   directory) and does not trust caller-supplied role strings. Processes running
   under the same OS user account share access to local user files.

Only startup-approved aliases can select a directory. Symlink aliases resolve
to the same busy key. Simultaneous requests to that worktree are rejected.
Both dispatch backends share durable workspace ownership even when using different
databases; other terminals do not participate in these locks, and independent
worktrees can run concurrently.
The server exposes at most 128 unforgotten jobs and 64 KiB of each completed output,
marking truncation explicitly. Prompts are limited to 32 KiB UTF-8.

**Working directory is not a sandbox.** Workers retain their installed tools,
network access, credentials and CLI permissions; they may act outside cwd.
Copilot's existing adapter uses `--allow-all-tools`. Allowlist only worktrees
and workers you intend to authorize. Do not send secrets in prompts or assume
worker output is secret-free. There is no automatic merge/release prohibition
enforced by this adapter: task scope and worker permissions govern actions.

## Durable journal and recovery (P0 first increment)

The production server writes to a private SQLite file at
`~/.local/state/switchyard/dispatch.sqlite3` by default. Set an explicit
`--state-db /absolute/private/path/jobs.sqlite3` if needed; keep that path
stable across server restarts. Use a local POSIX filesystem (macOS/Linux);
one live dispatch server may own a given database at a time. A second server
using that file fails startup rather than treating live jobs as abandoned.
This limits simultaneous stdio clients until a shared-supervisor design exists.
Do not work around the lock with another database for the same worktree.

The journal commits the job ID, worker, canonical worktree path, prompt and
timestamp before launch, and commits each state transition and bounded result
before exposing it. Results include transition history and `verified: false`.
The worker's success claim is never independent verification.
If a journal write fails, new submissions stop. An affected in-flight job
reports `unknown` with `state_persisted: false` and
`journal_healthy: false`, rather than implying execution is still ongoing.
The last committed history remains available if the database is readable;
its workspace stays quarantined.

On restart, queued/running jobs from the previous process become `unknown`.
Their workers may still be executing, may have exited, or may never have
started. An interrupted invocation is also unresolved because descendant
cleanup is not guaranteed. Both quarantine the original canonical worktree,
even if its configured alias changes. No job is replayed automatically.
Confirmed orphan detection and heartbeats remain subsequent increments.
For `unknown`, `interrupted`, and `orphaned` jobs, use `switchyard-reconcile`
only after stopping the dispatch server, inspecting local processes, workspace
files, and Git state, and recording concrete evidence with
`--confirm-worker-stopped`. Do not delete the database or switch databases to
bypass quarantine. Reconciliation is rejected for active (`queued`/`running`)
jobs, already-reconciled jobs, terminal (`succeeded`/`failed`) jobs, missing/empty
evidence, missing attestation, or when `journal_healthy` is `false`. Original
job assignments, transition history, and worker reports are preserved in the
journal.

**Lock migration safety:** `JobStore` acquires an exclusive `flock` on a
`0600` sidecar lockfile (`<db>.lock`) to avoid macOS SQLite lock conflicts, and
probes the database file itself before opening SQLite so it fails closed if a
legacy PR #3 server still holds the obsolete database-file lock. Mixed-version
execution with PR #3 is unsupported; do not deploy PR #3 independently with the
obsolete database-file lock.

The file persists prompts and bounded worker reports, including forgotten
records. Keep it out of Git, shared folders, and logs; do not send secrets
in prompts. Files with group/other permission bits are rejected. Retention
and archival policy remain operator concerns; forgotten records are not
physically deleted. Before upgrading from the in-memory version, drain and
independently reconcile any outstanding jobs: lost legacy records cannot be
reconstructed.

An unknown ID still does not establish that no work occurred. Worker-reported
failure is not proof of absence of side effects. Cross-database workspace
ownership is implemented through the shared `WorkspaceLockStore` under
`<git_dir>/switchyard/`, including exclusion between legacy dispatch and the
production supervisor and durable quarantine across crashes. The production
supervisor monitors worker process groups and retains quarantine for surviving
descendants; optional guardian supervision provides durable execution evidence.
Legacy dispatch also checks process-group termination and retains quarantine
when termination is unverified. Process-group checks cannot detect descendants
that escape into a new session or process group (`setsid()` / `setpgid()`);
operators must independently verify their termination before reconciliation.
See [mixed-backend migration](mixed-backend-migration.md) for ownership,
termination limits, and safe migration.

Durable task idempotency is implemented in `JobStore`, supervisor `submit`, and
stateless supervisor-backed MCP `dispatch_submit` via optional `idempotency_key`.
Matching retries return the same `job_id` with `created=false, replayed=true`;
conflicting requests fail. Keys survive restart and result acknowledgement.
See [durable dispatch idempotency](idempotency.md) for semantics, tests, and
remaining limitations.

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
`run --standalone --format json -- <prompt>` with the process cwd and `PWD` set
to the assigned worktree so each job runs with a private server instead of a
shared background service whose project directory can differ from the assigned
worktree. It does not add `--auto` or
permission bypass flags. Both require a completed text event, reject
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
`dispatch_targets`, `dispatch_submit`, `dispatch_jobs`, and `dispatch_result` are actually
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
background job survival between calls and recovery across a new server process.
A separate SIGKILL regression test leaves a real stub child running, confirms
unknown-state recovery, and verifies quarantine without replay. These tests do
not establish provider authentication, model availability, or macOS runtime behavior.
