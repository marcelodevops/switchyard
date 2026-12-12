# Mixed-Backend Workspace Safety & Migration Guide

Switchyard supports two MCP dispatch backends:

1. **Legacy `DispatchBridge`** (`python -m switchyard.dispatch_tools --workers ... --workspaces ... [--state-db ...]`)
2. **Production `Supervisor` + Stateless MCP Adapter** (`switchyard.supervisor` + `python -m switchyard.dispatch_tools --supervisor-socket ...`)

## Authoritative Cross-Backend Workspace Exclusion

Even when the legacy `DispatchBridge` and production `Supervisor` use different SQLite `JobStore` databases, both backends share the authoritative per-workspace `WorkspaceLockStore` under `<git_dir>/switchyard/`:

- **Mutual exclusion**: Before creating a job or spawning a worker, both backends atomically acquire `<workspace_id>.owner.json` under `<git_dir>/switchyard/` using the `fcntl.flock` mutex `<workspace_id>.lock`.
- **Ownership isolation**: Each ownership record binds `state_db`, `job_id`, and `lock_domain`. A backend can only release ownership matching its own `state_db` and `job_id`, so neither backend can release the other's reservation or quarantine.
- **Quarantine persistence**: If either backend crashes or is killed (`SIGKILL`) while a job is active or unresolved, the durable ownership record remains on disk across restarts until operator reconciliation (`switchyard-reconcile`) explicitly attests that the worker and its descendants have stopped.
- **Contradictory settings rejected**: `switchyard.dispatch_tools` fails closed at startup if `--supervisor-socket` is combined with legacy flags (`--workers`, `--workspaces`, `--state-db`), or if `--supervisor-state-dir` is passed without `--supervisor-socket`.

## Legacy Process Termination Evidence & Escaped-Descendant Limitations

- **Conservative release gate**: Legacy `DispatchBridge` never releases `WorkspaceLockStore` ownership solely because `worker.execute()` returned. On POSIX, legacy CLI workers launch in an isolated session (`start_new_session=True`) and probe the worker process group (`os.killpg(pid, 0)`) after exit.
- **Surviving descendants & timeouts**: If any process remains in the worker's process group, if the worker times out or is cancelled, or if termination cannot be verified, `DispatchBridge` transitions the job to `unknown`/`interrupted`, preserves `WorkspaceLockStore` quarantine across restarts, and requires operator reconciliation (`reconcile_cli`) before the workspace can be reused by either backend.
- **Escaped-descendant limitation**: Without OS-level process-tree containment (e.g. cgroups or an active supervisor/guardian), a descendant that explicitly creates a new session or process group (`setsid()` / `setpgid()`) cannot be detected by `os.killpg(pid, 0)`. Operators must independently verify that no escaped descendants remain before attesting `--confirm-worker-stopped`.

## Safe Migration from Legacy Mode to Supervisor Mode

1. **Drain or stop legacy dispatch**:
   - Wait for active legacy `DispatchBridge` jobs to reach terminal states (`succeeded`, `failed`, or `reconciled`), or stop the legacy MCP server.
2. **Reconcile any unresolved legacy jobs**:
   - Inspect any `unknown` or `interrupted` jobs in the legacy `--state-db`.
   - Verify the previous worker and any descendant processes have exited, then run:
     ```bash
     python -m switchyard.reconcile_cli \
       --state-db /path/to/legacy-dispatch.sqlite3 \
       reconcile \
       --job-id <job_id> \
       --decision abandoned \
       --evidence "<process check evidence>" \
       --reason "migrating to production supervisor" \
       --confirm-worker-stopped
     ```
   - This commits the reconciliation record and releases the workspace's `WorkspaceLockStore` ownership.
3. **Start the production `Supervisor`**:
   - You may point the supervisor at a new `--state-db` or reuse the legacy `--state-db` (after stopping the legacy server, since `JobStore` enforces exclusive database ownership).
   - While any legacy job remains active or quarantined, `WorkspaceLockStore` prevents the supervisor from dispatching into that workspace.
4. **Switch MCP client configuration (opt-in)**:
   - Update the MCP server command to pass `--supervisor-socket /path/to/supervisor.sock` (and optionally `--supervisor-state-dir /path/to/state`), removing `--workers`, `--workspaces`, and `--state-db`.
