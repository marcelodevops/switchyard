# Durable Dispatch Idempotency (P2.1a)

Switchyard supports optional caller-supplied idempotency keys at the `JobStore` layer (`src/switchyard/job_store.py` and `src/switchyard/idempotency.py`).

## Semantics

- **Key Validation (`validate_idempotency_key`)**: Caller-supplied keys must be non-empty strings up to 256 characters with no control characters.
- **Canonical Request Fingerprint (`request_fingerprint`)**: Computes a deterministic SHA-256 digest over `(worker, workspace, str(root), prompt)`.
- **Atomic Persistence (`JobStore.create_idempotent`)**:
  - Within a single serialized SQLite transaction (`self._tx_lock` + `with self.db:`):
    - If `idempotency_key` does not exist, inserts into `jobs`, `transitions` (`queued`), and `idempotency_keys` atomically and returns `IdempotentCreateResult(created=True, replayed=False, ...)`.
    - If `idempotency_key` exists with the **same** fingerprint, returns the original job record (`created=False, replayed=True`) without creating a new job or re-executing anything.
    - If `idempotency_key` exists with a **different** fingerprint, raises `IdempotencyConflictError`.
- **Unresolved & Forgotten Jobs**:
  - `unknown`, `interrupted`, and `orphaned` jobs are never automatically re-executed on duplicate submission.
  - Because `idempotency_keys` is stored independently of `jobs.forgotten`, forgetting a completed/reconciled result (`JobStore.forget`) preserves idempotency and conflict detection.
- **Fail-Closed & Migrations**:
  - Any SQLite error or trigger abort during creation rolls back the entire transaction (`jobs`, `transitions`, `idempotency_keys`).
  - Legacy databases are migrated backward-compatibly on `JobStore(...)` open via `MIGRATIONS` and `CREATE TABLE IF NOT EXISTS idempotency_keys`.
- **Concurrency & Transaction Isolation**:
  - All `JobStore` public read APIs (`idempotency_record`, `visible`, `history`, `reconciliation`), write APIs (`create`, `create_idempotent`, `transition`, `forget`, `reconcile`), and `close()` serialize on `self._tx_lock`, ensuring concurrent readers never observe uncommitted writes and `close()` waits for in-flight operations.
  - Direct access to `JobStore.db` bypasses `self._tx_lock` and is only supported on a single thread when no concurrent `JobStore` operations are running.

## Supervisor submit and stateless MCP dispatch

The Supervisor Unix-socket `submit` operation and supervisor-backed MCP
`dispatch_submit(worker, workspace, prompt, idempotency_key=...)` accept the
same optional key with the `JobStore` semantics above:

- A new key creates a job (`created=true, replayed=false`). The same key and
  request return the original `job_id` (`created=false, replayed=true`) without
  launching another worker, even while the workspace is busy or capacity is full.
- Reusing a key with a different request fails with `idempotency_conflict`.
- Keys survive supervisor and MCP adapter restarts, result forgetting, and
  explicit acknowledgement (`dispatch_acknowledge`). Acknowledgement hides the
  result but preserves the job, key, and conflict detection. Unresolved jobs
  return their existing state and are never automatically re-executed.
- The stateless MCP adapter forwards the key and protocol errors to the
  supervisor; it does not automatically retry an ambiguous submission.

Implementation: `Supervisor._submit` and `_replay_submit_response` in
[`src/switchyard/supervisor/server.py`](../src/switchyard/supervisor/server.py),
`SupervisorDispatchAdapter.submit` and `build_supervisor_server` in
[`src/switchyard/supervisor_mcp.py`](../src/switchyard/supervisor_mcp.py), and
`JobStore.create_idempotent` and `acknowledge` in
[`src/switchyard/job_store.py`](../src/switchyard/job_store.py).

Coverage:

- [`tests/test_supervisor_idempotency.py`](../tests/test_supervisor_idempotency.py):
  sequential/concurrent duplicates, lost responses, conflicts, restart recovery,
  unresolved/forgotten jobs, capacity bypass, and submissions without keys.
- [`tests/test_stateless_mcp_adapter.py`](../tests/test_stateless_mcp_adapter.py):
  `test_mcp_restart_while_worker_running_and_idempotent_replay` checks replay
  through a fresh MCP server with only one worker launch.
- [`tests/test_supervisor_result_acknowledgement.py`](../tests/test_supervisor_result_acknowledgement.py):
  `test_acknowledge_retry_concurrent_restart_idempotency_and_evidence_preservation`
  checks replay and conflict detection after acknowledgement and supervisor restart.
- [`tests/test_job_store_idempotency.py`](../tests/test_job_store_idempotency.py):
  persistence, atomic rollback, validation, migration, and transaction isolation.

## Remaining Limitations

- Keys are optional; submissions without a key create independent jobs.
- Keys are scoped to the retained `JobStore` database, not shared across separate
  databases. Keep the same journal when retrying across restarts.
- Idempotency prevents duplicate dispatch for a matching key and request; it does
  not verify task completion or make worker side effects transactional.
