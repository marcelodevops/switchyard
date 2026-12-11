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

## Remaining Limitations

- Supervisor Unix-socket protocol (`submit`) and MCP dispatch integration are deferred to P2.1b.
