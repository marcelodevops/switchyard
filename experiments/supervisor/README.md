# P1 prototype: persistent worker supervisor

Research prototype for [ADR-P1](../../docs/architecture/worker-supervisor.md).
It is isolated: nothing here is imported by `switchyard`, and nothing here imports
`switchyard`. No production dispatch, job storage or reconciliation code is touched.

## What it is

One long-lived supervisor process per state directory:

- owns a private SQLite journal (`0700` dir, `0600` files) with an `flock` on
  `supervisor.lock` (never on the database file);
- starts workers in their own session with stdout/stderr redirected to
  `logs/<job_id>.log`, so they outlive every client **and** the supervisor;
- serves newline-delimited JSON over `state_dir/supervisor.sock`, one request per
  connection, to any number of concurrent clients;
- records `(pid, kernel start token, per-launch env tag)` for each worker and
  verifies all three before adopting, signalling or reporting liveness;
- never replays a job: `unknown`, `interrupted` and `orphaned` rows quarantine
  the workspace until an **operator reconciliation**, which is not a client
  operation at all;
- keeps a reservation per job id, not per workspace: `queued`, `running` and
  every unresolved outcome (`unknown`, `interrupted`, `orphaned`) hold one, they
  are rebuilt from the journal on **every** restart, forgetting a job only drops
  its own claim, and only `succeeded`/`failed`/`reconciled` rows may be
  forgotten at all;
- treats process identity as three facts (`pid` + kernel start token + per-launch
  tag): a record missing any one of them is unverified and is never adopted,
  signalled or reported as running;
- keeps a workspace quarantined when the worker exits but descendants are still
  active in its process group, and bounds every termination wait.

## Run it

```bash
# 1. a supervisor config (all paths absolute; use a SHORT state dir for sun_path)
mkdir -p /tmp/sy-demo/worktree/.git
cat > /tmp/sy-demo/supervisor.toml <<'TOML'
[supervisor]
state_dir = "/tmp/sy-demo/state"
max_jobs = 32
heartbeat_interval = 0.25

[[workers]]
name = "stub"
argv = ["<python>", "<repo>/experiments/supervisor/stub_worker.py",
        "--prompt", "{prompt}", "--lines", "5", "--interval", "0.2"]
timeout = 60

[workspaces]
demo = "/tmp/sy-demo/worktree"
TOML

# 2. start / inspect / stop (from the repository root)
python -m experiments.supervisor.supervisor start  --config /tmp/sy-demo/supervisor.toml
python -m experiments.supervisor.supervisor status --config /tmp/sy-demo/supervisor.toml
python -m experiments.supervisor.supervisor stop   --config /tmp/sy-demo/supervisor.toml

# 3. submit and poll (each command is its own short-lived client process)
python -m experiments.supervisor.client --config /tmp/sy-demo/supervisor.toml \
  submit --worker stub --workspace demo --prompt "hello"
python -m experiments.supervisor.client --config /tmp/sy-demo/supervisor.toml \
  result <job_id> --offset 0
```

`submit` returns immediately. `result` never waits. `wait <job_id> --timeout 5`
is a bounded long-poll.

Release a workspace quarantined by an unresolved outcome by **stopping the
supervisor** and reconciling the journal from the local administrative CLI (it
is deliberately not a client/MCP operation):

```bash
python -m experiments.supervisor.supervisor stop --config /tmp/sy-demo/supervisor.toml
python -m experiments.supervisor.operator --state-dir /tmp/sy-demo/state list
python -m experiments.supervisor.operator --state-dir /tmp/sy-demo/state reconcile \
  --job-id <id> --decision confirmed_stopped \
  --evidence "ps shows the worker and its group gone; git status clean" \
  --reason "operator inspected the process tree" \
  --confirm-worker-stopped
python -m experiments.supervisor.supervisor start --config /tmp/sy-demo/supervisor.toml
```

Decisions: `confirmed_stopped`, `abandoned`, `completed_externally`. Non-empty
`--evidence`, a non-empty `--reason` and explicit `--confirm-worker-stopped`
attestation are required regardless of decision. A job is reconciled at most
once, only while `unknown`/`interrupted`/`orphaned`, and never while the journal
is unhealthy or a supervisor still owns it. Nothing is replayed, no outcome is
asserted (`verified` stays `false`), and the record is forgotten from normal
listings without deleting the audit row.

Kill the supervisor with `SIGKILL` and watch the worker keep writing its log; start
the supervisor again and `result` reports `unknown` with the full output and
`adopted`/`unverified` in the history — never a replay.

## Protocol (v1)

Request (one line, ≤64 KiB):
`{"v":1,"op":"<op>","args":{...},"token":"<from state_dir/token>"}`

Response: `{"ok":true,"result":{...}}` or `{"ok":false,"error":{"code","message"}}`.

Ops: `ping`, `targets`, `submit`, `result` (`offset`, `forget`), `list`, `wait`
(`offset`, `timeout` ≤ 30), `stop`. There is no client operation that releases a
quarantined workspace; reconciliation lives in the operator CLI above.

Auth: kernel peer uid must equal the supervisor's uid (Darwin `LOCAL_PEERCRED`,
Linux `SO_PEERCRED`) **and** the request token must match the `0600` token file
rotated at each supervisor start.

## Tests

```bash
# prototype tests (not part of the default pytest testpaths, so CI is unchanged)
python -m pytest experiments/supervisor/tests -q
```

Real supervisor processes, real Unix sockets, real stub executables, real
`SIGKILL`s. No model, network, Pipebridge or AI CLI is involved.

| Test | Acceptance criterion |
|---|---|
| `test_worker_continues_after_submitting_client_process_disconnects` | 1 — worker survives client disconnect |
| `test_second_client_reads_status_of_another_clients_job` | 2 — a second client reads status |
| `test_multiple_clients_talk_to_one_supervisor_concurrently` | 3 — concurrent clients, one supervisor |
| `test_worker_output_is_collected_incrementally` | 4 — incremental output by offset |
| `test_supervisor_crash_is_detectable_and_job_is_not_replayed` | 5 and 7 — termination detectable, no replay |
| `test_pid_alone_does_not_establish_process_identity` | 6 — PID alone is not identity |
| `test_deadline_terminates_the_whole_worker_group` | process groups, descendants, deadlines |
| `test_graceful_shutdown_keeps_worker_running_and_next_supervisor_adopts` | shutdown + adoption |
| `test_socket_permissions_and_token_boundary` | permissions, token, peer credentials |
| `test_second_supervisor_cannot_own_the_same_state_dir` | ownership |
| `test_unknown_job_keeps_quarantine_across_a_second_restart` | quarantine survives repeated restarts |
| `test_forgetting_a_resolved_job_does_not_release_another_jobs_reservation` | forget cannot release another job |
| `test_acknowledging_one_unresolved_job_keeps_another_jobs_reservation` | ack cannot release another job |
| `test_running_job_cannot_be_forgotten` | unresolved jobs cannot be forgotten |
| `test_unresolved_state_keeps_quarantine_across_restarts` | `interrupted`/`orphaned` quarantine survives restarts |
| `test_client_protocol_cannot_clear_a_quarantined_workspace` | acknowledgement is not a client op |
| `test_reconcile_requires_attestation_evidence_and_a_reason` | attestation + evidence + reason are mandatory |
| `test_reconcile_rejects_repeated_and_resolved_reconciliation` | repeated/terminal reconcile rejected |
| `test_reconcile_refuses_an_unhealthy_journal` | unhealthy journal operations rejected |
| `test_reconciled_job_is_forgettable_but_the_audit_record_survives` | reconciled jobs are forgettable, audit kept |
| `test_orphaned_descendants_keep_the_workspace_quarantined` | descendants keep quarantine |
| `test_identity_requires_a_nonempty_launch_tag` | complete identity incl. launch tag |
| `test_journal_write_failure_is_exposed_without_a_durable_state` | journal failure is not reported as a state |
| `test_submit_fails_closed_when_the_running_transition_cannot_be_written` | no misleading `running` after a failed write |

## Deliberate limitations

- Prototype only: no MCP bridge, no LaunchAgent/systemd unit, no cancel, no stall
  watchdog, no journal rotation, no output size cap (the log file grows).
- Linux code paths are implemented but were not exercised on a Linux host in this
  session (see ADR §10).
- `setsid`-escaping descendants are not tracked; only process-group members are
  seen, so a worker that escapes its group is reported by its own exit only.
- Reconciliation requires stopping the supervisor (the journal `flock` is the
  trust boundary), so recovery is unavailable for the duration.
- A reconciled job stays `reconciled`: nothing asserts the work succeeded, and
  the audit row is kept even after the record is forgotten from listings.
- Residual identity/signal race: the verified pid can in principle exit between
  verification and `killpg`. Verification runs before the first signal only, and
  the group id cannot be recycled while any member is alive.
