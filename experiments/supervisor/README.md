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
  active in its process group, and bounds every termination wait;
- persists the **expected launch tag and the original launch generation** in the
  same transaction that creates the `queued` row, so every launch is judged
  against an authority that predates it rather than against the receipt itself;
- records a **durable launch receipt** (`state_dir/receipts/<job_id>.json`) from
  the child, before the worker task executes, so a crash between the fork and the
  identity commit is decidable instead of ambiguous (see below), and only treats
  one as evidence once its writer has confirmed the file reached the disk.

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

## Launch receipts (P1.4b)

Crash window: the supervisor forks the worker and then commits its identity to
the journal. A crash in between used to leave a `queued` row that could not be
told apart from "never launched".

The supervisor no longer spawns the worker directly. It spawns
`experiments/supervisor/launch.py`, which is a tiny prefix that will *become* the
worker:

1. read `SWITCHYARD_LAUNCH_RECEIPT`, `SWITCHYARD_JOB_ID`,
   `SWITCHYARD_SUPERVISOR_TAG` and `SWITCHYARD_SUPERVISOR_GENERATION`;
2. write `{version, phase: "pre-exec", job_id, pid, start_token, tag, generation,
   written_at}`, publish it under the receipts-directory lock and confirm it;
3. only then `execve` the real worker argv.

Step 2 happens *after* the journal already holds the job's `launch_tag` and
`launch_generation`, written in the same transaction as the `queued` row. Those
two values, not the receipt, are the authority: submission and every later
recovery compare the receipt against them, so a receipt cannot authenticate
itself and a mismatched tag or generation is refused **even when the recorded
process is genuinely alive**. `launch_generation` keeps naming the supervisor
that ordered the launch; the `generation` column keeps tracking the supervisor
that currently owns the job, so a launch stays verifiable across restarts.

Visibility is not durability, and a reader cannot infer one from the other.
The payload is written to a temporary file, `fsync`ed, renamed over the final
name, and the directory is `fsync`ed (plus the newly created `receipts/` parent
when this launch created it) - so the name exists *before* the rename behind it
is on disk, and a writer whose directory `fsync` fails removes the file again.
Publication is therefore coordinated in two independent ways:

- **A publish lock.** The writer holds an exclusive `flock` on
  `receipts/.publish.lock` for its whole publication and drops it only once the
  receipt and its confirmation are on disk, or after it has removed what it
  could not confirm. Readers take a shared lock, so none of them can classify a
  receipt that is still being published. The kernel releases a lock when its
  holder dies, which is what makes the coordination crash-safe.
- **A confirmation record.** A free lock only says that no publication is in
  flight; it says nothing about a writer that died between the rename and the
  `fsync`. So once the directory `fsync` has succeeded the writer records
  `receipts/<job_id>.json.commit`, the digest of the exact bytes it published. A
  reader needs both: a receipt whose confirmation is missing or describes
  different bytes is `unconfirmed` - visible, never durable.

No failure is swallowed: a short write, a failed open, a directory that cannot
be `fsync`ed or a lock that cannot be taken removes what was written and exits
`78`, so the worker task never executes on evidence a crash could revoke.
`execve` keeps the pid and the kernel start token, so the receipt describes the
process that runs the worker task.

What the receipt proves. It is written before `execve` and says so
(`phase: pre-exec`), so it is evidence of **launch identity** only: this process,
under this tag, claimed this job. It never proves that the worker command
executed; that is observable only as the child's exit status, and the supervisor
reports the two separately (`proves_identity`, `worker_executed`).

`submit` waits (bounded, `RECEIPT_WAIT = 5s`) for a *confirmed* receipt, treating
both `missing` and `unconfirmed` as "keep polling", and then requires the receipt
and a live identity check (`pid` + start token + env tag) to agree before the row
becomes `running`. Recovery validates the receipt for every `queued`/`running`
row:

| Verdict | Cause | Result |
|---|---|---|
| `ok` | receipt parses and agrees with this job's persisted launch tag and launch generation | `queued` + verified worker -> adopt as `running`; otherwise `unknown` |
| `missing` | no file: the child never reached the write (or could not make it durable), so the worker task never ran | `unknown`, quarantined |
| `corrupt` | truncated, empty, oversized, wrong version/phase, bad fields | `unknown`, quarantined |
| `unconfirmed` | the receipt is visible but its writer never confirmed it reached the disk, its confirmation does not describe these bytes, or a publication is in flight | `unknown`, quarantined |
| `stale` | recorded pid now belongs to a different process (pid reuse) | `unknown`, quarantined |
| `mismatched` | receipt is for another job, launch tag or generation - or the row has no persisted launch expectations at all | `unknown`, quarantined |

Anything but `ok` is "identity uncertain": the workspace stays reserved, no
signal is sent unless the *live* process still proves it is ours, and nothing is
replayed. Rejected receipts that still parse are stored in the journal
(`receipt_state`, `receipt`) as audit evidence, and `result` reports
`launch_receipt: {state, durable, proves_identity, worker_executed}` plus the
row's `launch_generation`. `durable` is the writer's confirmation - never merely
the presence of a file - and `worker_executed` stays `null` until an exit status
makes it observable.

A journal written before P1.4b has no `launch_tag`/`launch_generation` on its
rows (they migrate as NULL). Such a record cannot say which launch it ordered,
so it is quarantined as unverifiable rather than adopted - a valid receipt on
disk is not enough.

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
| `test_reconciling_one_unresolved_job_keeps_another_jobs_reservation` | reconcile cannot release another job |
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
| `test_launch_receipt_describes_the_worker_before_it_produces_output` | receipt matches the live worker, `0600`, no temp file |
| `test_receipt_write_failure_stops_the_worker_task_from_running` | the worker task never runs without a durable receipt |
| `test_receipt_validation_classifies_every_rejection` | missing/corrupt/stale/mismatched classification |
| `test_receipt_is_not_accepted_between_rename_and_directory_fsync` | a writer paused between `os.replace` and the directory fsync is not accepted |
| `test_confirmed_receipt_is_not_accepted_while_its_writer_can_still_revoke_it` | a confirmation that exists is still not accepted while its writer is inside the critical section |
| `test_receipt_revoked_by_a_failed_fsync_is_never_accepted` | a failed directory fsync removes the receipt; no reader can have accepted it |
| `test_a_revoked_confirmation_is_never_accepted` | a failed confirmation fsync removes receipt and confirmation |
| `test_receipt_without_a_durability_confirmation_is_unconfirmed` | a crash between rename and fsync leaves evidence that is never durable |
| `test_submission_waits_for_the_confirmation_instead_of_accepting_visibility` | `submit` polls through the publication window |
| `test_receipt_paths_cannot_escape_the_receipts_directory` | receipt paths cannot escape `receipts/` |
| `test_crash_after_spawn_before_identity_commit_is_adopted_from_the_receipt` | crash window between fork and identity commit is adopted, not replayed |
| `test_rejected_receipt_keeps_a_queued_launch_unresolved[missing|corrupt|unconfirmed|stale|mismatched]` | every rejected receipt keeps the launch unresolved |
| `test_verified_identity_without_a_receipt_is_not_adopted` | adoption needs the receipt, not only a live identity |
| `test_mismatched_receipt_is_not_adopted_even_when_the_identity_verifies` | a receipt from another launch is refused |
| `test_adopted_launch_survives_a_second_restart_without_replay` | receipt-backed adoption keeps quarantine across restarts |
| `test_directory_fsync_failure_never_executes_the_worker` | a receipt that is not durable is refused (exit 78) and the worker task never runs |
| `test_partial_writes_are_completed_before_a_receipt_is_accepted` | short `os.write` calls still produce one complete receipt |
| `test_adoption_across_generations_keeps_the_original_launch_identity` | the ordering generation survives three restarts; adoption rewrites only the current one |
| `test_receipt_disagreeing_with_the_persisted_launch_is_not_adopted[tag|generation]` | a wrong launch tag or launch generation is refused while the process is alive |
| `test_legacy_record_without_launch_expectations_is_quarantined` | rows without persisted launch identity are quarantined, not adopted |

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
- `submit` blocks for up to `RECEIPT_WAIT` (5s) waiting for the receipt. On a host
  slower than that the launch is refused, quarantined and left for an operator
  rather than adopted without evidence.
- Receipt durability is enforced, not repaired: a filesystem that cannot `fsync`
  a directory refuses every launch (exit `78`, job stays `queued` -> `unknown`).
  There is no fallback that runs the worker without a durable receipt.
- Rows created before P1.4b carry no launch tag or launch generation, so they can
  never be adopted again: they wait for operator reconciliation.
- Receipts are never pruned: one small `0600` file per launch (plus its
  confirmation) stays in `state_dir/receipts/` as audit evidence, including for
  forgotten jobs.
- A receipt proves *which* process was launched, not what it did: it is written
  before `execve`, so `worker_executed` is `null` while the worker runs and an
  adopted worker's exit status remains unknowable (`unknown`).
- Publication is coordinated, not waited out without bound: a reader that finds
  the directory locked by a live publisher waits `0.02s` and then calls the
  evidence `unconfirmed`. A simply *slow* launcher therefore quarantines its own
  launch instead of being adopted - the safe direction, and the reason a launch
  cannot be traded for availability.
- A writer killed between the rename and the confirmation leaves an
  `unconfirmed` receipt: the job is quarantined and its process is never
  signalled until an operator reconciles it, even though the worker may in fact
  be running.
- The confirmation records a digest, not a decision: it says the bytes reached
  the disk. It cannot say the worker command executed, and no record can - only
  the exit status can.
