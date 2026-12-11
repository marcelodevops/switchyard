# P1.6c.3a research: durable worker exit evidence

Isolated research prototype for the question ADR-P1 leaves open:

> A restarted supervisor cannot `waitpid` a worker its previous process launched.
> Collector EOF proves output closure, not worker success. Can a lightweight,
> independent per-job execution guardian own the worker and record its exit
> outcome durably?

Nothing here is imported by `switchyard`, and nothing here imports
`switchyard`. No production dispatch, job store, reconciliation or Pipebridge
code is touched. The comparable production crate does not exist yet; this branch
is a measurement of one design, not a migration.

## What is demonstrated

A supervisor that wants a worker to outlive it starts **one guardian process per
job** in a new session and then forgets about the worker's lifecycle. The
guardian is the worker's parent, so it is the only process that can call
`waitpid`. It records three small durable JSON records around the launch and the
exit. A later supervisor, from a different generation, resolves the job from
those records alone:

- the worker survives `SIGKILL` of the supervisor;
- the exit status is recorded even though the supervisor was dead when it arose;
- successful `execve`, worker-command refusal, normal exit and signal
  termination are four distinct, durable verdicts;
- every record is bound to the launch expectation the supervisor persisted
  *before* the spawn, so a record cannot authenticate itself;
- output closure is never read as success;
- a missing, unconfirmed or contradictory record resolves to `unknown`, and
  nothing is ever replayed.

## Design

### Process topology

```
supervisor (generation N)          killed with SIGKILL
   |-- expects, then spawns in a new session
   `-- guardian  (session leader)  survives; owns the worker
         `-- worker (own process group)  survives; its output file keeps growing
```

The guardian never becomes the worker. That is the whole change: `execve` in the
guardian would preserve identity but destroy the only process able to collect a
wait status. Keeping the guardian as a parent costs one idle process per running
job and buys a real exit status.

### Records

All records live under `<state_dir>` and are published with one protocol:

| Record | Written by | When | Contents |
|---|---|---|---|
| `jobs/<job>.json` expectation | supervisor | **before** spawn | job id, launch tag, launch generation, worker argv digest |
| `evidence/<job>/launch.json` | guardian | before fork | its own `(pid, start_token)`, the argv digest, tag, generation |
| `evidence/<job>/exec.json` | guardian | after the exec pipe settles | `execve: ok \| refused \| unknown`, errno, worker `(pid, start_token)` |
| `evidence/<job>/exit.json` | guardian | after `waitpid` | termination (`exited` + code \| `signalled` + signal/core), worker identity, observed log size |
| `evidence/<job>/refusal.json` | guardian | instead of launch, on preflight failure | the launch claim it was given and why it refused |

Publication (in `evidence.py`): payload written and `fsync`ed to a temporary
file, hard-linked to its final name (`os.link` fails if the name exists, so
evidence is append-only), directory `fsync`ed, then `<name>.commit` written and
`fsync`ed with the SHA-256 of those exact bytes. A reader needs the record *and*
a confirmation that describes those bytes. Visibility is not durability, and a
writer that fails a step removes what it wrote instead of leaving evidence a
crash could revoke.

### How the four outcomes are distinguished

The guardian's child is forked with a close-on-exec pipe:

- the child writes `errno` and exits `127` when `execve` raises;
- on success the pipe closes at `execve`, so the guardian reads **EOF** and
  knows the worker command became the process;
- a timeout means neither was observed; the child is killed and the exec record
  says `unknown`.

Then `waitpid` yields one of:

- `WIFEXITED` with code `0` -> `succeeded`;
- `WIFEXITED` with a non-zero code -> `failed`;
- `WIFSIGNALED` -> `signalled` (with the signal and core flag), **never**
  `succeeded`;
- `execve: refused` / `unknown` -> `exec_refused` / `unknown`, with no exit
  record at all, because the worker task never began.

A preflight refusal (expectation missing or disagreeing) is recorded, when it
can be, as `refused`. A guardian that cannot publish its launch record durably
exits `78` **before** forking, so no worker runs on evidence that does not exist.

### Binding and the authority rule

The expectation is written before the guardian exists, so it is the authority.
Every record carries `job_id`, `launch_tag`, `launch_generation`; the launch and
refusal records additionally carry the guardian identity, and the exec/exit
records repeat it. The resolver (`resolve.py`):

1. refuses to proceed without a confirmed expectation;
2. requires every record's envelope to equal the expectation;
3. requires the launch's argv digest to equal the expectation's;
4. requires exec and exit to name the *same* guardian and the exec and exit
   records to name the *same* worker `(pid, start_token)`;
5. requires termination evidence that actually decodes.

Anything else is `unknown`. In particular a refusal whose tag disagrees with
the expectation is **not** evidence, even though refusing is itself safe: the
refusal is still a claim, and only the expectation can authorize a claim.

The guardian's own liveness is a kernel start-token comparison, so "alive" is
never inferred from a pid or from `kill(pid, 0)` alone; a zombie counts as gone.

## Verdicts

| Verdict | Evidence | Meaning |
|---|---|---|
| `succeeded` | exec `ok`, exit `exited 0` | the worker command executed and exited successfully |
| `failed` | exec `ok`, exit `exited N` | the worker command executed and failed |
| `signalled` | exec `ok`, exit `signalled S` | the worker was killed; never success |
| `exec_refused` | exec `refused` | the worker command could not be executed; the task never ran |
| `refused` | refusal bound to the expectation | preflight refused; no worker started |
| `pending` | launch/exec valid, no terminal record, guardian verified alive | still running, or a publication is in flight. **Not** success |
| `unknown` | missing, unconfirmed, corrupt, contradictory, or guardian gone | quarantine; never replay |

## Crash matrix

| Crash moment | Durable records | Resolution | Replay? |
|---|---|---|---|
| before the expectation | none | `unknown` (nothing to bind to) | **no** |
| after expectation, before launch | expectation | `unknown` | **no** |
| after launch, before exec status | expectation + launch | `pending` while guardian is alive, else `unknown` | **no** |
| after exec, worker running | + exec | `pending` while guardian is alive, else `unknown` | **no** |
| after worker exit, before exit record | + exec | `unknown` (guardian gone) | **no** |
| after exit record | all three | `succeeded`/`failed`/`signalled` | n/a |
| supervisor `SIGKILL` at any point | unchanged | same as above - the guardian is not its child | **no** |
| guardian `SIGKILL` while worker runs | + exec | `unknown` even though the log keeps growing | **no** |

The last row is the important negative result: without the guardian there is no
process entitled to the wait status, so the outcome is unknowable, not guessable.

## Tests

```bash
PYTHONPATH=. python -m pytest experiments/exit_guardian/tests -q
```

Real guardian processes, real forked workers, real `SIGKILL`s, real wait
statuses. No model, network, Pipebridge or AI CLI is involved.

| Test | What it proves |
|---|---|
| `test_worker_and_exit_evidence_survive_supervisor_sigkill` | worker keeps writing after the supervisor is `SIGKILL`ed; interim verdict is `pending`; the real exit `0` is resolved afterwards; exactly one launch |
| `test_nonzero_exit_is_a_failure_not_a_completion` | exit `7` resolves to `failed`, not `succeeded` |
| `test_signal_termination_is_distinguished_from_a_normal_exit` | signal 9 resolves to `signalled`, with no exit code |
| `test_exec_refusal_is_durable_and_the_worker_task_never_runs` | a missing binary resolves to `exec_refused`/`ENOENT`, the log stays empty, no exit record exists |
| `test_launcher_refusal_is_recorded_and_never_starts_the_worker` | a guardian whose argv disagrees with the expectation refuses (exit 78), records why, and never forks |
| `test_a_refusal_that_disagrees_with_the_expectation_is_not_evidence` | an unbound refusal resolves to `unknown`, not `refused` |
| `test_output_closure_alone_is_not_completion` | output is closed (EOF observed) while the worker still runs: `pending`, then `failed` with code `4` |
| `test_missing_durability_confirmation_fails_closed` | deleting the exit record's confirmation makes the outcome `unknown` |
| `test_contradictory_worker_identity_fails_closed` | an exit record naming a different worker than the exec record is `unknown` |
| `test_a_killed_guardian_leaves_the_outcome_unknown` | killing the guardian while the worker runs yields `unknown`, even with a growing log |
| `test_resolution_never_replays_and_does_not_rewrite_evidence` | resolving twice returns the same verdict and writes nothing; a second launch of the job is refused |
| `test_missing_expectation_is_unknown_not_success` | nothing to bind to resolves to `unknown` and writes nothing |

## Architecture tradeoffs

- **One idle process per running job.** The guardian is the price of a real
  `waitpid`. A thread, a waiter thread inside the supervisor, or a `pidfd`
  cannot outlive the supervisor's address space; `SIGCHLD` in a restarted
  process cannot adopt an orphan.
- **Two supervisors now matter for liveness.** The supervisor is still the
  authority that *orders* a launch (it writes the expectation), but the guardian
  is the authority that *observes* it. A supervisor that is alive but wedged can
  no longer accidentally turn a missing wait status into success.
- **Durability, not availability.** Every record is fsynced twice (payload and
  confirmation). On a filesystem that cannot `fsync` a directory, every launch
  is refused (`78`) rather than run on revocable evidence. The same choice as
  the P1.4b launch receipt.
- **Append-only evidence grows.** One small directory per job (~1 KiB), never
  pruned. This is audit evidence, not cache.
- **Resolution is cheap and offline.** No lock is needed: there is exactly one
  writer per record name, names are never reused, and a partial publication is
  rejected by the missing confirmation. The resolver can run while everything
  else is running.
- **The cheapest correct answer to "did it succeed?" is now a file read**, not a
  liveness poll: `resolve.py` cannot return `succeeded` from a live process, an
  EOF, or a zero-length output file.
- **Ownership and exit are separable.** The supervisor can die, be upgraded, or
  be replaced while the guardian keeps the job observable. A future supervisor
  only needs the state directory, not a handle to the previous process.

## Deliberate limitations

- **Prototype, not production.** No job store, no socket protocol, no dispatch,
  no MCP bridge, no cancellation, no deadlines, no output cap, no journaling of
  the verdict. `launch.py` is a killable stand-in, not a supervisor.
- **No workspace ownership.** The experiment does not model reservations or
  quarantine; `unknown` is returned to a caller that must apply the existing
  no-replay policy. Nothing in `experiments/exit_guardian/` releases a workspace.
- **`execve` observation has a microsecond window.** A child killed between
  `fork` and `execve` also closes the pipe, so the exec record can say `ok` for a
  worker that never ran. The subsequent wait status is still recorded, and a
  pre-exec death appears as `signalled`/`failed`, never as `succeeded`; the exec
  flag alone is not a success signal. Documented, measured by construction, not
  eliminated.
- **The guardian itself is a single point of failure for *evidence*.** Its
  `SIGKILL` makes the outcome permanently unknown (tested). Making that
  recoverable needs a second independent observer or a kernel facility, which
  would be a different design.
- **Only the direct child is observed.** Descendants, process groups and
  escaped sessions are out of scope; `waitpid` says nothing about them. The
  existing supervisor prototype already treats surviving descendants as
  `orphaned`.
- **Signal semantics are the host's.** `WTERMSIG`, core-dump flags and
  `start_token` layouts differ between Linux and macOS; both are implemented and
  exercised in CI, but exotic platforms raise `UnsupportedPlatform` rather than
  guess.
- **No authentication of the state directory.** Same trust unit as the rest of
  the prototype: the OS user, `0700` directories, `0600` files. A same-uid
  process can forge evidence, exactly as it can forge the journal.
- **Clock values are advisory.** Records carry `recorded_at`, but ordering is
  decided by record existence and identity equality, never by timestamps.
- **Timing-based tests.** The suite sleeps and kills real processes, so it can
  be slow or flaky on a heavily loaded runner. The record protocol itself has no
  timing dependency.

## Related work

- `experiments/supervisor/` and `docs/architecture/worker-supervisor.md`:
  the supervisor, launch receipts and the `unknown`-after-adoption limitation
  this experiment responds to (ADR §9.1, open question 3).
- `experiments/crash_independent_output/`: output survives a crash; this
  experiment is the complementary half - the *outcome* survives, independently
  of the output.
