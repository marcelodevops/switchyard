# P1.6c.3a/3b/3c research: durable worker exit evidence

Isolated research prototype for the question ADR-P1 leaves open:

> A restarted supervisor cannot `waitpid` a worker its previous process launched.
> Collector EOF proves output closure, not worker success. Can a lightweight,
> independent per-job execution guardian own the worker and record its exit
> outcome durably?

Nothing here is imported by `switchyard`, and nothing here imports
`switchyard`. No production dispatch, job store, reconciliation or Pipebridge
code is touched. The comparable production crate does not exist yet; this branch
is a measurement of one design, not a migration.

> **P1.6c.3b hardening.** Independent review accepted the guardian architecture
> and reproduced one documented flaw: a child killed before `execve` closed the
> close-on-exec pipe, and `_await_exec()` read that EOF as a successful exec. The
> pipe is no longer treated as execution evidence. Exec confirmation now needs an
> independent witness, the exec record separates confirmation from the
> termination observed by `waitpid`, and a noiselessly dead child produces an
> `ambiguous` exec record and an `unknown` verdict with the witnessed
> termination preserved. See *How execution and termination are distinguished*.
>
> **P1.6c.3c durability corrections.** A second review reproduced two defects.
> (1) *Publication race*: during the confirmation's own directory fsync, a
> reader saw the record *and* a matching confirmation and returned `ok`, even
> though a failing fsync then made the writer unlink both. Publication is now
> coordinated with the same writer/reader `flock` and confirmation protocol as
> the supervisor receipt prototype, so a reader can never accept a record its
> writer is still able to revoke. (2) *Unavailable process state*:
> `identity.is_running()` answered `True` when `state(pid)` returned `None`, so a
> blind liveness probe could confirm execution. It now fails closed — an
> unreadable state is never a positive witness — which keeps the outcome
> `unknown` instead of inventing one. See *Records* and *Deliberate
> limitations*.

## What is demonstrated

A supervisor that wants a worker to outlive it starts **one guardian process per
job** in a new session and then forgets about the worker's lifecycle. The
guardian is the worker's parent, so it is the only process that can call
`waitpid`. It records three small durable JSON records around the launch and the
exit. A later supervisor, from a different generation, resolves the job from
those records alone:

- the worker survives `SIGKILL` of the supervisor;
- the exit status is recorded even though the supervisor was dead when it arose;
- execution is **confirmed by a witness**, never inferred from a closed pipe:
  confirmed exec, worker-command refusal and ambiguous execution are three
  distinct durable records, and only confirmed execution can carry a normal exit
  or a signal termination into a verdict;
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
| `evidence/<job>/exec.json` | guardian | when the exec boundary settles | `execve: confirmed \| refused \| ambiguous`, the `basis` that witnessed it, errno, worker `(pid, start_token)` |
| `evidence/<job>/exit.json` | guardian | after `waitpid` | termination (`exited` + code \| `signalled` + signal/core), worker identity, observed log size, whether the guardian itself killed it |
| `evidence/<job>/refusal.json` | guardian | instead of launch, on preflight failure | the launch claim it was given and why it refused |

Publication (in `evidence.py`): payload written and `fsync`ed to a temporary
file, hard-linked to its final name (`os.link` fails if the name exists, so
evidence is append-only), directory `fsync`ed, then `<name>.commit` written and
`fsync`ed with the SHA-256 of those exact bytes. A reader needs the record *and*
a confirmation that describes those bytes. Visibility is not durability, and a
writer that fails a step removes what it wrote instead of leaving evidence a
crash could revoke.

Confirmation alone is still a window: while the writer is inside the
confirmation's own directory fsync, a reader sees the record *and* a matching
confirmation, and a failed fsync then revokes both. Publication is therefore
also **coordinated**, exactly as in `experiments/supervisor/receipt.py`:

- the writer holds an exclusive `flock` on `<directory>/.<record>.lock` for the
  whole publication and drops it only after the record and its confirmation are
  on disk, or after removing what it could not confirm;
- readers take a shared lock on that same per-record file, with a 20 ms budget.
  A publication of *that* record in flight is answered `unconfirmed`, never `ok`;
  a free lock means "this record is not being published right now";
- the lock is per record, not per directory: `launch`, `exec` and `exit` are
  independent evidence, so publishing one must never make another read as
  unconfirmed (a directory-wide lock does exactly that, and turns a live job's
  `pending` into `unknown`);
- the kernel drops a `flock` when its holder dies, which is what makes the
  coordination crash-safe: a writer killed before confirming leaves a visible
  record with no (or a stale) confirmation, and that stays `unconfirmed`.

So reading evidence creates one `<directory>/.<record>.lock` per record file it
reads (lock files, never records); resolution stays read-only with respect to
evidence.

### How execution and termination are distinguished

The guardian's child is forked with a close-on-exec pipe:

- the child writes `errno` and exits `127` when `execve` raises;
- the pipe also closes at `execve` — **but a child killed between `fork` and
  `execve` closes it exactly the same way, with no bytes at all**.  EOF is
  therefore consistent with execution, never proof of it;
- a timeout means no status was observed at all.

Exec confirmation is a separate question from termination, and it needs a
witness.  The guardian writes one of three exec records:

| `execve` | `basis` | What was witnessed |
|---|---|---|
| `confirmed` | `child_alive_after_exec_close` | the pipe closed while the child was still alive; only a successful `execve` closes it without killing the process |
| `confirmed` | `child_normal_exit` | the child exited normally with nothing on the pipe; the only pre-exec exit path reports an errno first |
| `refused` | `errno_reported` | the child reported an errno, so `execve` raised and the task never began |
| `ambiguous` | `child_signalled_early` | the pipe closed and the child was already dead from a signal: pre-exec death is still possible |
| `ambiguous` | `exec_status_timeout` | nothing settled the pipe before the deadline; the guardian kills the child |
| `ambiguous` | `unreadable_exec_status` | the child wrote something on the pipe that is not an errno |

The reader accepts a `basis` only when it belongs to that `execve` value; any
other pairing is a contradictory record and resolves to `unknown`.

`waitpid` then yields the independently witnessed termination:

- `WIFEXITED` with code `0` -> `succeeded` (only when execution is confirmed);
- `WIFEXITED` with a non-zero code -> `failed` (only when confirmed);
- `WIFSIGNALED` -> `signalled` (with the signal and core flag), **never**
  `succeeded`, and only when execution is confirmed;
- `execve: refused` -> `exec_refused`, with no exit record at all: the reaped
  status is the launcher child's, and publishing it as the job's would be a
  contradiction;
- `execve: ambiguous` -> `unknown`.  The exit record is still written — the
  termination really was witnessed — but the resolver reports it as preserved
  evidence and refuses to attribute it to a worker task that may never have run.

So a job can move from `pending` to a terminal verdict only through evidence
that is not the output file, not a timeout, and not a bare closed pipe.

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
`identity.is_running()` fails closed: when the process state cannot be read at
all — `ps`/`procfs` refused, or a process this user may not inspect — the answer
is `False`. "I cannot see it" is never a positive execution witness, so the same
blind state that used to confirm a pre-exec death now produces `ambiguous` and
an `unknown` verdict.

## Verdicts

| Verdict | Evidence | Meaning |
|---|---|---|
| `succeeded` | exec `confirmed`, exit `exited 0` | the worker command executed and exited successfully |
| `failed` | exec `confirmed`, exit `exited N` | the worker command executed and failed |
| `signalled` | exec `confirmed`, exit `signalled S` | the worker was killed; never success |
| `exec_refused` | exec `refused` | the worker command could not be executed; the task never ran |
| `unknown` | exec `ambiguous` | execution was never confirmed, so the recorded termination cannot be attributed to a worker task |
| `refused` | refusal bound to the expectation | preflight refused; no worker started |
| `pending` | launch/exec valid, no terminal record, guardian verified alive | still running, or a publication is in flight. **Not** success |
| `unknown` | missing, unconfirmed, corrupt, contradictory, or guardian gone | quarantine; never replay |

## Crash matrix

| Crash moment | Durable records | Resolution | Replay? |
|---|---|---|---|
| before the expectation | none | `unknown` (nothing to bind to) | **no** |
| after expectation, before launch | expectation | `unknown` | **no** |
| after launch, before exec status | expectation + launch | `pending` while guardian is alive, else `unknown` | **no** |
| after exec, worker running | + exec (`confirmed`) | `pending` while guardian is alive, else `unknown` | **no** |
| worker died fast, before exec could be classified | + launch | `pending` while guardian is alive, else `unknown` | **no** |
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
| `test_signal_termination_is_distinguished_from_a_normal_exit` | confirmed execution plus signal 9 resolves to `signalled`, with no exit code |
| `test_successful_execve_and_normal_exit_are_confirmed` | execution is confirmed by an independent witness, not by EOF, and exit `0` still resolves to `succeeded` |
| `test_a_child_killed_before_execve_is_not_execution_evidence` | a child killed in the fork->execve window leaves an `ambiguous` exec record and a preserved signal termination; the worker command never ran |
| `test_ambiguous_execution_keeps_the_signal_but_resolves_unknown` | the witnessed signal survives in the exit record and in the verdict detail, but the job stays `unknown` and promotes no exit code or signal |
| `test_contradictory_exec_evidence_is_rejected` | an unknown `execve` value, or a `confirmed` claim on an errno basis, or a missing basis, resolves to `unknown` |
| `test_exec_refusal_is_durable_and_the_worker_task_never_runs` | a missing binary resolves to `exec_refused`/`ENOENT` on an `errno_reported` basis, the log stays empty, no exit record exists |
| `test_launcher_refusal_is_recorded_and_never_starts_the_worker` | a guardian whose argv disagrees with the expectation refuses (exit 78), records why, and never forks |
| `test_a_refusal_that_disagrees_with_the_expectation_is_not_evidence` | an unbound refusal resolves to `unknown`, not `refused` |
| `test_output_closure_alone_is_not_completion` | output is closed (EOF observed) while the worker still runs: `pending`, then `failed` with code `4` |
| `test_missing_durability_confirmation_fails_closed` | deleting the exit record's confirmation makes the outcome `unknown` |
| `test_contradictory_worker_identity_fails_closed` | an exit record naming a different worker than the exec record is `unknown` |
| `test_a_killed_guardian_leaves_the_outcome_unknown` | killing the guardian while the worker runs yields `unknown`, even with a growing log |
| `test_resolution_never_replays_and_does_not_rewrite_evidence` | resolving twice returns the same verdict and writes nothing; a second launch of the job is refused |
| `test_missing_expectation_is_unknown_not_success` | nothing to bind to resolves to `unknown` and writes nothing |
| `test_a_reader_never_accepts_evidence_mid_publication` | a writer paused in front of the confirmation fsync has published both files, and the reader still reports `unconfirmed`; it becomes `ok` only after the writer finishes |
| `test_publishing_one_record_does_not_hide_another` | a durable `launch` record stays `ok` while `exit` is mid-publication; the lock is per record, so publication never invents an `unknown` for another record |
| `test_a_confirmation_fsync_failure_leaves_no_evidence` | when that fsync fails, the record the reader refused is removed by its writer and the result is `missing` |
| `test_unavailable_process_state_is_not_liveness` | `state() -> None` makes `is_running()` and `same_process()` false, never true |
| `test_pre_exec_death_with_unavailable_liveness_stays_unknown` | a child killed before `execve` while the liveness witness is blind stays `ambiguous`/`unknown` instead of being confirmed by the unavailable state |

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
- **Resolution is cheap and offline.** The resolver takes only a shared
  `flock` for the duration of one file read (20 ms budget) and needs no
  supervisor. There is exactly one writer per record name and names are never
  reused, so the lock only has to exclude a publication in flight; the resolver
  can still run while everything else is running, waiting at most one read.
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
- **`execve` still has a microsecond window, and it is now honest.** A child
  killed between `fork` and `execve` closes the close-on-exec pipe exactly as
  `execve` does, so the pipe is treated as a hint, never as confirmation. Two
  witnesses can confirm execution (the child still alive after the pipe closed,
  or a normal exit with no reported errno); when neither is available the exec
  record says `ambiguous` and the verdict is `unknown`. That deliberately makes
  "worker was killed by signal S after it ran" and "child was killed before it
  ever ran" **indistinguishable** in that narrow window: no portable
  parent-side observation separates them. The recorded termination is kept, so
  an operator can see why, but the job is quarantined rather than mislabelled.
  Confirming execution and observing termination are two records for a reason: a
  signal says what ended the child, not that it became the worker.
- **Confirmed execution can still be a lie on a hostile host.** Only the two
  witnesses above are used, and both are kernel wait statuses or liveness, so
  they cannot be forged by writing to the log. They can, however, be defeated by
  a same-uid process racing the guardian; the trust boundary is unchanged. A
  same-uid process can also take the publication lock (denial of availability),
  which makes a read `unconfirmed` for its duration — never `ok`.
- **`ambiguous` needs a kill to be produced deterministically.** The tests use
  `SWITCHYARD_EXIT_TEST_PREEXEC_KILL`, a child-side hook that makes the forked
  child kill itself immediately before `execve`, so the ambiguous path is
  exercised by construction instead of a race. It is inert when unset and only
  read in the child. The blind-liveness regression uses
  `SWITCHYARD_EXIT_TEST_UNAVAILABLE_STATE`, which makes `identity.state()` answer
  `None` in the process that reads it; unset, it has no effect. Both exist
  because the real conditions (a pre-exec kill, an unreadable `ps`/`procfs`
  answer) cannot be forced portably without them.
- **A blind host is treated as dead, not alive.** With an unavailable process
  state, a worker that is in fact running is classified from its wait status
  when it exits (confirmed if it exits normally, `ambiguous` if it is
  signalled). That is the conservative direction: the guardian may report
  `unknown` where a better witness would have confirmed execution, and never the
  reverse.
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
