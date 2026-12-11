# P1.6c.1 research prototype: crash-independent worker output

Status: **research prototype**, not production code. Nothing here is imported by
`switchyard`, and nothing here imports `switchyard`. It exists to answer one
question from the production supervisor:

> The supervisor owns the stdout/stderr pipe read end. If the supervisor is
> SIGKILLed, the worker's next write hits EPIPE/SIGPIPE and output is lost.
> What is the smallest architecture that removes that coupling while keeping
> output bounded, durable and UTF-8-safe?

The production code is unchanged. The limitation is documented at
`src/switchyard/supervisor/server.py::_stream_pipe` and
`docs/architecture/worker-supervisor.md` §7.4/§10.

## What this prototype proves

| Acceptance criterion | How the prototype meets it |
|---|---|
| Worker execution survives supervisor SIGKILL | Worker is spawned in its own session; the supervisor holds no pipe end and no controlling role after `launch()` |
| Capture continues while the supervisor is down | A separate per-job collector process owns the pipe read end and drains it independently |
| Output readable after supervisor restart | Output is plain files plus metadata; `read`/`status` work from a fresh process and never re-launch |
| Bounded per-job storage | Spool log is capped at `max_bytes`; bytes beyond the cap are read and discarded, never written |
| Truncation metadata + UTF-8 boundaries | `dropped_bytes`, `truncated`, `invalid_utf8_bytes`; a capped write is trimmed back to a full character |
| No duplicate execution or output | Job record created with `O_EXCL`; collector holds an exclusive `flock`; restarts refuse to relaunch an existing job id |
| Finalization is never inferred from supervisor death | Only the collector's worker-pipe EOF calls `finalize()`; a killed supervisor leaves `finalized: false` |

## Options evaluated

### A. Direct file redirection (what `experiments/supervisor` does)

Give the worker `stdout=<job>.log` directly. Writer and file are independent of
the supervisor, so a crash loses nothing. This is the simplest crash-independent
design and it is correct for "capture continues".

It does **not** satisfy the storage requirements by itself:

- the file grows without bound while the worker runs (or while the supervisor is
  dead), with no per-job ceiling;
- there is no truncation record, and no place to record one without a separate
  process;
- a capped file needs a writer that keeps draining the producer, otherwise the
  worker blocks on a full pipe or gets EPIPE when the capper exits.

Adding a "trimmer" that periodically truncates the log would still need to be an
independent process, and would race the worker's own appends. On balance this is
a good *unbounded* fallback, not a complete answer.

### B. Independent per-job output collector

Start one collector process per job at launch. It owns the pipe read end, writes
a bounded spool, records truncation and finalizes on EOF. The supervisor only
starts it and later reads files.

This satisfies every criterion. Cost: one extra process per running job, and the
collector itself must be treated as a durable component (see limitations).

### C. Durable bounded spool, drained by the supervisor

Keep the durable spool but let the supervisor drain the pipe into it. This
improves durability and capping over the current implementation but **does not
fix the limitation**: the supervisor still owns the read end, so its death still
causes EPIPE/SIGPIPE. A spool alone has no reader while the supervisor is dead.

**Chosen: B**, with the spool from C as its storage layer. The collector is the
smallest additional component that makes the spool crash-independent; direct
redirection (A) cannot enforce a cap without inventing the same independent
consumer anyway.

## Architecture

```
supervisor process                 collector process (own session)
  launch()  ── creates pipe ─────► stdin = pipe read end
      │                                  │  BoundedSpool.append()
      ├── spawn, start_new_session ──────┼──► <job>.log       (0600, capped)
      │                                  └──► <job>.meta.json (0600, atomic)
      └── spawn worker, stdout = pipe write end
             │
             └──► worker (own session), stderr = stdout
```

After `launch()` returns, the supervisor closes both pipe descriptors. The
worker's fd 1/2 point at the pipe write end; the collector's fd 0 points at the
read end. The kernel keeps the pipe alive without the supervisor.

- **Job identity / no replay.** `launch` first creates
  `jobs/<job_id>.json` with `O_CREAT|O_EXCL`. A second launch of the same id —
  including one from a restarted supervisor — fails before spawning anything.
- **Single writer.** The collector takes `LOCK_EX|LOCK_NB` on
  `<job_id>.collector.lock`; a second collector exits with code 4. This is
  defence in depth behind the job record.
- **Bounded writer that never backpressures.** The collector keeps reading after
  the cap and counts discarded bytes. The worker never sees EPIPE because of
  storage policy and never blocks on a full pipe.
- **Finalization.** Only `read(2)` returning 0 (all write ends closed: the worker
  and any descendants that inherited stdout) triggers `finalize()`. Collector
  startup, supervisor death and supervisor restart never do.
- **Crash-safe metadata ordering.** When a write would cross the cap, truncation
  metadata is fsynced *before* the capped bytes are appended, so a crash cannot
  leave a full-looking log that claims to be complete.
- **UTF-8.** Appends carry a partial trailing character to the next read rather
  than writing it. At the cap, the write is trimmed back to the last complete
  character. Reads also never return a partial character: `next_offset` points at
  a character boundary.
- **Bounded validation of malformed input.** A strict incremental scanner
  classifies every byte as storable, invalid or an incomplete character before
  it reaches the log, so the carry buffer is an incomplete sequence and never
  more than 3 bytes. Invalid bytes (orphan continuations, overlong forms,
  surrogates, out-of-range leads, interrupted sequences) are rejected by maximal
  subpart and counted in `invalid_utf8_bytes`; they are never stored and never
  consume the cap. After the cap is reached the collector keeps reading *and
  still validates*, so accounting stays exact instead of assuming every later
  byte was a cap casualty.

### Output byte accounting

Every byte the collector reads lands in exactly one bucket:

```
received = stored_bytes + dropped_bytes + invalid_utf8_bytes   (after finalize)
```

`dropped_bytes` is *well-formed* output left out because of the cap;
`invalid_utf8_bytes` is input rejected by validation at any point, whether or
not the cap was already reached. Before finalization the difference is the
pending carry (0-3 bytes), which `finalize()` moves into `invalid_utf8_bytes`:
a trailing fragment can never be a complete character, because the only reason
to hold bytes is that they are an incomplete sequence.

## Run it

```bash
# supervisor stand-in: launches then sleeps, so it can be SIGKILLed
PYTHONPATH=. python -m experiments.crash_independent_output \
  --spool-dir /tmp/cio/spool run --job-id demo --max-bytes 1048576 \
  -- python3 -c 'print("hello", flush=True); import time; time.sleep(30)'

# restart-side read, from a completely fresh process
PYTHONPATH=. python -m experiments.crash_independent_output \
  --spool-dir /tmp/cio/spool read --job-id demo
PYTHONPATH=. python -m experiments.crash_independent_output \
  --spool-dir /tmp/cio/spool status --job-id demo

kill -9 <supervisor pid>   # collector and worker keep going
```

## Test evidence

```bash
PYTHONPATH=. python -m pytest experiments/crash_independent_output/tests -v
```

Real subprocess tests, no mocked processes:

1. `test_output_before_during_and_after_supervisor_sigkill` — worker prints
   `PHASE:before`; the test SIGKILLs the supervisor; while it is dead the worker
   writes 320 KiB (5× the pipe buffer) and sets a completion marker, proving the
   collector drained it; a fresh process reads the output; the worker then prints
   `PHASE:after` and exits. Asserts output from all three phases, exactly once,
   `finalized` false immediately after the kill and true only after EOF.
2. `test_output_exceeding_cap_is_bounded_truncated_and_utf8_safe` — a 200 KiB
   worker write against a 1000-byte cap with a 4-byte emoji crossing the
   boundary. Asserts the log is 998 bytes (valid UTF-8, no replacement chars),
   `dropped_bytes` accounts for every other byte, the worker still finishes, and
   metadata is finalized.
3. `test_same_job_id_cannot_execute_or_emit_output_twice` — duplicate `launch`
   and duplicate CLI `run` are refused; `ONCE` appears once.
4. `test_only_one_collector_can_write_a_job_spool` — a second collector exits 4
   and writes no metadata.
5. `test_spool_carries_a_split_utf8_character_across_appends` — a character split
   across appends is stored and read without replacement characters.
6. `test_malformed_continuation_chunks_do_not_grow_the_carry` — the reported
   defect: 64 × 64 KiB of `0x80` against a 1000-byte cap. Asserts the carry never
   exceeds 3 bytes, nothing is stored, `invalid_utf8_bytes` reaches 4 MiB, and no
   truncation is claimed.
7. `test_repeated_malformed_chunks_keep_cap_and_accounting` — 128 KiB of
   continuation bytes interleaved with valid output: the cap is still exactly
   filled, invalid and dropped bytes are counted separately, and
   `stored + dropped + invalid == received`.
8. `test_invalid_leading_and_continuation_bytes_are_classified` — orphan
   continuations, overlong leads, out-of-range leads, an interrupted sequence and
   a surrogate half, each with an exact invalid-byte count.
9. `test_split_character_survives_invalid_neighbours` — a valid 4-byte character
   split across appends between invalid bytes is stored and read whole.
10. `test_truncated_carry_is_counted_as_invalid_at_finalize` — a dangling
    incomplete character is charged to `invalid_utf8_bytes`, not lost silently.
11. `test_collector_drains_malformed_output_past_the_cap` — a real worker writes
    4 MiB of invalid bytes plus valid output against a 1000-byte cap; the worker
    still finishes (marker written), the collector finalizes, and the log holds
    exactly 1000 valid bytes.

## Production integration requirements: collector startup and storage failure

The prototype proves the architecture, but two collector failure paths must be
specified before it can be adopted.

### Collector startup

The collector must exist and own the pipe read end **before** the worker writes
its first byte, and the supervisor must not be a fallback reader.

- Create the job record with `O_EXCL`, start the collector with the pipe read
  end as fd 0 and a separate session, then close the read end in the
  supervisor. Only after the supervisor holds no pipe descriptor may the worker
  be spawned. If the worker is spawned first, a fast first write can hit EPIPE
  before the collector is scheduled.
- The collector must be durable before it is trusted: today `launch()` returns
  without any acknowledgement that the collector took the lock and wrote its
  record. Production should wait for a child-written `collector.json` (job id,
  collector pid, start time, `max_bytes`) or for a ready byte on a handshake
  pipe, with a timeout that aborts the launch. Otherwise a collector that dies
  in `exec` leaves a worker writing into a pipe with no reader.
- The launch record must not be the only evidence of who is collecting. Record
  the collector pid in the job row and, on supervisor restart, treat a job with
  `finalized: false`, a live worker and no matching live collector as
  `unknown`/quarantined; never re-run it and never declare its output complete.
- The collector itself needs supervision. `flock` guarantees a single writer,
  not availability: a restarted collector can adopt an existing spool only if
  finalization still depends solely on worker-pipe EOF. Watchdog restarts must
  be classed as capture gaps in the metadata (a monotonic `gap_count`, or the
  launch/restart timestamps), because bytes written while no collector owned
  the pipe are lost even though the worker may survive a brief burst that fits
  the pipe buffer.

### Storage failure

A storage error must degrade capture, not the worker. The collector currently
exits with code 3 on `SpoolError`/`OSError`; after that the pipe has no reader and
the worker blocks (or dies of EPIPE) as soon as the pipe buffer fills. That is
strictly worse than the supervisor-owned design it replaces, so production
needs an explicit policy:

- Treat `ENOSPC`, `EDQUOT`, read-only filesystems and permission failures as
  *degraded* capture, not as job failure: stop writing, keep draining and
discarding the pipe, record a durable `storage_error` plus the number of bytes
discarded while degraded in the metadata, and exit only when the pipe reaches
  EOF. The worker then always finishes, and the job result is marked
  `output_incomplete` rather than silently truncated.
- Prefer *reserving* space up front over discovering `ENOSPC` mid-write.
  `max_bytes` is a per-job budget, so a failed `posix_fallocate`/quota check at
  launch is a clean rejection before any worker starts.
- Keep the crash-safety ordering when degraded too: persist the error/degraded
  counters before discarding, so a crash cannot leave a log that looks complete.
- Make `EXIT_STORAGE` observable. The supervisor must read the collector exit
  status (or a durable error record) on restart, mark the job's output as
  incomplete, and surface it through the existing result API. An exit code that
  only lands in `<job>.collector.log` is not a report.
- Bound the collector's own footprint: one fsync pair per capped chunk and a
  bounded carry buffer (this prototype) keep a malicious worker from turning
  output capture into a memory or IO denial of service.

## Tradeoffs and limitations

- **The collector is a new unmanaged component.** If it is SIGKILLed or exits on
  a storage error, the worker blocks once the pipe fills or gets EPIPE. Production
  needs the collector supervised (or restarted with spool adoption) to be as
  durable as the supervisor itself. This prototype does not restart it; the
  startup and storage-failure requirements it must meet are listed above.
- **Invalid input is validated in Python, per chunk.** Strict incremental
  classification is cheap at 64 KiB reads but is not free; a C-level
  incremental decoder or an `errors="replace"`-based comparison would be faster
  if collection throughput ever matters. The bound (≤3 carry bytes, no growth
  with input) is the part that matters for correctness.
- **Malformed bytes are rejected, not rewritten.** Invalid input never reaches
  the log (a reader cannot see `U+FFFD` substitutions); the byte count is in
  `invalid_utf8_bytes`. If a consumer needs a lossless byte capture, bad bytes
  would need a separate raw sidecar.
- **One process per running job.** Simple and isolated, but process count and
  memory scale with concurrency. A single multiplexing collector is the obvious
  alternative if that cost matters; it is a larger change and reintroduces a
  shared failure domain.
- **Descriptor write window.** The job record is created before spawning but
  filled with PIDs afterwards. A supervisor SIGKILL between the two leaves a
  `launching` record plus live worker and collector. The record still prevents
  duplicate launch, but the worker PID is only discoverable from the process
  table / collector record. Production should write a child-side record (as the
  launch receipt does) or reconcile this window explicitly.
- **No exit code.** The collector observes output EOF, not `waitpid`; the worker
  exit status remains the supervisor's concern (and survives as a separate
  problem if the supervisor is dead). This prototype does not attempt to record
  it.
- **`finalized` means "all writers closed the pipe", not "job succeeded".** A
  worker that double-forks and closes stdout can look finalized while still
  running.
- **Output is still an unverified worker report.** Capping and UTF-8 handling do
  not add trust.
- **Local filesystem assumption.** `flock`, atomic `os.replace` and pipe
  semantics assume a local POSIX filesystem; network filesystems are out of
  scope.
- **No read API over the supervisor socket.** `read`/`status` are direct file
  reads in the prototype; production would keep the existing `result(offset)`
  protocol and point it at the spool.
- **Boundedness is per job, not per state directory.** `max_jobs × max_bytes`
  still needs an overall quota at the deployment level.
- **Signals.** `SIGKILL`/`SIGTERM` to the supervisor are safe; killing the
  supervisor's whole session or process group can still take the collector and
  worker down if they are not in their own sessions (they are here).

## Production adoption sketch (not implemented)

1. Keep `OutputStore` as the spool; it already has the cap, metadata and
   UTF-8-read semantics. Move the append/finalize path into a small
   `switchyard.supervisor.collector` entry point (one process per job).
2. Replace `Popen(stdout=PIPE, stderr=STDOUT)` + `_stream_pipe` with the pipe and
   collector spawn shown above; close both pipe fds in the supervisor.
3. Persist `collector_pid` in the job row; never finalize from `_monitor` or on
   restart. Read `finalized` from the spool metadata instead.
4. On restart, adopt the existing spool: `finalized: false` means the worker (or
   a descendant) may still be writing; absence of a collector with a live worker
   is an `unknown`/quarantined outcome, not a reason to re-run.
5. Add a supervisor-side watchdog for collectors, a launch handshake and a
   child-written collector record to close the descriptor window, plus the
   degraded-storage policy described above. Without those, a collector that
   cannot start or cannot write is still a silent capture outage.
