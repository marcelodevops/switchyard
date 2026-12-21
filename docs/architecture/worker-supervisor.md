# ADR-P1: Persistent worker supervisor

- **Status:** Accepted (prototype hardened and cross-platform CI verified; not yet integrated into production `switchyard`)
- **Branch:** `research/p1-worker-supervisor`, based on PR #3 head
  `222585383b464129cda55089c9bb638e4a746e0e` (`fix/p0-durable-dispatch`)
- **Prototype:** `experiments/supervisor/` (isolated; imports nothing from
  `switchyard` and is imported by nothing in `switchyard`)
- **Production owners:** Agy owns dispatch/job-storage/reconciliation; this ADR
  proposes a seam, it does not change their code.

---

## 1. Problem

PR #3 made dispatch jobs durable: a SQLite journal survives a server restart and
unresolved jobs are quarantined instead of replayed. What it did **not** change is
the lifetime coupling: the journal is owned by the MCP stdio server process, which
exists only while the client keeps it open.

Three concrete consequences, observed while using the bridge from Pipebridge:

1. **Closing the MCP client can end execution.** The jobs are `asyncio.Task`s in
   the server process; when the client disconnects, the server exits and the
   tasks/children are torn down with it.
2. **One client per database.** `JobStore` takes an exclusive `flock` for the life
   of the server and refuses a second owner. Two Codex/Desktop sessions cannot
   share one dispatch history; a second process just fails to start.
3. **Recovery is conservative but blunt.** After a crash, every `queued`/`running`
   row is marked `unknown` and its workspace is quarantined. That is the right
   safety default, but the *worker may still be running and writing* — the current
   design cannot tell "worker is alive" from "worker is gone", so it also cannot
   report progress, collect the rest of its output, or detect its eventual exit.

The goal is to separate **worker execution lifetime** from **MCP connection
lifetime** without introducing a distributed system.

### 1.1 A reproducible defect found while investigating (do not copy it)

PR #3's `JobStore` opens the *database file itself* with `os.open(...)` and takes
an `flock` on it, then hands the same path to `sqlite3.connect`. On the macOS host
used for this research, `flock` and SQLite's POSIX record locks share a lock space,
so the first `PRAGMA synchronous=FULL` fails with `database is locked`:

```
$ python - <<'EOF'
import fcntl, os, sqlite3, pathlib
p = pathlib.Path("/tmp/flocktest/jobs.sqlite3")
lock = os.fdopen(os.open(p, os.O_CREAT | os.O_RDWR, 0o600), "r+b")
fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
sqlite3.connect(p).execute("PRAGMA synchronous=FULL")
EOF
sqlite failed: database is locked
```

Consequence: at this commit, 12 tests in `tests/test_dispatch_tools.py` fail on
macOS (`PYTHONPATH=src ... pytest -q`), while Linux CI is presumably green. The
prototype therefore uses a **separate** `supervisor.lock` file and never locks the
database file. This is a one-line-shape fix in `JobStore`, but it is Agy's area, so
it is reported here and not patched.

---

## 2. Requirements (from the assignment)

| # | Requirement | Prototype answer |
|---|---|---|
| R1 | Worker outlives the submitting client | Workers run in their own POSIX session, output to files; client is stateless |
| R2 | Other clients can read a job | Any client with socket + token reads any job |
| R3 | Concurrent clients, one supervisor | One `asyncio` UDS server, one request per connection |
| R4 | Incremental output | Per-job log file + byte offsets (`result(offset=…)`) |
| R5 | Supervisor termination detectable | Socket refusal + heartbeat file + generation id |
| R6 | Identity not reducible to PID | `(pid, kernel start token, per-launch env tag)` verification |
| R7 | Never replay an uncertain job | Only verified-alive workers may be adopted; nothing is restarted |
| R8 | macOS and Linux | Darwin `ps`, Linux `/proc`; `LOCAL_PEERCRED` / `SO_PEERCRED` |
| R9 | Secure local communication | 0700 dir, 0600 socket/journal/token, kernel peer-uid check, random token |
| R10 | Non-blocking submit/poll | `submit` returns immediately; `result`/`wait` never block a worker |

---

## 3. Options considered

### A. Status quo: jobs live in the MCP server (PR #3)
- **Pros:** no new process, no new protocol; already durable on disk.
- **Cons:** fails R1 and R3 by construction; a disconnect is an execution event;
  a crash is only *detected later* by the next client, never *observed*.
- **Verdict:** rejected — this is the problem statement.

### B. Shared SQLite between independently started MCP servers
Each MCP client starts its own server process; all of them open the same SQLite
journal. A leader election / advisory lock decides who runs workers.
- **Pros:** keeps the existing process model and tool wiring; no new daemon.
- **Cons:** SQLite is a poor coordination primitive for "who owns this worker";
  N processes must poll for leadership; a crashed leader's workers must be
  classified by several nearly-simultaneous contenders; the "server" would still
  exit when its client disconnects, so monitoring and output collection stop.
  Requires WAL + busy timeouts and a rewrite of the journal semantics.
- **Verdict:** rejected — more failure modes than one extra process, and it does
  not satisfy R1/R4/R5 while any client is absent.

### C. Local supervisor process + Unix domain socket (chosen)
One long-lived supervisor per state directory owns the journal, the workers and a
UDS; MCP servers become stateless clients.
- **Pros:** exactly one writer to the journal; worker lifetime independent of every
  client; UDS gives kernel-attested peer credentials and filesystem permissions for
  free; a single place to enforce deadlines, heartbeats and identity; no new
  dependency (stdlib `asyncio`, `socket`, `sqlite3`, `tomllib`).
- **Cons:** one more process to start/stop/supervise; a local protocol to version;
  the supervisor itself can crash (recovery must stay conservative); macOS and
  Linux differ in process introspection and peer-credential APIs.
- **Verdict:** chosen. Simplest design that satisfies every requirement.

### D. Localhost HTTP instead of UDS
- **Pros:** language-agnostic, easy to debug with curl, works where UDS is awkward.
- **Cons:** TCP is reachable by *every* local user and any process that can guess a
  port; needs a bearer token as the only boundary; no kernel peer identity; port
  collisions; risk of accidental exposure through a proxy or port forward. UDS is
  strictly smaller attack surface for a same-host, same-user tool.
- **Verdict:** rejected. (Same request/response schema, so it remains a future
  transport option behind the same protocol version.)

### E. Broker / queue (Redis, NATS, ZeroMQ, RabbitMQ)
- **Pros:** mature delivery semantics, fan-out, remote clients.
- **Cons:** external dependency and a service to operate for a single-user laptop
  tool; violates "no unnecessary frameworks or distributed infrastructure";
  delivery guarantees are irrelevant when the worker **must not** be replayed.
- **Verdict:** rejected.

### F. One detached process per job, no central supervisor
`dispatch_submit` spawns a fully detached runner per job; state in SQLite.
- **Pros:** no long-lived daemon; job isolation.
- **Cons:** no shared concurrency control (workspace reservation becomes racy),
  each runner needs its own lock handling and recovery, and "list jobs / observe
  progress" needs a process registry — i.e. a weaker supervisor per job. Deadline
  enforcement, group cleanup and heartbeat would be duplicated N times.
- **Verdict:** rejected as the primary design; the prototype's detached worker
  model is a subset of it.

### G. Let `launchd` / `systemd --user` own the supervisor
- **Pros:** real service supervision, restart on crash, start at login.
- **Cons:** platform-specific unit files, and automatic restart turns a crash loop
  into a replay-ish loop unless recovery is already conservative (it is, but the
  process must still never relaunch workers). Adds a required installation step.
- **Verdict:** **complementary, not an alternative.** The prototype's `start/stop`
  CLI is the seam a LaunchAgent/unit file would call. Not implemented here;
  see §10.

---

## 4. Decision

Adopt option C: **a persistent local supervisor owning the journal, workers and a
Unix domain socket, with stateless clients**.

Design rules that make it safe:

1. **Workers are detached from every client and from the supervisor's lifetime.**
   `start_new_session=True` (own session/process group), stdout/stderr redirected to
   a per-job log file, no pipes. If the supervisor dies, a surviving worker keeps
   running and keeps writing to its log.
2. **One writer.** A supervisor holds `flock` on `supervisor.lock` for its whole
   life. A second supervisor refuses to start (`another supervisor owns this state
   directory`). The database file is never used as the lock file (§1.1).
3. **Clients are stateless.** Connect → one JSON line → one JSON line → close.
   A client crash, `SIGKILL`, or MCP session end is not an event the supervisor
   cares about.
4. **Recovery never replays.** At startup, each unresolved row is classified by
   *verified identity*, not by assumption: verified-alive → adopt and keep watching;
   anything else → `unknown`, workspace quarantined, output preserved.
5. **Every state change is committed before it is advertised**, and the workspace
   is released only after a committed terminal state. If a journal transition
   fails, the affected job's effective state is reported as `unknown` with
   `state_persisted: false` and `last_durable_state`, and quarantine is preserved.
6. **Operator-only reconciliation.** Quarantine release is never exposed on the
   client/MCP protocol; it requires a separate local administrative CLI holding
   the exclusive journal lock, SQLite health verification under that lock,
   documented evidence, and explicit operator attestation that the worker and
   its descendants have stopped.
7. **Durable workspace reservations.** Reservations are bound per-job in SQLite
   across `queued`, `running`, `unknown`, `interrupted`, and `orphaned` states,
   surviving any number of restarts until resolved or operator-reconciled.
8. **No automatic replay.** Uncertain, interrupted, and orphaned jobs are never
   automatically retried or resumed, and unverified process-group signalling is
   never performed on launch or identity failures.

Summary of accepted architectural decisions:
- **Persistent local supervisor** (single writer per state directory).
- **Unix domain socket transport** (`0600`, kernel peer-uid check + random token).
- **Operator-only reconciliation** (separate local administrative CLI).
- **Durable workspace reservations** (SQLite-backed, per-job quarantine).
- **No automatic replay** (fail-closed recovery with explicit reconciliation).

---

## 5. Components

```mermaid
flowchart LR
    subgraph clients["Clients (any number, short-lived)"]
        MCP1["MCP stdio server A<br/>(dispatch_tools today)"]
        MCP2["MCP stdio server B"]
        CLI["CLI / test client"]
    end

    subgraph sup["Supervisor process (one per state dir)"]
        SRV["UDS server<br/>one JSON line per connection"]
        AUTH["peer-uid + token check"]
        JM["Job manager<br/>reserve workspace, submit"]
        MON["Monitor tasks<br/>deadline, adoption, exit"]
        REC["Recovery<br/>on startup only"]
        HB["Heartbeat writer<br/>(atomic rename)"]
        JN["Journal (SQLite)<br/>jobs, events, generations"]
        LOCK["flock supervisor.lock"]
    end

    subgraph disk["State directory (0700)"]
        SOCK["supervisor.sock (0600)"]
        TOK["token (0600)"]
        DB["journal.sqlite3 (0600)"]
        LOGS["logs/&lt;job_id&gt;.log (0600)"]
        BEAT["heartbeat.json"]
    end

    subgraph workers["Worker process groups (own session)"]
        W1["worker pid=pgid<br/>stub / agy / codex"]
        W2["descendant<br/>(same group)"]
    end

    MCP1 --> SOCK
    MCP2 --> SOCK
    CLI --> SOCK
    SOCK --> AUTH --> SRV --> JM
    JM --> JN
    JN --> DB
    JM --> MON
    REC --> JN
    MON --> W1
    W1 --- W2
    W1 -->|stdout+stderr| LOGS
    HB --> BEAT
    LOCK --- DB
    AUTH -.->|uid must match| TOK
```

### 5.1 Job state machine

```mermaid
stateDiagram-v2
    [*] --> queued: journal commit (before launch)
    queued --> running: child spawned + identity recorded
    queued --> unknown: crash before identity recorded
    running --> succeeded: exit code 0 (supervisor is the parent)
    running --> failed: exit code != 0, or deadline + verified group kill
    running --> unknown: identity unverifiable / journal write failed
    running --> running: adopted after restart (identity verified)
    running --> unknown: adopted worker exits (exit status unknowable)
    unknown --> unknown: operator acknowledge (releases quarantine)
    succeeded --> [*]
    failed --> [*]
    unknown --> [*]: acknowledge / forget
```

`unknown` is terminal and **quarantines the workspace**. `succeeded`/`failed` release
it. `forget` is allowed only for terminal jobs; `acknowledge` is the explicit,
recorded operator statement that an unresolved outcome was inspected — it releases
the workspace without rewriting history.

---

## 6. Communication

### 6.1 Transport and framing

Unix domain socket, one request per connection:

```json
{"v":1,"op":"submit","args":{"worker":"stub","workspace":"pipebridge","prompt":"..."},"token":"<64 hex>"}
{"ok":true,"result":{"job_id":"…","state":"running","deadline_at":1765…}}
{"ok":false,"error":{"code":"workspace_busy","message":"…"}}
```

- Request cap: 64 KiB; prompt cap: 32 KiB UTF-8.
- Operations: `ping`, `targets`, `submit`, `result`, `list`, `wait`, `acknowledge`,
  `stop`. The prototype deliberately has **no cancel** (§10).
- `wait` is a bounded long-poll (≤30 s) inside the supervisor; `submit` and
  `result` never wait for a worker.
- Socket path is capped at 100 bytes (`sun_path` is 104 on macOS); this is validated
  at startup because a long `~/Library/...` path silently breaks bind.

### 6.2 Submit / poll sequence

```mermaid
sequenceDiagram
    participant C1 as Client A (MCP)
    participant S as Supervisor
    participant J as Journal
    participant W as Worker group

    C1->>S: submit(worker, workspace, prompt)
    S->>S: check config, workspace free, capacity
    S->>J: INSERT job (state=queued)
    S->>W: spawn(argv, cwd=root, own session, log file)
    S->>J: UPDATE running + (pid, start token, tag, pgid)
    S-->>C1: {job_id, state:"running"}
    Note over C1: client exits / disconnects
    W-->>W: keeps executing, writes log
    C2->>S: result(job_id, offset=0)
    S->>J: SELECT job
    S-->>C2: state, output_chunk, next_offset, history
    W-->>S: exit (supervisor is the parent)
    S->>J: UPDATE succeeded/failed (commit)
    C2->>S: result(job_id, offset=N)
    S-->>C2: terminal state + remainder
```

### 6.3 Supervisor crash and restart

```mermaid
sequenceDiagram
    participant C as Client
    participant S1 as Supervisor (gen 1)
    participant W as Worker
    participant S2 as Supervisor (gen 2)

    C->>S1: submit
    S1->>W: spawn (own session)
    S1--xS1: SIGKILL (crash)
    Note over C: ping fails → SupervisorUnavailable<br/>heartbeat frozen (hint, not proof)
    W-->>W: still running, still writing log
    S2->>S2: acquire supervisor.lock (succeeds only if gen 1 is gone)
    S2->>S2: verify(pid, start token, tag)
    alt identity verified
        S2->>W: (no signal, no respawn) poll liveness until exit
        S2->>S2: mark unknown, output preserved, workspace quarantined
    else unverified
        S2->>S2: mark unknown immediately, quarantine, never replay
    end
    C->>S2: result(job_id) → unknown + full log
```

---

## 7. Identity, process groups, heartbeats, output

### 7.1 Durable process identity (R6)

A PID is recorded, but a PID alone is never evidence. The supervisor records a
`ProcessIdentity`:

| Fact | Darwin | Linux |
|---|---|---|
| pid | `getpid`/`Popen.pid` | same |
| kernel start token | `ps -p PID -o lstart=` | field 22 of `/proc/PID/stat` |
| launch tag | `SWITCHYARD_SUPERVISOR_TAG=<random 128-bit>`, read back via `ps -p PID -Eww -o command=` | same, read via `/proc/PID/environ` |

`verify()` requires all three to match. Why all three:

- The start token defeats **PID reuse** — a different process has a different start
  time, so the recorded identity is not re-identified.
- The start token has second-level granularity on Darwin, so a PID reused *within
  the same second* is theoretically indistinguishable by time alone. The random
  per-launch environment tag closes that window: the reused process does not carry
  our tag.
- Verification **fails closed**: a zombie, an unreadable environment
  (`PermissionError`, hardened runtime, another uid) or a missing `ps` all yield
  "unverified", which recovery maps to `unknown` — never adoption, never replay.

Verified locally: `tests/test_identity.py` (wrong start token rejected, wrong tag
rejected, exited process not capturable) and
`test_pid_alone_does_not_establish_process_identity`, which plants a journal row
pointing at the *test process's own live PID* with a forged start token/tag and
proves the supervisor does not adopt it and does not signal it.

Residual limits: this is an integrity check for a single-user tool, not a security
boundary against the same user (that user can set the same environment variable);
and a process that deliberately `exec`s a different program keeps its pid, start
token **and** environment — so "alive" does not mean "still the worker we expect".

### 7.2 Process groups and descendants (R7 support)

- Launch uses `start_new_session=True`; the child is session and group leader, so
  `pgid == pid`.
- Deadline and shutdown signals go to the **group** (`os.killpg`): the stub's
  grandchild dies with it, verified by `test_deadline_terminates_the_whole_worker_group`.
- Before `killpg`, the recorded identity must still verify — a reused `pgid` must
  never be signalled.
- **Bounded drain grace:** after a worker exits, a short-lived helper child may
  still be terminating in the group. The online drain check is nonblocking: it
  records a 2 s deadline and the periodic recovery loop rechecks each group until
  it drains. Descendants still present after that deadline keep the job
  `orphaned` and the workspace quarantined.
- **Not tracked:** a descendant that calls `setsid` (or is reparented and changes
  its group) escapes the group. Full descendant tracking would need a macOS-only
  process-tree walk or a Linux cgroup; neither is in this prototype, and no
  `setsid`-escaping worker is claimed to be contained.

### 7.3 Heartbeats and deadlines

- **Supervisor heartbeat:** atomic `heartbeat.json` every 250 ms with generation,
  pid, start token, state and uptime. Clients treat it as a *hint*: a frozen
  heartbeat says "the supervisor stopped updating", not "the worker stopped".
  The authoritative liveness check is a `ping` on the socket.
- **Worker liveness:** each `result`/`wait` payload reports `worker_alive` from
  `verify()`, and the deadline monitor polls adoption identity every 200 ms.
- **Execution deadline:** per-worker `timeout` fixed at submit time and persisted.
  On expiry the supervisor SIGTERMs the group, waits 2 s, SIGKILLs, and only
  reports `failed` if the group is **verified empty**; otherwise `unknown`.
- **Not implemented:** stall detection (no output for N seconds). A worker that is
  alive but wedged burns its deadline; that is the accepted cost of not killing on
  guesswork.

### 7.4 Incremental output and checkpoints

- stdout+stderr go to `logs/<job_id>.log` (0600), opened by the supervisor and
  inherited by the worker. There is no pipe, so **a crash loses nothing**: bytes
  written while the supervisor was dead are still on disk.
- Clients read by byte offset: `result(job_id, offset)` returns `output_chunk`,
  `next_offset`, `total_bytes`, `has_more`. Offsets are byte offsets; text is
  decoded with `errors="replace"`, so callers should advance by `next_offset`,
  not by `len(chunk)`.
- **Checkpoint** in this design means *journal state + output file offset*, not
  mid-task semantic checkpoints: there is no way to resume a worker's reasoning.
  A restarted supervisor can replay the transcript so far but cannot claim progress
  inside the worker.
- Trade-off: no backpressure and no hard size cap (the file grows until the worker
  exits). Production must add rotation and a cap; PR #3's 64 KiB result cap becomes
  a *read* limit here, not a write limit.

---

## 8. Security boundary

| Control | Implementation | What it stops |
|---|---|---|
| Directory | `0700`, mode checked at startup | Other local users listing/creating entries |
| Socket | `0600`, `chmod` immediately after bind | Other users connecting |
| Peer uid | `LOCAL_PEERCRED` (Darwin) / `SO_PEERCRED` (Linux); mismatch or unreadable → reject | Same-user-only client set, even if the socket mode were wrong |
| Token | 32 random bytes, file `0600`, rotated per supervisor start, checked with `hmac.compare_digest` | Stale/duplicated clients; defence in depth for the socket mode |
| Journal / log / heartbeat / lock | `0600` files | Other users reading prompts, output, PIDs |
| Input validation | version, op allow-list, per-op argument typing, 64 KiB request cap, 32 KiB prompt cap, JSON only (never a shell) | Malformed or oversized requests, shell injection in prompt transport |
| Execution selection | worker binary + argv come **only** from the operator's TOML at startup; a request names a worker and a workspace alias | Clients cannot choose executables, cwd, env or flags |

Non-goals and residual risk:

- **Not a sandbox.** The worker keeps its credentials, network and filesystem
  rights; cwd is context only. Unchanged from PR #3.
- Peer-uid is process-level, not session-level: any process running as the same
  user can read the token and use the supervisor. That is the intended trust unit.
- The socket directory must be on a local filesystem. `flock`/socket semantics over
  NFS/SMB are untested and unsupported.
- Worker output is an **unverified report** (`verified: false`); it is data, not
  instructions. Prompt/response injection is unchanged by this architecture.

---

## 9. What the isolated experiments demonstrate

Harness: real supervisor processes, real UDS, real stub executables
(`experiments/supervisor/stub_worker.py`), no model, no network, no Pipebridge.

```
$ python -m pytest experiments/supervisor/tests -q
31 passed
```

| Criterion | Test | Evidence |
|---|---|---|
| 1. Worker survives submitting client disconnect | `test_worker_continues_after_submitting_client_process_disconnects` | Submitting CLI process exits; job reaches `succeeded`, marker shows exactly one launch |
| 1′. Worker survives supervisor *shutdown* | `test_graceful_shutdown_keeps_worker_running_and_next_supervisor_adopts` | After `stop`, worker pid is alive; new generation adopts it |
| 2. Second client reads status | `test_second_client_reads_status_of_another_clients_job` | Fresh client object reads another client's job, targets and final state |
| 3. Concurrent clients, one supervisor | `test_multiple_clients_talk_to_one_supervisor_concurrently` | 6 clients in a thread pool; supervisor pid unchanged; 6 distinct jobs |
| 4. Incremental output | `test_worker_output_is_collected_incrementally` | Multiple distinct `total_bytes`, chunks concatenate to the full log exactly once |
| 5. Supervisor termination detectable | `test_supervisor_crash_is_detectable_and_job_is_not_replayed` | `SIGKILL` → `ping` raises `SupervisorUnavailable`; heartbeat age available; worker still alive |
| 6. PID alone insufficient | `test_pid_alone_does_not_establish_process_identity`, `tests/test_identity.py` | Forged row with a live PID is `unknown`, not adopted, not signalled; wrong tag/start token fail verification |
| 7. No uncertain job replayed | same crash test + graceful-stop test | Launch marker contains exactly one line after restart; workspace stays `workspace_busy` until explicit `acknowledge` |

Additional evidence: `test_deadline_terminates_the_whole_worker_group` (SIGTERM
ignored → 2 s grace → SIGKILL → group and grandchild verifiably gone),
`test_socket_permissions_and_token_boundary` (0700/0600 modes, wrong token rejected,
kernel peer uid readable), `test_second_supervisor_cannot_own_the_same_state_dir`
(exit 2, "another supervisor"), `test_wait_returns_promptly_while_the_worker_is_still_running`
(non-blocking submit, bounded `wait`, typed errors).

### 9.1 Failure matrix (crash points)

| Crash moment | Durable row | Next supervisor | Replay? |
|---|---|---|---|
| Before `INSERT` | none | nothing to recover | n/a |
| After `INSERT queued`, before spawn | `queued` | `unknown` ("launch state ambiguous") | **no** |
| After spawn, before identity commit | `queued` | `unknown`; the child may still run (log grows) | **no** |
| After identity commit | `running` + identity | adopt if verified, else `unknown` | **no** |
| After worker exit, before terminal commit | `running` | identity fails → `unknown` (output intact) | **no** |
| After terminal commit | terminal | returned as recorded | n/a |
| Journal write failure during run | `running`/`queued` | `unknown`, journal marked unhealthy, new submits refused | **no** |

The `queued`-after-spawn row is the one case where the design is *conservative in
the wrong direction*: a worker may still be running while the supervisor cannot
prove it. It stays quarantined, no output is lost because the log file exists, and
an operator can `acknowledge`. Production can shrink this window with a launch
record written by the child itself (the child's first act writes its pid/tag to a
per-job "launch receipt"); that is proposed, not implemented.

---

## 10. Explicitly unverified

- **Linux is untested here.** `/proc/<pid>/stat`, `/proc/<pid>/environ` and
  `SO_PEERCRED` are implemented per documented layouts but were not exercised on a
  Linux host in this session. CI on `ubuntu-latest` should run
  `experiments/supervisor/tests` before anyone relies on it.
- **MCP integration is not prototyped.** `dispatch_tools` was not modified; the
  criterion "the *submitting client* disconnects" is demonstrated with a real client
  process, not with a real stdio MCP session. Bridging it is a small adapter (§11).
- **`launchd` / `systemd --user` ownership is not implemented**; `start`/`stop`/
  `status` are the seams such a unit would call.
- **No real AI worker was executed.** Prompt transport, JSON/JSONL parsing and
  provider auth are untouched; the supervisor only spawns argv.
- **Escaped descendants** (`setsid`, group change, double fork) are not tracked or
  killed.
- **Remaining production requirements before rollout:**
  - **Launch receipts:** child-written `(pid, start, tag)` before execution to
    close the ambiguous `queued`-after-spawn window.
  - **Bounded output storage:** log rotation and per-job output size caps.
  - **Cross-supervisor workspace exclusion:** preventing two supervisors with
    different state directories from concurrently owning the same workspace.
  - **Escaped descendants:** stronger OS containment (`cgroups` / `launchd`
    job tracking) beyond single-session process groups.
  - **Real worker integration:** adapting Codex, AGY, Copilot, Qoder, and
    OpenCode workers and running live Pipebridge verification.
- **No cancellation, no stall watchdog, no journal rotation, no output size cap.**
- **Deadlines use wall-clock time**, so a clock jump can fire early/late.
- **Heartbeat staleness is not proof of supervisor death** (a wedged process may
  still hold the lock); `ping` + `flock` are the authoritative signals.
- **Timing-based tests** (SIGTERM grace, adoption polls) can be slow or flaky on a
  loaded CI runner.
- **macOS flock/SQLite interaction** (§1.1) was reproduced on one host/OS version;
  the general claim "flock and POSIX locks share a space on macOS" should be
  treated as observed, not as a platform guarantee.

---

## 11. Incremental production plan

Constraints: Agy owns `dispatch_tools`, `job_store` and reconciliation; no behavior
change for existing clients until each stage lands behind a flag.

**Stage 0 — Fix the lock file (Agy, tiny).**
Move `JobStore`'s `flock` to a sibling `.lock` file and keep chmod 0600 checks.
This unblocks macOS and is independent of the rest of this ADR. Re-run
`tests/test_dispatch_tools.py` on macOS.

**Stage 1 — Scaffolding without behavior change.**
Add `src/switchyard/supervisor/` (protocol, identity, journal, runtime, server)
derived from `experiments/supervisor/`, with the same tests moved under `tests/`.
Nothing imports it yet; `experiments/` stays as the reference implementation and is
deleted at the end of the migration.

**Stage 2 — Supervisor owns the journal.**
Reuse the PR #3 schema (jobs/transitions) plus `supervisor_generation`, `log_path`,
`pgid`, `worker_pid`, `worker_start`, `worker_tag`, `acknowledged`. Recovery moves
from `DispatchBridge.__init__` into the supervisor. Publish `dispatch_jobs`-style
listing and `acknowledge`. Keep `DispatchBridge` intact as the fallback path.

**Stage 3 — MCP server becomes a thin client.**
`dispatch_tools` keeps its tool names, annotations and instruction text but talks to
the supervisor: `dispatch_targets` → `targets`, `dispatch_submit` → `submit`,
`dispatch_result` → `result` (plus offset), `dispatch_jobs` → `list`,
`dispatch_result(forget=true)` → `forget`. Add `--supervisor-socket` and a
`--no-supervisor` escape hatch to the existing in-process mode. MCP clients that
never reconnect cannot lose jobs, because the server no longer holds any.

**Stage 4 — Worker launch ownership.**
Today each `Worker.execute` spawns its own child (pipes, per-adapter group/timeout
logic). Give the CLI adapters a `build_command(prompt) -> argv` (plus a stdio/JSONL
mode flag) so the supervisor owns spawning, identity, group, deadline and output
files. Keep `Worker.execute` for the HTTP/mock workers. This is the largest change
and should be per-adapter, starting with AGY and Codex.

**Stage 5 — Migration and rollout.**
One-time journal migration (existing rows are terminal/`unknown`; they can be
copied as-is with `acknowledged=0`). Run both servers side by side while AGY/Codex
smoke tasks are repeated on disposable worktrees. Rollout gate: Linux + macOS CI
green including crash-injection tests, then a live stub dispatch, then a live Codex
and AGY read-only task, each confirmed by an independent worktree check.

**Stage 6 — Operational polish (only if used daily).**
LaunchAgent/systemd unit; log rotation and a size cap; optional cancel; stall
watchdog; `fsync` policy review.

---

## 12. Open questions for reviewers

1. **Ownership unit:** per-user single supervisor (current) or per-config-file
   (allows parallel workspaces under different operators)? A second supervisor with
   a different state dir is already possible; the MCP layer must be told which to
   use.
2. **`acknowledge` semantics:** is an operator statement enough to release a
   quarantined workspace, or should release require a worktree inspection command
   (e.g. `git status --porcelain` unchanged)? PR #3 deliberately has no release path.
3. **Adoption vs. conservatism:** adopting a verified-alive worker preserves output
   and observability but cannot know its exit code. Is "adopt, then report
   `unknown`" better than "declare `unknown` immediately"? The prototype argues yes
   (the job's work and log continue), but it keeps a workspace busy longer.
4. **Launch receipt:** should the child itself write `(pid, start, tag)` to its log
   as its first action, closing the ambiguous `queued`-after-spawn window?
5. **Transport:** is UDS-only acceptable for the MCP story, given that a cloud
   ChatGPT session cannot reach a local socket anyway (same limitation as today's
   stdio server)?
