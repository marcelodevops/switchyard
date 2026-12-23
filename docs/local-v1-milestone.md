# First working version — local Switchyard v1

The first working local build is [`e479405`](https://github.com/marcelodevops/switchyard/commit/e479405326fffdb4260b296ff06f938524794de8), the merge of [PR #42](https://github.com/marcelodevops/switchyard/pull/42). “Local v1” names the acceptance milestone. The package version at that revision is `0.1.0`.

## Verified workflow

Use the [local supervisor and MCP runbook](local-agy-setup.md) for setup and the tested worker configurations. The local helper generates an Agy configuration by default. Supply `--workers-config` to configure Codex or OpenCode. Use a private supervisor state directory, enable guardian-backed dispatch, and give each concurrently running job its own Git worktree.

| Worker | Live acceptance evidence |
| --- | --- |
| Agy | Two-worktree relative-path isolation and a gated supervisor restart passed on `a5a5373` with `--no-server`. |
| Codex | Worktree isolation and normal process-group drain passed on `23155c5`. A gated restart recovered the original job with finalized output and released the workspace after the process group drained. |
| OpenCode | Worktree isolation passed on `23155c5` with `--standalone` and `nvidia/qwen/qwen4-35b-a3b`. The gated wrapper survived the supervisor restart and launched OpenCode after the replacement was ready. A crash during an active model session remains untested. |

The restart runs observed quarantine while the outcome was unresolved, then recovered exit code and finalized output through MCP. Resubmitting the same request and idempotency key against the retained journal returned the original job ID with one launch recorded.

## Parallel delivery acceptance

The live batch used `python -m switchyard.supervisor.local parallel` on `e479405`. One supervisor observed both distinct jobs running in a single job-list response. Both jobs succeeded with finalized output. The batch took **50.416 seconds** from dispatch to completion. Review and test time are outside that measurement.

| Backlog task | Worker | Project tests reported after inspecting the changes |
| --- | --- | --- |
| Helmgen CLI directory input validation | Agy | 171 passed, including two new directory-input regressions |
| AEGIS verify-action path containment | Codex | 13 guardrail tests and 4 AEG-104 tests passed |

The batch report and both job IDs were retained with the pilot evidence. [Production CI](https://github.com/marcelodevops/switchyard/actions/runs/51265741147) and [prototype CI](https://github.com/marcelodevops/switchyard/actions/runs/51265741314) passed at the baseline commit.

## Operating boundaries

- The supervisor records process outcomes. Review the worktree diff and run the project's tests to verify deliverables independently.
- A worktree sets the worker's starting directory. Filesystem confinement depends on the worker's own sandbox and permissions.
- Unresolved outcomes can leave a workspace quarantined. Use the runbook's reconciliation procedure after confirming the worker has stopped.
- Freebuff `0.2.38` remains interactive. Use a human-triggered inbox/outbox handoff until a supported unattended interface is verified.
