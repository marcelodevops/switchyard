#!/usr/bin/env python3
"""Recovery resolver: turn durable records into one worker-exit verdict.

The resolver is the read side of the experiment.  A restarted supervisor never
calls ``waitpid`` for a worker it did not start; it asks this module instead.
Everything it returns is derived from evidence that was published durably, and
every gap or contradiction is answered with ``unknown`` - never with success.

Verdicts and what they mean:

============================  =============================================
``succeeded``                 execution was confirmed and the worker exited ``0``
``failed``                    execution was confirmed and the worker exited
                              non-zero
``signalled``                 execution was confirmed and the worker was killed
                              by a signal (never success, whatever the output
                              said)
``exec_refused``              the worker command could not be executed; the
                              worker task never ran
``refused``                   the guardian refused the launch at preflight and
                              recorded the refusal; no worker was started
``pending``                   launch/exec evidence is valid and the guardian is
                              verifiably alive, but no terminal record exists
                              yet.  Output may already be closed; that is not
                              evidence of anything
``unknown``                   evidence is missing, unconfirmed or contradicts
                              itself, the guardian is gone without recording
                              an exit outcome, or execution is ``ambiguous``.
                              Quarantine, never replay
============================  =============================================

Execution is a claim that needs a witness, not a verdict derived from a closed
pipe.  An exec record says ``confirmed`` only when the pipe closed while the
child was still alive, or when the child exited normally (its only pre-exec exit
path reports an errno first).  A child that died noiselessly keeps its exec
record ``ambiguous``: the exit record still holds the witnessed termination, but
nothing is entitled to attribute that termination to a worker task, so the
verdict is ``unknown``.

``unknown`` is the only verdict for a job whose setup cannot be bound to the
persisted expectation: the expectation is the authority, and a record cannot
authenticate itself any more than a launch receipt can.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
import json
from pathlib import Path
import sys

from experiments.exit_guardian import evidence, identity

PENDING = "pending"
SUCCEEDED = "succeeded"
FAILED = "failed"
SIGNALLED = "signalled"
EXEC_REFUSED = "exec_refused"
REFUSED = "refused"
UNKNOWN = "unknown"

#: Verdicts backed by durable evidence.  ``pending`` and ``unknown`` are not.
EVIDENCE_STATES = frozenset({SUCCEEDED, FAILED, SIGNALLED, EXEC_REFUSED, REFUSED})


@dataclass(frozen=True)
class Resolution:
    state: str
    detail: str = ""
    exit_code: int | None = None
    signal: int | None = None
    execve: str | None = None
    guardian_alive: bool = False
    binding: dict = field(default_factory=dict)
    evidence: dict = field(default_factory=dict)

    @property
    def resolved(self) -> bool:
        return self.state in EVIDENCE_STATES

    def to_dict(self) -> dict:
        return {
            "state": self.state,
            "detail": self.detail,
            "exit_code": self.exit_code,
            "signal": self.signal,
            "execve": self.execve,
            "guardian_alive": self.guardian_alive,
            "binding": self.binding,
            "evidence": self.evidence,
        }


def _unknown(detail: str, **kwargs) -> Resolution:
    return Resolution(UNKNOWN, detail, **kwargs)


def _pending(detail: str, **kwargs) -> Resolution:
    return Resolution(PENDING, detail, **kwargs)


def _valid_identity(value) -> bool:
    if not isinstance(value, dict):
        return False
    pid = value.get("pid")
    token = value.get("start_token")
    return (
        isinstance(pid, int) and pid > 0
        and isinstance(token, str) and bool(token)
    )


def _binding_mismatch(payload: dict, expectation: dict, kind: str) -> str | None:
    """Compare a record's envelope against the persisted expectation."""
    for key in ("job_id", "launch_tag", "launch_generation"):
        if payload.get(key) != expectation.get(key):
            return f"the {kind} record disagrees with the persisted expectation on {key}"
    return None


def _binding(expectation: dict) -> dict:
    return {
        "job_id": expectation.get("job_id"),
        "launch_tag": expectation.get("launch_tag"),
        "launch_generation": expectation.get("launch_generation"),
    }


def _refusal_matches(payload: dict, expectation: dict) -> bool:
    return _binding_mismatch(payload, expectation, "refusal") is None


def _simplify(payload: dict | None) -> dict | None:
    if payload is None:
        return None
    return {
        key: payload.get(key) for key in (
            "kind", "job_id", "launch_tag", "launch_generation", "guardian",
            "worker", "execve", "basis", "errno", "errno_name", "termination",
            "worker_log_bytes", "killed_by_guardian", "stage", "reason",
            "recorded_at",
        ) if key in payload
    }


def resolve(state_dir: Path, job_id: str) -> Resolution:
    """Classify the outcome of ``job_id`` from durable evidence only."""
    state_dir = Path(state_dir).expanduser().resolve()
    if not evidence.valid_job_id(job_id):
        return _unknown(f"job id {job_id!r} cannot name evidence")

    expectation_verdict = evidence.read(
        evidence.expectation_path(state_dir, job_id),
        kind=evidence.KIND_EXPECTATION,
    )
    if not expectation_verdict.ok:
        return _unknown(
            f"the persisted launch expectation is not usable"
            f" ({expectation_verdict.state}): {expectation_verdict.detail}"
        )
    expectation = expectation_verdict.payload
    if expectation.get("job_id") != job_id:
        return _unknown("the persisted expectation names a different job")
    binding = _binding(expectation)
    audit = {"expectation": _simplify(expectation)}

    launch_verdict = evidence.read(
        evidence.launch_path(state_dir, job_id), kind=evidence.KIND_LAUNCH
    )
    refusal_verdict = evidence.read(
        evidence.refusal_path(state_dir, job_id), kind=evidence.KIND_REFUSAL
    )
    audit["launch"] = _simplify(launch_verdict.payload)
    audit["refusal"] = _simplify(refusal_verdict.payload)

    if refusal_verdict.ok and launch_verdict.ok:
        return _unknown(
            "the job has both a refusal and a launch record; the evidence"
            " contradicts itself",
            binding=binding, evidence=audit,
        )
    if not launch_verdict.ok:
        if refusal_verdict.ok and _refusal_matches(refusal_verdict.payload, expectation):
            return Resolution(
                REFUSED,
                "the guardian refused the launch at preflight; no worker task ran",
                binding=binding, evidence=audit,
            )
        if refusal_verdict.ok:
            return _unknown(
                "the refusal record disagrees with the persisted expectation",
                binding=binding, evidence=audit,
            )
        return _unknown(
            f"the launch is not established ({launch_verdict.state}):"
            f" {launch_verdict.detail}",
            binding=binding, evidence=audit,
        )

    launch = launch_verdict.payload
    mismatch = _binding_mismatch(launch, expectation, "launch")
    if mismatch is not None:
        return _unknown(mismatch, binding=binding, evidence=audit)
    if launch.get("worker_argv_sha256") != expectation.get("worker_argv_sha256"):
        return _unknown(
            "the launch record's worker command digest differs from the"
            " persisted expectation",
            binding=binding, evidence=audit,
        )
    guardian = launch.get("guardian")
    if not _valid_identity(guardian):
        return _unknown(
            "the launch record does not carry a complete guardian identity",
            binding=binding, evidence=audit,
        )
    guardian_alive = identity.same_process(guardian["pid"], guardian["start_token"])

    exec_verdict = evidence.read(
        evidence.exec_path(state_dir, job_id), kind=evidence.KIND_EXEC
    )
    audit["exec"] = _simplify(exec_verdict.payload)
    if not exec_verdict.ok:
        detail = f"exec evidence is not established ({exec_verdict.state}): {exec_verdict.detail}"
        if exec_verdict.state in (evidence.MISSING, evidence.UNCONFIRMED) and guardian_alive:
            return _pending(detail, guardian_alive=True, binding=binding, evidence=audit)
        return _unknown(detail, binding=binding, evidence=audit)

    exec_record = exec_verdict.payload
    mismatch = _binding_mismatch(exec_record, expectation, "exec")
    if mismatch is not None:
        return _unknown(mismatch, binding=binding, evidence=audit)
    if exec_record.get("guardian") != guardian:
        return _unknown(
            "the exec record names a different guardian than the launch record",
            binding=binding, evidence=audit,
        )
    execve = exec_record.get("execve")
    basis = exec_record.get("basis")
    allowed = evidence.EXEC_BASES.get(execve) if isinstance(execve, str) else None
    if allowed is None:
        return _unknown(
            f"the exec outcome {execve!r} is not a recognized value",
            guardian_alive=guardian_alive, binding=binding, evidence=audit,
        )
    if not isinstance(basis, str) or basis not in allowed:
        return _unknown(
            f"the exec record claims {execve!r} on a contradictory basis"
            f" {basis!r}",
            guardian_alive=guardian_alive, binding=binding, evidence=audit,
        )
    if execve == evidence.EXECVE_REFUSED:
        if evidence.read(evidence.exit_path(state_dir, job_id), kind=evidence.KIND_EXIT).ok:
            return _unknown(
                "an exit record exists for a worker whose execve was refused",
                guardian_alive=guardian_alive, binding=binding, evidence=audit,
            )
        return Resolution(
            EXEC_REFUSED,
            "the worker command could not be executed; the worker task never ran",
            execve=execve,
            guardian_alive=guardian_alive,
            binding=binding, evidence=audit,
        )
    if execve == evidence.EXECVE_AMBIGUOUS:
        # Execution was never confirmed, so no exit status may be attributed to
        # the worker.  The termination is still reported - it was witnessed -
        # but only as preserved evidence, never as this job's outcome.
        observed = evidence.read(
            evidence.exit_path(state_dir, job_id), kind=evidence.KIND_EXIT
        )
        audit["exit"] = _simplify(observed.payload)
        detail = (
            f"execution is ambiguous ({basis}): the exec pipe closed without"
            " proving the worker command was entered"
        )
        termination = (
            observed.payload.get("termination")
            if observed.ok and isinstance(observed.payload, dict) else None
        )
        if isinstance(termination, dict):
            detail += (
                f"; the observed termination ({termination.get('outcome')}"
                f" {termination.get('signal') or termination.get('exit_code')})"
                " is preserved but cannot be attributed to the worker task"
            )
        return _unknown(
            detail, execve=execve, guardian_alive=guardian_alive,
            binding=binding, evidence=audit,
        )
    worker = exec_record.get("worker")
    if not _valid_identity(worker):
        return _unknown(
            "the exec record does not carry a complete worker identity",
            guardian_alive=guardian_alive, binding=binding, evidence=audit,
        )

    exit_verdict = evidence.read(
        evidence.exit_path(state_dir, job_id), kind=evidence.KIND_EXIT
    )
    audit["exit"] = _simplify(exit_verdict.payload)
    if not exit_verdict.ok:
        detail = f"exit evidence is not established ({exit_verdict.state}): {exit_verdict.detail}"
        if exit_verdict.state in (evidence.MISSING, evidence.UNCONFIRMED) and guardian_alive:
            return _pending(
                detail, execve=execve, guardian_alive=True,
                binding=binding, evidence=audit,
            )
        return _unknown(
            f"{detail}; the guardian is gone, so no terminal outcome can arrive",
            execve=execve, binding=binding, evidence=audit,
        )

    exit_record = exit_verdict.payload
    mismatch = _binding_mismatch(exit_record, expectation, "exit")
    if mismatch is not None:
        return _unknown(mismatch, execve=execve, binding=binding, evidence=audit)
    if exit_record.get("guardian") != guardian:
        return _unknown(
            "the exit record names a different guardian than the launch record",
            execve=execve, binding=binding, evidence=audit,
        )
    if exit_record.get("worker") != worker:
        return _unknown(
            "the exit record describes a different worker than the exec record",
            execve=execve, binding=binding, evidence=audit,
        )

    termination = exit_record.get("termination")
    if not isinstance(termination, dict):
        return _unknown(
            "the exit record does not contain a termination outcome",
            execve=execve, binding=binding, evidence=audit,
        )
    outcome = termination.get("outcome")
    common = dict(
        execve=execve, guardian_alive=guardian_alive, binding=binding, evidence=audit
    )
    if outcome == "exited":
        code = termination.get("exit_code")
        if type(code) is not int or code < 0:
            return _unknown("the recorded exit code is invalid", **common)
        if code == 0:
            return Resolution(SUCCEEDED, "the worker executed and exited 0",
                              exit_code=0, **common)
        return Resolution(FAILED, f"the worker executed and exited {code}",
                          exit_code=code, **common)
    if outcome == "signalled":
        signal = termination.get("signal")
        if type(signal) is not int or signal <= 0:
            return _unknown("the recorded signal is invalid", **common)
        detail = f"the worker was terminated by signal {signal}"
        if termination.get("core_dumped"):
            detail += " (core dumped)"
        return Resolution(SIGNALLED, detail, signal=signal, **common)
    return _unknown(
        f"the termination outcome {outcome!r} is not usable evidence", **common
    )


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", required=True)
    parser.add_argument("--job-id", required=True)
    args = parser.parse_args(argv)
    resolution = resolve(Path(args.state_dir), args.job_id)
    print(json.dumps(resolution.to_dict(), sort_keys=True, indent=2), flush=True)
    # 0 = a verdict backed by durable evidence; 3 = still pending; 2 = unknown.
    if resolution.state == PENDING:
        return 3
    return 0 if resolution.resolved else 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
