"""Read-only recovery classification for one guardian-owned job (P1.6c.4c).

After a crash, a supervisor must answer one question about every job it had
launched: *is this job over, and if so how did it end?*  The evidence needed to
answer it is already durable - the launch expectation, the launch record, the
exec record and the exit record published by the guardian - so recovering the
answer does not require writing, signalling or replaying anything.

:func:`classify` therefore only reads.  It delegates every judgement about the
records to :func:`switchyard.supervisor.execution_evidence.inspect` (binding to
the persisted expectation, confirmation, contradictions, ambiguity) and adds the
one fact those records cannot carry: whether the guardian that published them is
still running.

The verdicts:

* **a terminal verdict** - ``succeeded``, ``failed``, ``signalled``,
  ``exec_refused`` or ``refused`` - when the evidence resolves to one, with or
  without a living guardian.  A published exit survives the death of the process
  that witnessed it, so a recovered job is not downgraded to ``unknown`` merely
  because its guardian is gone;
* ``pending`` - the evidence is *incomplete*, the confirmed launch record agrees
  with the persisted expectation, and the recorded ``(pid, start_token)`` still
  identifies a live, non-zombie guardian.  Only then can more evidence still be
  published for this job, so only then is waiting a correct answer;
* ``unknown`` - everything else.  Missing launch evidence, a corrupt,
  unconfirmed, mismatched or contradictory record, an ambiguous exec, a dead
  guardian that published no terminal outcome, a reused PID, or liveness that
  cannot be verified.  ``unknown`` is never a success and never an invitation to
  adopt, signal or replay the job.

Each verdict preserves the reason it was reached and any observed termination:
an ambiguous exec keeps the termination it witnessed even though no verdict may
be attributed to the job.

Deliberately out of scope: journal writes, supervisor startup integration,
adoption of a running worker, signalling, workspace release, automatic replay,
and any decision to record the verdict.  This module classifies; it does not
act.  Reading it must be safe on sealed, read-only evidence directories, which
is why the shared reader never creates a lock or a record.
"""
from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
import subprocess

from switchyard.supervisor import execution_evidence as evidence
from switchyard.supervisor import identity

#: Evidence is incomplete and a live, verified guardian may still publish more.
PENDING = "pending"
#: Every verdict this classifier can return: the evidence outcomes plus the two
#: answers the records alone cannot give.
VERDICTS = frozenset(evidence.TERMINAL_OUTCOMES | {PENDING, evidence.UNKNOWN})

# What the liveness probe of the recorded guardian found.  ``LIVE`` is the only
# value that may support ``pending``; the rest fail closed.
LIVE = "live"
DEAD = "dead"
ZOMBIE = "zombie"
REUSED = "reused"
UNVERIFIABLE = "unverifiable"


@dataclass(frozen=True)
class Recovery:
    """One job's recovery classification, and the facts it was derived from."""

    job_id: str
    verdict: str
    detail: str
    evidence: evidence.Evidence
    guardian: dict | None = None
    guardian_liveness: str = UNVERIFIABLE
    guardian_detail: str = ""

    @property
    def resolved(self) -> bool:
        """True only for a verdict backed by durable, consistent evidence."""
        return self.verdict in evidence.TERMINAL_OUTCOMES

    @property
    def pending(self) -> bool:
        """True only when waiting is the correct answer for this job."""
        return self.verdict == PENDING

    @property
    def outcome(self) -> str | None:
        """The terminal outcome, or None while the job is open or unknown."""
        return self.verdict if self.resolved else None

    def to_dict(self) -> dict:
        return {
            "job_id": self.job_id,
            "verdict": self.verdict,
            "detail": self.detail,
            "resolved": self.resolved,
            "pending": self.pending,
            "outcome": self.outcome,
            "guardian": self.guardian,
            "guardian_liveness": self.guardian_liveness,
            "guardian_detail": self.guardian_detail,
            "termination": self.evidence.termination,
            "evidence": self.evidence.to_dict(),
        }


def _exists(pid: int) -> bool:
    """True when some process currently holds ``pid`` (a zombie included)."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True  # someone else's process: alive, but not ours to inspect
    return True


def _state_letter(pid: int) -> str | None:
    """The kernel scheduling state letter of ``pid`` (``Z`` is a zombie), or None.

    Only this one fact is read here; everything that identifies the process comes
    from :mod:`switchyard.supervisor.identity`, so the classifier and the rest of
    the supervisor agree on what "the same process" means.
    """
    if identity.SYSTEM == "Darwin":
        try:
            completed = subprocess.run(
                ["ps", "-p", str(pid), "-o", "stat="],
                capture_output=True, text=True, timeout=5, check=False,
            )
        except (OSError, subprocess.SubprocessError):
            return None
        value = completed.stdout.strip()
        if completed.returncode != 0 or not value:
            return None
        return value[:1].upper()
    if identity.SYSTEM == "Linux":
        try:
            raw = Path(f"/proc/{pid}/stat").read_bytes()
        except OSError:
            return None
        try:
            fields = raw[raw.rindex(b")") + 2:].split()
        except ValueError:
            return None
        if not fields:
            return None
        return fields[0].decode("ascii", "replace").upper()
    return None


def _recorded_guardian(launch: evidence.Record) -> dict | None:
    """The guardian identity a launch record carries, when it is complete."""
    value = (launch.payload or {}).get("guardian")
    if not isinstance(value, dict):
        return None
    pid = value.get("pid")
    token = value.get("start_token")
    if type(pid) is not int or pid <= 0:
        return None
    if not isinstance(token, str) or not token:
        return None
    return {"pid": pid, "start_token": token}


def _probe(guardian: dict | None) -> tuple[str, str]:
    """Classify the recorded guardian's liveness, and say how it was decided.

    A recorded identity is only trusted when the kernel still reports the *same*
    start token for that pid; a live pid alone is what PID reuse looks like.
    """
    if guardian is None:
        return (
            UNVERIFIABLE,
            "the launch record does not carry a complete guardian identity",
        )
    pid = guardian["pid"]
    if not identity.supports_durable_identity():
        return (
            UNVERIFIABLE,
            f"no durable process identity source exists on {identity.SYSTEM!r}",
        )
    try:
        current = identity.start_token(pid)
    except identity.UnsupportedPlatform as exc:  # pragma: no cover - guarded above
        return UNVERIFIABLE, f"the guardian's start token is unavailable: {exc}"
    if current is None:
        if _exists(pid):
            return (
                UNVERIFIABLE,
                f"the guardian process {pid} is running but its kernel start"
                " token is unreadable",
            )
        return DEAD, f"the guardian process {pid} is no longer running"
    if current != guardian["start_token"]:
        return (
            REUSED,
            f"the recorded guardian pid {pid} now belongs to a different process"
            " (pid reuse)",
        )
    state = _state_letter(pid)
    if state is None:
        return (
            UNVERIFIABLE,
            f"the guardian process {pid} is running but its state cannot be read",
        )
    if state == "Z":
        return ZOMBIE, f"the guardian process {pid} is a zombie"
    return LIVE, f"the guardian process {pid} is running"


def classify(state_dir: Path, job_id: str) -> Recovery:
    """Classify one job's recovery without writing, signalling or replaying.

    The evidence resolver decides whether the records establish an outcome at
    all; this function never relaxes that answer.  It only distinguishes an
    open job from an abandoned one, and that distinction is made on a verified
    identity, not on a PID or on a missing record.
    """
    result = evidence.inspect(state_dir, job_id)
    launch = result.record(evidence.LAUNCH)
    guardian = _recorded_guardian(launch) if launch.ok else None
    liveness, liveness_detail = _probe(guardian)

    def _recovery(verdict: str, detail: str) -> Recovery:
        return Recovery(
            job_id=result.job_id,
            verdict=verdict,
            detail=detail,
            evidence=result,
            guardian=guardian,
            guardian_liveness=liveness,
            guardian_detail=liveness_detail,
        )

    if result.resolved:
        # The records alone establish the outcome.  The guardian's death cannot
        # retract evidence it published durably before it went away.
        return _recovery(result.outcome, result.detail)

    if result.outcome != evidence.INCOMPLETE:
        # ``unknown`` from the resolver: corrupt, unconfirmed, mismatched or
        # contradictory records, an ambiguous exec, or a missing expectation.
        # No amount of guardian liveness may upgrade a contradiction.
        return _recovery(evidence.UNKNOWN, result.detail)

    if not launch.ok:
        # Nothing durable says this job was ever launched, so there is no
        # guardian whose liveness could make waiting meaningful.
        return _recovery(
            evidence.UNKNOWN,
            f"the launch is not established ({launch.state}): {launch.detail}",
        )

    # ``inspect`` has already bound this launch record to the persisted
    # expectation, so an ``ok`` launch is a confirmed, matching one.
    if liveness == LIVE:
        return _recovery(
            PENDING,
            f"{result.detail}; {liveness_detail}, so the job has not ended yet",
        )
    if liveness == DEAD:
        return _recovery(
            evidence.UNKNOWN,
            f"{result.detail}; {liveness_detail}, so no terminal outcome will be"
            " published",
        )
    return _recovery(
        evidence.UNKNOWN,
        f"{result.detail}; the guardian's liveness cannot be confirmed:"
        f" {liveness_detail}",
    )
