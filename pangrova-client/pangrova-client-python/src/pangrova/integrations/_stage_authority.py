"""Application-owned Stage attempt reservation, with one shared dispatch path."""
from __future__ import annotations

from typing import Protocol, runtime_checkable

from ._checkpoint import ApplicationCheckpoint, _candidate_for_intent
from ._output import StageOutputIntent, require_published_stage_output, submit_or_observe_stage_output
from ..dataset import DatasetReadError
from ..stage import StageClient, StageImportStatus


@runtime_checkable
class StageOutputAuthority(Protocol):
    """The application's original durable checkpoint/attempt owner.

    Both operations must compare the currently fenced exact checkpoint.
    Reserve MUST atomically persist the exact immutable intent before returning
    True for the first attempt, False only for the same already-saved attempt.
    Reject changed evidence; a replacement owner may observe the saved attempt
    but must never reserve it again. Pending MUST return only the original
    saved intent under the current owner, or None. The application provides
    durability/authorization/transactions; this protocol creates none.
    """

    def reserve_stage_output(self, previous: ApplicationCheckpoint, intent: StageOutputIntent) -> bool: ...

    def pending_stage_output(self, previous: ApplicationCheckpoint) -> StageOutputIntent | None: ...


def require_stage_output_authority(authority):
    if (not isinstance(authority, StageOutputAuthority)
            or not callable(authority.reserve_stage_output)
            or not callable(authority.pending_stage_output)):
        raise TypeError("An original application Stage output authority is required")


def submit_stage_output_with_authority(authority: StageOutputAuthority,
                                       previous: ApplicationCheckpoint, stage: StageClient,
                                       intent: StageOutputIntent) -> StageImportStatus:
    """Use the original one-POST/authorized-GET helper on the application owner.

    No worker receives the authority or Stage client. This does not persist an
    output receipt or progress: those remain one original application CAS after
    require_published_stage_output, never a worker/transport acknowledgement.
    """
    require_stage_output_authority(authority)
    if not isinstance(previous, ApplicationCheckpoint):
        raise TypeError("An original application checkpoint is required")
    if not isinstance(intent, StageOutputIntent):
        raise TypeError("An exact original Stage output intent is required")
    candidate = _candidate_for_intent(previous, intent)

    def reserve(value):
        exact = StageOutputIntent.from_wire(value)
        first = authority.reserve_stage_output(previous, exact)
        # Catch takeover before dispatch where possible. An admitted in-flight
        # POST can complete; any replacement owner is GET-only, never retry.
        if authority.pending_stage_output(previous) != exact:
            raise DatasetReadError("Original Stage output attempt changed before dispatch")
        if first is True and candidate != exact.candidate:
            raise DatasetReadError("Only the current original owner may reserve a fresh Stage output")
        return first

    return submit_or_observe_stage_output(stage, intent, reserve)



@runtime_checkable
class StageOutputConfirmationAuthority(Protocol):
    """The application's original atomic output-receipt and cursor owner.

    Pending must compare the currently fenced exact checkpoint. The commit
    hook runs only after the shared helper obtains complete authorized Stage
    receipts; atomically compare the exact previous checkpoint and saved
    intent, record the application's receipt and candidate, and return that
    exact candidate only after durable success. No other submission authority
    or independently committed cursor is introduced. On an unknown result,
    only the application's own original durable receipt lookup can establish
    whether the candidate committed.
    """

    def pending_stage_output(self, previous: ApplicationCheckpoint) -> StageOutputIntent | None: ...

    def commit_verified_stage_output(self, previous: ApplicationCheckpoint, candidate: ApplicationCheckpoint,
                                     intent: StageOutputIntent, status: StageImportStatus) -> ApplicationCheckpoint: ...


def confirm_stage_output_with_authority(authority: StageOutputConfirmationAuthority,
                                        previous: ApplicationCheckpoint, stage: StageClient,
                                        intent: StageOutputIntent) -> ApplicationCheckpoint:
    """Reconcile the exact receipt, then invoke one original application CAS.

    Network proof is obtained before the CAS with current Stage authorization.
    The original owner must fence any later handoff or changed pending intent.
    This does not retry uncertainty, infer commit from a response or permit a
    separate output and cursor transaction.
    """
    if (not isinstance(authority, StageOutputConfirmationAuthority)
            or not callable(authority.pending_stage_output)
            or not callable(authority.commit_verified_stage_output)):
        raise TypeError("An original application Stage confirmation authority is required")
    if not isinstance(previous, ApplicationCheckpoint) or not isinstance(intent, StageOutputIntent):
        raise TypeError("An exact original checkpoint and Stage output intent are required")
    if authority.pending_stage_output(previous) != intent:
        raise DatasetReadError("Exact original saved Stage output attempt required")
    candidate = _candidate_for_intent(previous, intent)
    status = require_published_stage_output(stage, intent)
    result = authority.commit_verified_stage_output(previous, candidate, intent, status)
    if not isinstance(result, ApplicationCheckpoint) or result != candidate:
        raise DatasetReadError("Application did not confirm the exact Stage output checkpoint")
    return result
