"""Original application-owned single FILE PUT and Stage dispatch."""
from __future__ import annotations

from io import BytesIO
from math import isfinite
from typing import Protocol, runtime_checkable

from ._checkpoint import ApplicationCheckpoint, _candidate_for_intent
from ._output import (FileOutputAttempt, FileOutputIntent, FileOutputOutcomeUncertain,
                      StageOutputIntent, submit_or_observe_stage_output, verify_acknowledged_stage_artifact)
from ._stage_authority import StageOutputAuthority, require_stage_output_authority
from ..dataset import DatasetReadError
from ..files import FileClient, FileVersion
from ..stage import StageClient, StageImportStatus


@runtime_checkable
class SingleFileOutputAuthority(StageOutputAuthority, Protocol):
    """The application's original exact durable v2 FILE/v1 Stage CAS.

    All operations compare the currently fenced original checkpoint and exact
    pending attempt. Reserve True means first immutable intent durably entered
    before PUT; False means only a saved actual positive ACK, never a retry.
    Record must compare the original entered attempt and persist the actual ACK.
    Transition must replace the exact saved ACK with the exact verified Stage
    intent atomically, before the first POST. UNKNOWN cannot authorize another
    write, clearing, a guessed HEAD result, or path reuse. Implement these in
    the *same* application authority as Stage reservation and progress.
    """

    def reserve_file_output(self, previous: ApplicationCheckpoint, intent: FileOutputIntent, *,
                            allow_first: bool) -> tuple[FileOutputAttempt, bool]: ...

    def pending_file_output(self, previous: ApplicationCheckpoint) -> FileOutputAttempt | None: ...

    def record_file_output_ack(self, previous: ApplicationCheckpoint, unacknowledged: FileOutputAttempt,
                               ack: FileVersion) -> FileOutputAttempt: ...

    def transition_file_output_to_stage(self, previous: ApplicationCheckpoint, saved: FileOutputAttempt,
                                        stage_intent: StageOutputIntent) -> bool: ...


def submit_file_output_with_authority(authority: SingleFileOutputAuthority, previous: ApplicationCheckpoint,
                                      files: FileClient, stage: StageClient, intent: FileOutputIntent, payload,
                                      *, verification_timeout=60, window_bytes=64 * 1024 * 1024
                                      ) -> tuple[StageOutputIntent, StageImportStatus]:
    """Use one original bounded PUT/known-ACK readback, then original Stage.

    This shared driver does not create another owner, persist application
    output, or advance a cursor. A saved Stage attempt is recovered through
    submit_stage_output_with_authority, not by re-entering FILE.
    """
    require_stage_output_authority(authority)
    if (not isinstance(authority, SingleFileOutputAuthority)
            or any(not callable(getattr(authority, operation, None)) for operation in
                   ("reserve_file_output", "pending_file_output", "record_file_output_ack",
                    "transition_file_output_to_stage"))):
        raise TypeError("An original application single FILE output authority is required")
    if (not isinstance(previous, ApplicationCheckpoint)
            or not isinstance(files, FileClient) or not isinstance(stage, StageClient)
            or files._client is not stage._client or not isinstance(intent, FileOutputIntent)
            or type(verification_timeout) not in (int, float) or not isfinite(verification_timeout)
            or not 0 < verification_timeout <= 600
            or type(window_bytes) is not int or not 1 <= window_bytes <= 64 * 1024 * 1024):
        raise ValueError("Use one original authenticated client, exact FILE intent and bounded verification")
    if payload is not None:
        intent.require_payload(payload)
    candidate = _candidate_for_intent(previous, intent)
    attempt, first = authority.reserve_file_output(previous, intent, allow_first=payload is not None)
    if (not isinstance(attempt, FileOutputAttempt) or attempt.intent != intent
            or type(first) is not bool):
        raise DatasetReadError("Original application returned a different FILE attempt or reservation decision")
    if not first and attempt.acknowledged is None:
        raise FileOutputOutcomeUncertain(attempt)
    if candidate != intent.candidate:
        raise DatasetReadError("Drain the previous FILE owner; replacement may not start publication")
    if first:
        if payload is None or attempt.acknowledged is not None:
            raise DatasetReadError("Only the fresh original FILE intent with payload can dispatch PUT")
        if authority.pending_file_output(previous) != attempt:
            raise DatasetReadError("Original FILE attempt changed before dispatch")
        try:
            ack = files.put_file(intent.location, BytesIO(payload), size=intent.size)
            expected = FileOutputAttempt(intent, ack)
            saved = authority.record_file_output_ack(previous, attempt, ack)
            if saved != expected:
                raise DatasetReadError("Original application did not save the exact actual FILE ACK")
            attempt = saved
        except Exception as failure:
            # A lost socket or local ACK persistence error must not authorize
            # a HEAD-based guess, clear, or repeat.
            raise FileOutputOutcomeUncertain(attempt) from failure
    if authority.pending_file_output(previous) != attempt:
        raise DatasetReadError("Original FILE attempt changed before verification")
    artifact = verify_acknowledged_stage_artifact(
        files, attempt.acknowledged, intent.content_sha256, "application/octet-stream",
        max_bytes=intent.size, timeout=verification_timeout, window_bytes=window_bytes)
    stage_intent = StageOutputIntent(intent.candidate, intent.transform_sha256, intent.stage_id,
                                     intent.destination_table_id, (artifact,))

    def mark(value):
        exact = StageOutputIntent.from_wire(value)
        first_stage = authority.transition_file_output_to_stage(previous, attempt, exact)
        if authority.pending_stage_output(previous) != exact:
            raise DatasetReadError("Original Stage attempt changed before dispatch")
        if first_stage is not True:
            raise DatasetReadError("Original application did not confirm the exact FILE-to-Stage transition")
        return first_stage

    return stage_intent, submit_or_observe_stage_output(stage, stage_intent, mark)
