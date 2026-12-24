"""Original application-owned single FILE PUT and Stage dispatch."""
from __future__ import annotations

from dataclasses import replace
from io import BytesIO
from math import isfinite
from typing import Protocol, runtime_checkable
from time import monotonic

from ._checkpoint import ApplicationCheckpoint, _candidate_for_intent
from ._output import (FileOutputAttempt, FileOutputIntent, FileOutputOutcomeUncertain,
                      FileOutputRosterAttempt, FileOutputRosterIntent,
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



@runtime_checkable
class FileRosterOutputAuthority(StageOutputAuthority, Protocol):
    """The same original application v3 roster and v1 Stage CAS.

    Claim atomically enters exactly the next unacknowledged frozen member
    before dispatch; it returns no member only for a complete exact positive
    ACK prefix. Entered without ACK permanently blocks the original roster.
    Only available relative paths enter this CAS, not application payloads.
    Record accepts only the actual next ACK for the exact entered member.
    Transition requires the complete original ACK prefix and exact verified
    Stage intent, atomically replacing v3 with v1 before the first POST.
    """

    def claim_file_roster_next(self, previous: ApplicationCheckpoint, intent: FileOutputRosterIntent,
                               available_paths: frozenset[str]
                               ) -> tuple[FileOutputRosterAttempt, FileOutputIntent | None]: ...

    def pending_file_roster_output(self, previous: ApplicationCheckpoint) -> FileOutputRosterAttempt | None: ...

    def record_file_roster_ack(self, previous: ApplicationCheckpoint, claimed: FileOutputRosterAttempt,
                               ack: FileVersion) -> FileOutputRosterAttempt: ...

    def transition_file_roster_to_stage(self, previous: ApplicationCheckpoint, saved: FileOutputRosterAttempt,
                                        stage_intent: StageOutputIntent) -> bool: ...


def submit_file_roster_with_authority(authority: FileRosterOutputAuthority, previous: ApplicationCheckpoint,
                                      files: FileClient, stage: StageClient, intent: FileOutputRosterIntent,
                                      payloads=None, *, verification_timeout=60, window_bytes=64 * 1024 * 1024
                                      ) -> tuple[StageOutputIntent, StageImportStatus]:
    """Use the original bounded exact FILE prefix, then one original Stage.

    Payload bytes stay in the driver. Only available paths, original immutable
    intent, actual ACKs and current original checkpoint enter the application
    CAS. No second store, transport, provider inference or cursor commit.
    """
    require_stage_output_authority(authority)
    if (not isinstance(authority, FileRosterOutputAuthority)
            or any(not callable(getattr(authority, operation, None)) for operation in
                   ("claim_file_roster_next", "pending_file_roster_output", "record_file_roster_ack",
                    "transition_file_roster_to_stage"))):
        raise TypeError("An original application FILE roster output authority is required")
    if (not isinstance(previous, ApplicationCheckpoint)
            or not isinstance(files, FileClient) or not isinstance(stage, StageClient)
            or files._client is not stage._client or not isinstance(intent, FileOutputRosterIntent)
            or type(verification_timeout) not in (int, float) or not isfinite(verification_timeout)
            or not 0 < verification_timeout <= 600
            or type(window_bytes) is not int or not 1 <= window_bytes <= 64 * 1024 * 1024
            or (payloads is not None and type(payloads) is not dict)):
        raise ValueError("Use one original authenticated client, exact bounded FILE roster and verification")
    supplied = {} if payloads is None else dict(payloads)
    originals = {item.location.path: item for item in intent.outputs}
    if not originals.keys() >= supplied.keys():
        raise ValueError("Unexpected FILE payload outside the frozen roster")
    for path, payload in supplied.items():
        originals[path].require_payload(payload)
    available_paths = frozenset(supplied)
    confirmed_prefix = ()
    # One pass per original member plus a terminal complete claim. The
    # authority may report an exact longer already-saved positive prefix.
    for _ in range(len(intent.outputs) + 1):
        attempt, original = authority.claim_file_roster_next(previous, intent, available_paths)
        if (not isinstance(attempt, FileOutputRosterAttempt) or attempt.intent != intent
                or attempt.acknowledged[:len(confirmed_prefix)] != confirmed_prefix):
            raise DatasetReadError("Original application returned a changed FILE roster or ACK prefix")
        if _candidate_for_intent(previous, intent) != intent.candidate:
            raise DatasetReadError("Drain the previous FILE owner; replacement may not start publication")
        if original is None:
            if attempt.entered:
                raise FileOutputOutcomeUncertain(attempt)
            if not attempt.complete:
                raise DatasetReadError("Original application returned an incomplete FILE roster")
            break
        if (not attempt.entered or attempt.complete
                or original != intent.outputs[len(attempt.acknowledged)]
                or original.location.path not in available_paths):
            raise DatasetReadError("Original application did not claim the next frozen FILE member")
        if authority.pending_file_roster_output(previous) != attempt:
            raise DatasetReadError("Original FILE roster changed before dispatch")
        try:
            ack = files.put_file(original.location, BytesIO(supplied[original.location.path]), size=original.size)
            expected = replace(attempt, acknowledged=attempt.acknowledged + (ack,), entered=False)
            saved = authority.record_file_roster_ack(previous, attempt, ack)
            if saved != expected:
                raise DatasetReadError("Original application did not save the exact next FILE ACK")
            confirmed_prefix = saved.acknowledged
        except Exception as failure:
            raise FileOutputOutcomeUncertain(attempt) from failure
    else:
        raise DatasetReadError("Original FILE roster did not reach its bounded terminal claim")

    deadline = monotonic() + verification_timeout
    artifacts = []
    for original, ack in zip(intent.outputs, attempt.acknowledged, strict=True):
        if authority.pending_file_roster_output(previous) != attempt:
            raise DatasetReadError("Original FILE roster changed before verification")
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError("FILE roster verification deadline exceeded")
        artifacts.append(verify_acknowledged_stage_artifact(
            files, ack, original.content_sha256, "application/octet-stream", max_bytes=original.size,
            timeout=remaining, window_bytes=window_bytes))
    first = intent.outputs[0]
    stage_intent = StageOutputIntent(first.candidate, first.transform_sha256, first.stage_id,
                                     first.destination_table_id, tuple(artifacts))

    def mark(value):
        exact = StageOutputIntent.from_wire(value)
        reserved = authority.transition_file_roster_to_stage(previous, attempt, exact)
        if authority.pending_stage_output(previous) != exact:
            raise DatasetReadError("Original Stage roster changed before dispatch")
        if reserved is not True:
            raise DatasetReadError("Original application did not confirm the exact FILE-roster-to-Stage transition")
        return reserved

    if monotonic() >= deadline:
        raise TimeoutError("FILE roster verification deadline exceeded")
    return stage_intent, submit_or_observe_stage_output(stage, stage_intent, mark)
