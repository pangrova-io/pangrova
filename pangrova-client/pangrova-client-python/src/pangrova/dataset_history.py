"""Private retained event history. A stage checkpoint never grants access to an ordinary snapshot."""

from __future__ import annotations

from contextlib import ExitStack
from copy import deepcopy
from dataclasses import dataclass, replace
from datetime import datetime
from re import fullmatch
from typing import BinaryIO
from uuid import UUID

from ._arrow_ipc import CompleteIpcOutput, require_ipc_output, write_ipc_batches
from .client import Client, Query
from .dataset import DatasetReadError, _check_expiry, _epoch_ms, _projection
from .dataset_client import (
    _component, _dataset_deadline, _open_dataset_query_stream, _owned_read, _remaining_timeout,
    _snapshot_expiry, _version_path,
)
from .dataset_physical import PhysicalDatasetCheckpoint
from .errors import ProtocolError
from .models import integer, object_value, text
from .sql_session import session_key


@dataclass(frozen=True, slots=True)
class HistorySource:
    stream: str
    catalog: str
    schema: str
    table: str
    base_snapshot_id: int
    original_commit_execution_id: str


@dataclass(frozen=True, slots=True)
class HistoryProgress:
    """Latest committed data batch and its accepted base. Counters apply only to this batch."""

    source: HistorySource
    committed_rows: int
    committed_stages: int
    committed_bytes: int
    base_version: int
    base_row_count: int
    merged_into_version: int | None


@dataclass(frozen=True, slots=True)
class RetainedHistory:
    catalog: str
    schema: str
    name: str
    version: int
    manifest_sha256: str
    columns: tuple[str, ...]
    output_schema_sha256: str
    retention_until: datetime
    base_snapshot_id: int

    def __post_init__(self) -> None:
        _version_path(self.catalog, self.schema, self.name, self.version)
        if type(self.base_snapshot_id) is not int or self.base_snapshot_id not in (2, 3):
            raise ValueError("Invalid retained history base")
        if any(type(value) is not str or not fullmatch(r"[0-9a-f]{64}", value)
               for value in (self.manifest_sha256, self.output_schema_sha256)):
            raise ValueError("Invalid retained history digest")
        object.__setattr__(self, "columns", _projection(self.columns))
        if not isinstance(self.retention_until, datetime) or self.retention_until.utcoffset() is None:
            raise ValueError("Invalid retained history expiry")

    def _path(self) -> str:
        return _version_path(self.catalog, self.schema, self.name, self.version) + "/retained-history"


@dataclass(frozen=True, slots=True)
class HistoryIndexProgress:
    """PK and Bloom membership of one frozen shard version, scoped to one event store."""

    base_version: int
    shard_scope_sha256: str
    shard_version: int
    writer_epoch: int
    indexed_sstables: int
    physical_cohort_sha256: str


def _index_progress(progress: dict, base_snapshot_id: int) -> HistoryIndexProgress:
    _fields(progress, "baseVersion", "shardScopeSha256", "shardVersion", "writerEpoch",
            "indexedSstables", "physicalCohortSha256")
    frozen = HistoryIndexProgress(
        integer(progress["baseVersion"], "base version"), text(progress["shardScopeSha256"], "shard scope"),
        integer(progress["shardVersion"], "shard version"), integer(progress["writerEpoch"], "writer epoch"),
        integer(progress["indexedSstables"], "indexed SSTables"),
        text(progress["physicalCohortSha256"], "physical cohort"))
    # Bind the published stage to the enrollment before opening its Flight endpoint.
    if (frozen.base_version != base_snapshot_id or not 0 < frozen.shard_version < 2**63
            or not 0 < frozen.writer_epoch < 2**63 or not 0 < frozen.indexed_sstables <= 254 // 4
            or not fullmatch(r"[0-9a-f]{64}", frozen.shard_scope_sha256)
            or not fullmatch(r"[0-9a-f]{64}", frozen.physical_cohort_sha256)):
        raise ProtocolError("Invalid retained history index progress")
    return frozen


@dataclass(frozen=True, slots=True)
class HistoryStageCandidate:
    """Commit the output draft and this checkpoint in the same application transaction."""

    checkpoint: PhysicalDatasetCheckpoint
    row_count: int
    index_progress: HistoryIndexProgress


def _fields(value: dict, *keys: str) -> None:
    if set(object_value(value, "retained history")) != set(keys):
        raise ProtocolError("Unexpected retained history receipt fields")


@dataclass(frozen=True, slots=True)
class HistoryBaseMerge:
    execution_id: str
    base_version: int
    published_version: int
    rows: int


def _merge_request(history: RetainedHistory) -> tuple[str, dict]:
    if not isinstance(history, RetainedHistory):
        raise ValueError("Expected an enrolled retained history")
    _check_expiry(history.retention_until)
    if history.base_snapshot_id != 2:
        raise ValueError("Only the v2 base can be merged")
    return history._path() + "/merge-base", {"manifestSha256": history.manifest_sha256}


def submit_retained_history_base_merge(client: Client, history: RetainedHistory, *,
                                       idempotency_key: str, timeout: float | None = None) -> Query:
    """Submit one explicit merge. Keep the returned query receipt private and observe it without resubmitting."""
    path, body = _merge_request(history)
    try:
        key = session_key(idempotency_key)
    except ValueError:
        raise ValueError("Background merge requires one bounded Idempotency-Key") from None
    _, receipt = client._request_json("POST", path, body=body, timeout=timeout, accepted=(202,),
        headers={"Prefer": "respond-async", "Idempotency-Key": key})
    fields = ("query_id", "state", "result_disposition", "column_names", "owner_endpoint")
    if "result_endpoint" in receipt:
        fields += ("result_endpoint",)
    _fields(receipt, *fields)
    owner = receipt["owner_endpoint"]
    _fields(owner, "coordinator_id", "incarnation", "host", "port", "route_ticket")
    ticket = text(owner["route_ticket"], "query route ticket")
    query_id = text(receipt["query_id"], "merge query ID")
    try:
        canonical = str(UUID(query_id))
    except ValueError:
        raise ProtocolError("Expected a canonical merge query ID") from None
    if (query_id != canonical or receipt["state"] != "QUEUED" or receipt["result_disposition"] != "PENDING"
            or receipt.get("result_endpoint") is not None or receipt["column_names"] != [] or len(ticket) > 4096):
        raise ProtocolError("Invalid background merge acceptance. The publication outcome is unknown")
    return client.resume_query(receipt)


def merge_retained_history_base(client: Client, history: RetainedHistory, *,
                                timeout: float | None = None) -> HistoryBaseMerge:
    """Request one explicit merge. A missing receipt must never trigger automatic resubmission."""
    path, body = _merge_request(history)
    _, receipt = client._request_json("POST", path, timeout=timeout, body=body)
    _fields(receipt, "executionId", "baseVersion", "publishedVersion", "rows")
    merged = HistoryBaseMerge(text(receipt["executionId"], "execution ID"),
                              integer(receipt["baseVersion"], "base version"),
                              integer(receipt["publishedVersion"], "published version"),
                              integer(receipt["rows"], "row count"))
    try:
        canonical = str(UUID(merged.execution_id))
    except ValueError as exc:
        raise ProtocolError("Invalid merge execution ID") from exc
    if (canonical != merged.execution_id or merged.base_version != 2 or merged.published_version != 3
            or not 1 <= merged.rows <= 10_000):
        raise ProtocolError("Invalid merge receipt. The publication outcome is unknown")
    return merged


def retained_history_source(client: Client, stream: str, *, timeout: float | None = None) -> HistorySource:
    """Discover the authorized original committed checkpoint of one stream."""
    path = "/v1/training-datasets/retained-history/sources/" + _component(stream)
    if len(stream) > 256:
        raise ValueError("Invalid stream name")
    _, source = client._request_json("GET", path, timeout=timeout)
    return _source(source, stream)


def retained_history_progress(client: Client, stream: str, *, timeout: float | None = None) -> HistoryProgress:
    """Inspect the latest committed event batch without pinning or changing it."""
    path = "/v1/training-datasets/retained-history/sources/" + _component(stream) + "/progress"
    if len(stream) > 256:
        raise ValueError("Invalid stream name")
    _, result = client._request_json("GET", path, timeout=timeout)
    _fields(result, "source", "committedRows", "committedStages", "committedBytes",
            "baseVersion", "baseRowCount", "mergedIntoVersion")
    source = _source(result["source"], stream)
    rows = integer(result["committedRows"], "committed rows")
    stages = integer(result["committedStages"], "committed stages")
    size = integer(result["committedBytes"], "committed bytes")
    base = integer(result["baseVersion"], "base version")
    base_rows = integer(result["baseRowCount"], "base rows")
    marker = result["mergedIntoVersion"]
    merged = None if marker is None else integer(marker, "merged version")
    if (not 0 < stages <= rows < 2**63 or not 0 < size < 2**63 or not 0 <= base_rows < 2**63
            or (base == 2) != (base_rows == 0)):
        raise ProtocolError("Invalid committed event batch counts")
    if merged is None:
        if base != source.base_snapshot_id:
            raise ProtocolError("Event base differs from its original batch")
    elif merged != 3 or base != merged or source.base_snapshot_id != 2 or stages != 1 or base_rows != rows:
        raise ProtocolError("Invalid event batch merge progress")
    return HistoryProgress(source, rows, stages, size, base, base_rows, merged)


def retained_history_range(client: Client, stream: str, *, last_execution_id: str,
                           first_execution_id: str | None = None, timeout: float | None = None) -> tuple[HistorySource, ...]:
    """Fetch an inclusive interval of up to 64 committed batches in durable order for one stream incarnation."""
    path = "/v1/training-datasets/retained-history/sources/" + _component(stream) + "/range"
    request = {"lastExecutionId": last_execution_id}
    if first_execution_id is not None:
        request["firstExecutionId"] = first_execution_id
    if len(stream) > 256 or any(type(value) is not str or not value or value.strip() != value or len(value) > 256
                                for value in request.values()):
        raise ValueError("Invalid committed event interval")
    _, response = client._request_json("POST", path, timeout=timeout, body=request)
    _fields(response, "batchCount", "batches")
    batches = response["batches"]
    if (not isinstance(batches, list) or not 1 <= len(batches) <= 64
            or integer(response["batchCount"], "batch count") != len(batches)):
        raise ProtocolError("Incomplete committed event interval")
    result = []
    seen = set()
    for ordinal, item in enumerate(batches):
        _fields(item, "ordinal", "source")
        source = _source(item["source"], stream)
        if (integer(item["ordinal"], "batch ordinal") != ordinal or source.original_commit_execution_id in seen
                or result and (source.catalog, source.schema, source.table)
                != (result[0].catalog, result[0].schema, result[0].table)):
            raise ProtocolError("Invalid committed event batch order or source")
        result.append(source)
        seen.add(source.original_commit_execution_id)
    if ((first_execution_id is not None and result[0].original_commit_execution_id != first_execution_id)
            or result[-1].original_commit_execution_id != last_execution_id):
        raise ProtocolError("Committed event interval endpoints changed")
    return tuple(result)


def _source(source: dict, stream: str) -> HistorySource:
    _fields(source, "stream", "catalog", "schema", "table", "baseSnapshotId", "originalCommitExecutionId")
    snapshot = integer(source["baseSnapshotId"], "event snapshot")
    execution = text(source["originalCommitExecutionId"], "event execution")
    if (source["stream"] != stream or snapshot not in (2, 3)
            or execution != execution.strip() or len(execution) > 256):
        raise ProtocolError("Invalid original stream checkpoint")
    return HistorySource(stream, text(source["catalog"], "catalog"), text(source["schema"], "schema"),
                         text(source["table"], "table"), snapshot, execution)


def enroll_retained_history(client: Client, catalog: str, schema: str, name: str, version: int,
                            execution_id: str, definition: dict, *, timeout: float | None = None) -> RetainedHistory:
    """Enroll or reopen the exact original publication under the current caller."""
    path = _version_path(catalog, schema, name, version) + "/retained-history"
    if (type(execution_id) is not str or not execution_id or execution_id.strip() != execution_id
            or len(execution_id) > 256 or not isinstance(definition, dict)):
        raise ValueError("Invalid retained history enrollment")
    frozen = deepcopy(definition)
    snapshots = frozen.get("source_snapshots")
    token = next(iter(snapshots.values())) if isinstance(snapshots, dict) and len(snapshots) == 1 else None
    if token not in ("2", "3"):
        raise ValueError("Retained history requires one source snapshot token of 2 or 3")
    base = int(token)
    _, result = client._request_json("POST", path, timeout=timeout,
                                     body={"originalCommitExecutionId": execution_id, "definition": frozen})
    return _publication(result, catalog, schema, name, version, base)


@dataclass(frozen=True, slots=True)
class RealtimeHead:
    source: HistorySource
    history: RetainedHistory


def pin_realtime_head(client: Client, catalog: str, schema: str, name: str, version: int,
                      stream: str, definition: dict, *, timeout: float | None = None) -> RealtimeHead:
    """Pin the latest committed event batch in an independent read version. Omit source_snapshots."""
    path = _version_path(catalog, schema, name, version) + "/retained-history/head/" + _component(stream)
    if len(stream) > 256 or not isinstance(definition, dict) or "source_snapshots" in definition:
        raise ValueError("Invalid committed head request")
    _, result = client._request_json("POST", path, timeout=timeout, body={"definition": definition})
    _fields(result, "source", "history")
    source = _source(result["source"], stream)
    return RealtimeHead(source, _publication(result["history"], catalog, schema, name, version,
                                             source.base_snapshot_id))


def _publication(result: dict, catalog: str, schema: str, name: str, version: int,
                 base_snapshot_id: int) -> RetainedHistory:
    _fields(result, "catalog", "schema", "name", "version", "manifestSha256", "columns",
            "outputSchemaSha256", "retentionUntilEpochMs")
    if ((result["catalog"], result["schema"], result["name"], integer(result["version"], "version"))
            != (catalog, schema, name, version) or not isinstance(result["columns"], list)):
        raise ProtocolError("Retained history receipt differs from the requested version")
    try:
        return RetainedHistory(catalog, schema, name, version, result["manifestSha256"], tuple(result["columns"]),
                               result["outputSchemaSha256"], _epoch_ms(result["retentionUntilEpochMs"], "retention"),
                               base_snapshot_id)
    except ValueError as exc:
        raise ProtocolError("Invalid retained history publication") from exc


def _start(token: str) -> PhysicalDatasetCheckpoint:
    try:
        start = PhysicalDatasetCheckpoint.from_token(token)
    except ValueError as exc:
        raise ProtocolError("Invalid retained history stage token") from exc
    if start.exhausted or start.confirmed_position != -1:
        raise ProtocolError("Expected the start of a whole history stage")
    return start


def export_history_stage_arrow_ipc(client: Client, history: RetainedHistory, output: BinaryIO, *,
                                   start: PhysicalDatasetCheckpoint | None = None,
                                   timeout: float | None = None) -> HistoryStageCandidate:
    """Write one whole stage. Discard the caller-owned draft if any part of the operation fails."""
    require_ipc_output(output)
    return _read_stage(client, history, start, _dataset_deadline(timeout),
                       lambda stream: write_ipc_batches(output, stream, stream.schema, schema_error=DatasetReadError))


def _read_stage(client: Client, history: RetainedHistory, start: PhysicalDatasetCheckpoint | None,
                deadline: float | None, consume) -> HistoryStageCandidate:
    if start is not None and (start.exhausted or start.confirmed_position != -1):
        raise ValueError("Expected a whole history stage start")
    _check_expiry(history.retention_until)
    _, receipt = client._request_json("POST", history._path() + "/open-stage",
                                      body={"manifestSha256": history.manifest_sha256,
                                            "checkpointToken": start.to_token() if start else None},
                                      timeout=_remaining_timeout(deadline))
    opened = object_value(receipt.get("read"), "history read")
    read_id = text(opened.get("readId"), "history read ID")
    try:
        if str(UUID(read_id)) != read_id:
            raise ValueError("Noncanonical read ID")
    except ValueError as exc:
        raise ProtocolError("Invalid history read identity") from exc
    with _owned_read(client, opened):
        _fields(receipt, "read", "checkpointToken", "indexProgress")
        progress = _index_progress(receipt["indexProgress"], history.base_snapshot_id)
        _fields(opened, "readId", "manifestSha256", "resultEndpoint", "admissionDeadlineEpochMs")
        _fields(opened["resultEndpoint"], "host", "port", "ticket", "protocol")
        admitted = _start(receipt["checkpointToken"])
        if start is not None and admitted != start:
            raise ProtocolError("Retained history admission changed the requested stage")
        expires = _snapshot_expiry(opened, history.manifest_sha256, history.retention_until, deadline)
        with _open_dataset_query_stream(client, read_id, opened["resultEndpoint"], expires, deadline) as stream:
            if tuple(stream.schema.names) != history.columns:
                raise ProtocolError("History stage differs from the enrolled projection")
            rows = consume(stream)
            if stream.terminal_status is None or stream.terminal_status.state != "FINISHED":
                raise ProtocolError("History query did not finish")
    _check_expiry(expires)
    _remaining_timeout(deadline)
    return HistoryStageCandidate(replace(admitted, exhausted=True), rows, progress)


def next_history_stage(client: Client, history: RetainedHistory, completed: PhysicalDatasetCheckpoint, *,
                       timeout: float | None = None) -> PhysicalDatasetCheckpoint | None:
    """Return the next sealed stage start or an explicit end for the same plan."""
    if not completed.exhausted or completed.confirmed_position != -1:
        raise ValueError("Expected a completed whole history stage")
    _check_expiry(history.retention_until)
    _, receipt = client._request_json("POST", history._path() + "/next-stage", timeout=timeout,
                                      body={"manifestSha256": history.manifest_sha256,
                                            "checkpointToken": completed.to_token()})
    _fields(receipt, "manifestSha256", "planSha256", "checkpointToken", "complete")
    if (receipt["manifestSha256"] != history.manifest_sha256 or receipt["planSha256"] != completed.plan_sha256
            or type(receipt["complete"]) is not bool or receipt["complete"] != (receipt["checkpointToken"] is None)):
        raise ProtocolError("History successor differs from the sealed manifest")
    _check_expiry(history.retention_until)
    if receipt["complete"]:
        return None
    successor = _start(receipt["checkpointToken"])
    if successor.plan_sha256 != completed.plan_sha256 or successor.member_id == completed.member_id:
        raise ProtocolError("Invalid history successor")
    return successor


@dataclass(frozen=True, slots=True)
class HistoryBatchCandidate:
    """One complete batch in the caller-owned IPC draft, in journal order."""
    source: HistorySource
    history: RetainedHistory
    stage_count: int
    row_count: int
    last_checkpoint: PhysicalDatasetCheckpoint


def materialize_history_range_arrow_ipc(
        client: Client, catalog: str, schema: str, name: str, first_version: int,
        stream: str, definition: dict, output: BinaryIO, *, last_execution_id: str,
        first_execution_id: str | None = None, timeout: float | None = None) -> tuple[HistoryBatchCandidate, ...]:
    """Write one IPC stream of complete event batches. Allocate consecutive caller-owned read versions.

    The output contains event rows in commit then sealed stage order. Publish the draft together with the
    returned receipts only after success. On error discard the draft. Pinned versions can be reopened by
    repeating the same interval and definition.
    """
    from pyarrow import NativeFile, ipc

    require_ipc_output(output)
    _version_path(catalog, schema, name, first_version)
    if not isinstance(definition, dict) or "source_snapshots" in definition or "source_event_history" in definition:
        raise ValueError("Only the Coordinator determines the history sources")
    deadline = _dataset_deadline(timeout)
    # A borrowed output can call application code while the current stage is streaming.
    # Freeze nested inputs before discovery so later batches cannot silently change projections.
    frozen = deepcopy(definition)
    sources = retained_history_range(client, stream, last_execution_id=last_execution_id,
                                     first_execution_id=first_execution_id, timeout=_remaining_timeout(deadline))
    if first_version + len(sources) - 1 >= 2**63:
        raise ValueError("History range exceeds available Dataset versions")
    sink = output if isinstance(output, NativeFile) else CompleteIpcOutput(output)
    results: list[HistoryBatchCandidate] = []
    manifests: set[str] = set()
    with ExitStack() as stack:
        writer = None
        expected = None

        def append(stage):
            nonlocal writer, expected
            if writer is None:
                expected = stage.schema
                writer = stack.enter_context(ipc.new_stream(sink, expected))
            if not stage.schema.equals(expected, check_metadata=True):
                raise DatasetReadError("Event stage differs from the original Arrow schema")
            rows = 0
            for batch in stage:
                _remaining_timeout(deadline)
                if not batch.schema.equals(expected, check_metadata=True):
                    raise DatasetReadError("Event batch differs from the original Arrow schema")
                writer.write_batch(batch)
                rows += batch.num_rows
                del batch
            return rows

        for index, source in enumerate(sources):
            table = ".".join((source.catalog, source.schema, source.table))
            selected = dict(frozen, source_snapshots={table: str(source.base_snapshot_id)})
            history = enroll_retained_history(client, catalog, schema, name, first_version + index,
                                              source.original_commit_execution_id, selected,
                                              timeout=_remaining_timeout(deadline))
            if history.manifest_sha256 in manifests:
                raise ProtocolError("Different event batches returned the same history publication")
            manifests.add(history.manifest_sha256)
            if results and (history.columns != results[0].history.columns
                            or history.output_schema_sha256 != results[0].history.output_schema_sha256):
                raise DatasetReadError("Committed batches have different output schemas")
            start = None
            seen: set[str] = set()
            rows = 0
            while True:
                if len(seen) >= 500_000 or start is not None and start.member_id in seen:
                    raise ProtocolError("History traversal repeated a stage or exceeded its manifest bound")
                candidate = _read_stage(client, history, start, deadline, append)
                if candidate.index_progress.base_version != source.base_snapshot_id:
                    raise ProtocolError("History stage differs from its selected base snapshot")
                seen.add(candidate.checkpoint.member_id)
                rows += candidate.row_count
                start = next_history_stage(client, history, candidate.checkpoint, timeout=_remaining_timeout(deadline))
                if start is None:
                    break
            results.append(HistoryBatchCandidate(source, history, len(seen), rows, candidate.checkpoint))
    _remaining_timeout(deadline)
    for result in results:
        _check_expiry(result.history.retention_until)
    return tuple(results)
