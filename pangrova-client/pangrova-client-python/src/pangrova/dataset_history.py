"""Private retained event history. A stage checkpoint never grants access to an ordinary snapshot."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
from re import fullmatch
from typing import BinaryIO
from uuid import UUID

from ._arrow_ipc import require_ipc_output, write_ipc_batches
from .client import Client
from .dataset import DatasetReadError, _check_expiry, _epoch_ms, _projection
from .dataset_client import (
    _component, _dataset_deadline, _open_dataset_query_stream, _owned_read, _remaining_timeout,
    _snapshot_expiry, _version_path,
)
from .dataset_physical import PhysicalDatasetCheckpoint
from .errors import ProtocolError
from .models import integer, object_value, text


@dataclass(frozen=True, slots=True)
class HistorySource:
    stream: str
    catalog: str
    schema: str
    table: str
    base_snapshot_id: int
    original_commit_execution_id: str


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

    def __post_init__(self) -> None:
        _version_path(self.catalog, self.schema, self.name, self.version)
        if any(type(value) is not str or not fullmatch(r"[0-9a-f]{64}", value)
               for value in (self.manifest_sha256, self.output_schema_sha256)):
            raise ValueError("Invalid retained history digest")
        object.__setattr__(self, "columns", _projection(self.columns))
        if not isinstance(self.retention_until, datetime) or self.retention_until.utcoffset() is None:
            raise ValueError("Invalid retained history expiry")

    def _path(self) -> str:
        return _version_path(self.catalog, self.schema, self.name, self.version) + "/retained-history"


@dataclass(frozen=True, slots=True)
class HistoryStageCandidate:
    """Commit the output draft and this checkpoint in the same application transaction."""

    checkpoint: PhysicalDatasetCheckpoint
    row_count: int


def _fields(value: dict, *keys: str) -> None:
    if set(object_value(value, "retained history")) != set(keys):
        raise ProtocolError("Unexpected retained history receipt fields")


def retained_history_source(client: Client, stream: str, *, timeout: float | None = None) -> HistorySource:
    """Discover the authorized original committed checkpoint of one stream."""
    path = "/v1/training-datasets/retained-history/sources/" + _component(stream)
    if len(stream) > 256:
        raise ValueError("Invalid stream name")
    _, source = client._request_json("GET", path, timeout=timeout)
    return _source(source, stream)


def _source(source: dict, stream: str) -> HistorySource:
    _fields(source, "stream", "catalog", "schema", "table", "baseSnapshotId", "originalCommitExecutionId")
    snapshot = integer(source["baseSnapshotId"], "event snapshot")
    execution = text(source["originalCommitExecutionId"], "event execution")
    if (source["stream"] != stream or not 0 < snapshot < 2**63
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
    _, result = client._request_json("POST", path, timeout=timeout,
                                     body={"originalCommitExecutionId": execution_id, "definition": definition})
    return _publication(result, catalog, schema, name, version)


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
    return RealtimeHead(_source(result["source"], stream),
                        _publication(result["history"], catalog, schema, name, version))


def _publication(result: dict, catalog: str, schema: str, name: str, version: int) -> RetainedHistory:
    _fields(result, "catalog", "schema", "name", "version", "manifestSha256", "columns",
            "outputSchemaSha256", "retentionUntilEpochMs")
    if ((result["catalog"], result["schema"], result["name"], integer(result["version"], "version"))
            != (catalog, schema, name, version) or not isinstance(result["columns"], list)):
        raise ProtocolError("Retained history receipt differs from the requested version")
    try:
        return RetainedHistory(catalog, schema, name, version, result["manifestSha256"], tuple(result["columns"]),
                               result["outputSchemaSha256"], _epoch_ms(result["retentionUntilEpochMs"], "retention"))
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
    if start is not None and (start.exhausted or start.confirmed_position != -1):
        raise ValueError("Expected a whole history stage start")
    deadline = _dataset_deadline(timeout)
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
        _fields(receipt, "read", "checkpointToken")
        _fields(opened, "readId", "manifestSha256", "resultEndpoint", "admissionDeadlineEpochMs")
        _fields(opened["resultEndpoint"], "host", "port", "ticket", "protocol")
        admitted = _start(receipt["checkpointToken"])
        if start is not None and admitted != start:
            raise ProtocolError("Retained history admission changed the requested stage")
        expires = _snapshot_expiry(opened, history.manifest_sha256, history.retention_until, deadline)
        with _open_dataset_query_stream(client, read_id, opened["resultEndpoint"], expires, deadline) as stream:
            if tuple(stream.schema.names) != history.columns:
                raise ProtocolError("History stage differs from the enrolled projection")
            rows = write_ipc_batches(output, stream, stream.schema, schema_error=DatasetReadError)
            if stream.terminal_status is None or stream.terminal_status.state != "FINISHED":
                raise ProtocolError("History query did not finish")
    _check_expiry(expires)
    _remaining_timeout(deadline)
    return HistoryStageCandidate(replace(admitted, exhausted=True), rows)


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
