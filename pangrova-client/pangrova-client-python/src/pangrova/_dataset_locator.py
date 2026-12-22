"""Private exact physical-page consumption, not a public stable Dataset serving capability.

The caller obtains the server's actual internally admitted page receipt. Neither the
checkpoint token nor this module authorizes a read or advertises a qualified format.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from re import fullmatch
from typing import TYPE_CHECKING, TypeVar

from .dataset import DatasetReadError, SnapshotDatasetManifest, _check_expiry, _epoch_ms
from .dataset_client import (
    _component, _dataset_deadline, _open_dataset_query_stream, _remaining_timeout, _version_path,
)
from .errors import ProtocolError
from .models import integer, object_value, text

if TYPE_CHECKING:
    from pyarrow import RecordBatch, Schema
    from .client import Client, QueryBatchStream

POSITION = "$pangrova$row_position"
_RESULT_ORDINAL = b"pangrova:result:ordinal"
MAX_METADATA_MEMBERS = 256
MAX_PAGE_ROWS = 4096
MAX_PAGE_BYTES = 64 * 1024 * 1024
_MAX_I64 = (1 << 63) - 1
_CHECKPOINT_PREFIX = "physical-locator-checkpoint-v1:"
_CHECKPOINT_TOKEN = _CHECKPOINT_PREFIX + r"([0-9a-f]{64}):([0-9a-f]{64}):(-1|0|[1-9][0-9]{0,18}):([01])"


@dataclass(frozen=True, slots=True)
class LocatorCheckpoint:
    """Application-confirmed progress for one exact plan member; not an authorization or read ticket."""

    plan_sha256: str
    member_id: str
    confirmed_position: int = -1
    exhausted: bool = False

    def __post_init__(self) -> None:
        if any(type(value) is not str or fullmatch(r"[0-9a-f]{64}", value) is None
               for value in (self.plan_sha256, self.member_id)):
            raise ValueError("Locator checkpoint must bind exact plan and member digests")
        if type(self.confirmed_position) is not int or not -1 <= self.confirmed_position <= _MAX_I64:
            raise ValueError("Invalid exclusive physical locator")
        if type(self.exhausted) is not bool:
            raise ValueError("Invalid physical member exhaustion marker")

    def to_token(self) -> str:
        """Canonical opaque token shared with the Coordinator; no credential or query receipt."""
        return (f"{_CHECKPOINT_PREFIX}{self.plan_sha256}:{self.member_id}:"
                f"{self.confirmed_position}:{int(self.exhausted)}")

    @classmethod
    def from_token(cls, token: str) -> LocatorCheckpoint:
        match = fullmatch(_CHECKPOINT_TOKEN, token) if type(token) is str else None
        if match is None:
            raise ValueError("Invalid physical Dataset checkpoint token")
        plan, member, position, exhausted = match.groups()
        return cls(plan, member, int(position), exhausted == "1")


@dataclass(frozen=True, slots=True)
class LocatorPageCandidate:
    """Verified candidate only; the caller must publish its draft and checkpoint together."""

    checkpoint: LocatorCheckpoint
    row_count: int


@dataclass(frozen=True, slots=True)
class VerifiedLocatorPage:
    """The application must commit its work before persisting the returned candidate checkpoint."""

    batches: tuple[RecordBatch, ...]
    candidate: LocatorCheckpoint

    @property
    def exhausted(self) -> bool:
        return self.candidate.exhausted


def verify_locator_page(
    stream: QueryBatchStream, checkpoint: LocatorCheckpoint,
    expected_schema: Schema, max_rows: int, max_bytes: int, *, read_id: str,
) -> VerifiedLocatorPage:
    """Verify and retain only one bounded page; reject partial, failed and reordered results.

    This requires the server-authored Fetch(Sort(locator ASC)) plan, one exact admitted member, and
    a QueryBatchStream whose endpoint is already bound to that execution's exact source revision.
    It must never be applied to arbitrary SQL or inferred from an unnamed dense row offset.
    """
    batches: list[RecordBatch] = []
    verified = _verify_locator_page(stream, checkpoint, expected_schema, max_rows, max_bytes, read_id=read_id,
                                    declare_schema=lambda _: None, append=batches.append)
    return VerifiedLocatorPage(tuple(batches), verified.checkpoint)


def _verify_locator_page(
    stream: QueryBatchStream, checkpoint: LocatorCheckpoint, expected_schema: Schema,
    max_rows: int, max_bytes: int, *, read_id: str,
    declare_schema: Callable[[Schema], None], append: Callable[[RecordBatch], None],
) -> LocatorPageCandidate:
    """Stream each bounded verified batch to an uncommitted draft, never advance application state."""
    # The caller should not open an already exhausted member. Every validation
    # failure nevertheless closes a stream already handed to this owned reader.
    with stream:
        if checkpoint.exhausted:
            raise DatasetReadError("Physical Dataset checkpoint member is exhausted")
        if type(max_rows) is not int or not 0 < max_rows <= MAX_PAGE_ROWS:
            raise ValueError("Locator page row bound exceeds the qualified maximum")
        if type(max_bytes) is not int or not 0 < max_bytes <= MAX_PAGE_BYTES:
            raise ValueError("Locator page byte bound exceeds the qualified maximum")

        import pyarrow as pa

        if POSITION in expected_schema.names or not expected_schema.names:
            raise ValueError("Locator is internal and cannot be part of the application projection")
        # Native ResultSchemaOrdinals tags every projected field, including the hidden locator.
        # Verify that transport identity before exposing the original application schema.
        fields = [pa.field(POSITION, pa.int64(), nullable=False), *expected_schema]
        if any(_RESULT_ORDINAL in (field.metadata or {}) for field in expected_schema):
            raise ValueError("Transport ordinals cannot be part of the application projection")
        wire_schema = pa.schema([
            field.with_metadata({**(field.metadata or {}), _RESULT_ORDINAL: str(index).encode("ascii")})
            for index, field in enumerate(fields)
        ], metadata=expected_schema.metadata)
        rows = 0
        bytes_seen = 0
        previous = checkpoint.confirmed_position
        # QueryBatchStream already bounds each Flight message and confirms successful terminal EOF.
        if stream.schema is None or not stream.schema.equals(wire_schema, check_metadata=True):
            raise DatasetReadError("Locator stream differs from its admitted schema")
        declare_schema(expected_schema)
        for batch in stream:
            if not batch.schema.equals(wire_schema, check_metadata=True) or batch.num_rows <= 0:
                raise DatasetReadError("Locator batch does not match its exact nonempty schema")
            rows += batch.num_rows
            bytes_seen += batch.get_total_buffer_size()
            if rows > max_rows or bytes_seen > max_bytes:
                raise DatasetReadError("Locator page exceeds its bounded row or byte budget")
            for position in batch.column(0).to_pylist():
                if type(position) is not int or position < 0 or position <= previous:
                    raise DatasetReadError("Locator sequence is null, duplicated or not strictly advancing")
                previous = position
            # The caller may stream into its own uncommitted output. Individual
            # batches are validated first; only the final candidate follows whole-page EOF and close.
            append(pa.RecordBatch.from_arrays(batch.columns[1:], schema=expected_schema))
            del batch
        terminal = stream.terminal_status
        if terminal is None or terminal.state != "FINISHED" or terminal.query_id != read_id:
            raise DatasetReadError("Locator page lacks confirmed successful terminal EOF")
    # A full page may still have a successor. Only a short (possibly empty) successful page proves exhaustion.
    candidate = LocatorCheckpoint(checkpoint.plan_sha256, checkpoint.member_id, previous, rows < max_rows)
    return LocatorPageCandidate(candidate, rows)


def _output_projection(manifest: SnapshotDatasetManifest, schema: Schema) -> tuple[str, ...]:
    # The immutable manifest still identifies the entire protected authorized
    # output. An application may ask for a nonempty ordered subset of those names.
    columns = tuple(schema.names)
    if (not columns or len(columns) > 4096 or len(set(columns)) != len(columns)
            or POSITION in columns or not set(columns).issubset(manifest.columns)):
        raise ProtocolError("Physical Dataset schema differs from the immutable projection")
    return columns


def consume_locator_page(
    client: Client, receipt: dict, manifest: SnapshotDatasetManifest,
    checkpoint: LocatorCheckpoint, expected_schema: Schema, max_rows: int, max_bytes: int,
    commit: Callable[[tuple[RecordBatch, ...], LocatorCheckpoint], None], *,
    deadline: float | None = None,
) -> LocatorCheckpoint:
    """Consume an actual internally admitted Flight page and confirm application progress.

    A successful Worker dispatch is not a consumer acknowledgement. This helper requires
    the exact server receipt, actual ordered Flight data, successful terminal status for
    that query and close intent for its retained read. Only then does it invoke the
    application callback. The callback must commit its payload and candidate checkpoint
    together under the application's durable owner; success returns that checkpoint.
    A failed callback cannot advance the returned position. Never retry or persist a
    candidate automatically: application transaction recovery controls replay.
    """
    page = _consume_locator_receipt(
        client, receipt, manifest, checkpoint, expected_schema, max_rows, deadline=deadline,
        read_page=lambda stream, read_id: verify_locator_page(
            stream, checkpoint, expected_schema, max_rows, max_bytes, read_id=read_id))
    # The existing bounded tuple consumer keeps its original atomic application callback.
    commit(page.batches, page.candidate)
    return page.candidate


_Page = TypeVar("_Page")


def _consume_locator_receipt(
    client: Client, receipt: dict, manifest: SnapshotDatasetManifest,
    checkpoint: LocatorCheckpoint, expected_schema: Schema, max_rows: int,
    *, deadline: float | None, read_page: Callable[[QueryBatchStream, str], _Page],
) -> _Page:
    response = object_value(receipt, "physical Dataset page receipt")
    opened = object_value(response.get("read"), "physical Dataset read receipt")
    read_id = text(opened.get("readId"), "physical Dataset read ID")
    close_path = "/v1/training-datasets/reads/" + _component(read_id)
    primary = None
    try:
        _remaining_timeout(deadline)
        scope = object_value(response.get("scope"), "physical Dataset page scope")
        expected = {
            "catalog": manifest.catalog, "schema": manifest.schema, "name": manifest.name,
            "version": manifest.version, "schemaSha256": manifest.schema_sha256,
            "columns": list(_output_projection(manifest, expected_schema)), "checkpointToken": checkpoint.to_token(),
            "maxRows": max_rows,
        }
        if scope != expected or type(scope.get("version")) is not int or type(scope.get("maxRows")) is not int:
            raise ProtocolError("Physical Dataset receipt differs from the exact admitted page scope")
        if opened.get("manifestSha256") != manifest.manifest_sha256:
            raise ProtocolError("Physical Dataset receipt differs from its immutable manifest")
        _check_expiry(manifest.retention_until)
        try:
            expires = _epoch_ms(integer(opened.get("admissionDeadlineEpochMs"), "physical read deadline"),
                                "physical read deadline")
        except ValueError as exc:
            raise ProtocolError("Invalid physical Dataset read deadline") from exc
        if expires > manifest.retention_until:
            raise ProtocolError("Physical Dataset read exceeds immutable retention")
        with _open_dataset_query_stream(client, read_id, opened.get("resultEndpoint"), expires,
                                        operation_deadline=deadline) as stream:
            page = read_page(stream, read_id)
    except BaseException as exc:
        primary = exc
        raise
    finally:
        try:
            client._request_json("DELETE", close_path, accepted=(204,))
        except Exception as cleanup:
            if primary is None or isinstance(primary, GeneratorExit):
                raise
            raise primary from cleanup
    _remaining_timeout(deadline)
    _check_expiry(expires)
    # The query owner acknowledged close intent, not an application commit or GC drain proof.
    return page


def _qualification_path(manifest: SnapshotDatasetManifest) -> str:
    return _version_path(manifest.catalog, manifest.schema, manifest.name, manifest.version) + "/qualification"


def _public_path(manifest: SnapshotDatasetManifest, plan: str | None = None) -> str:
    capability = manifest.physical_read
    if capability is None:
        raise DatasetReadError("Server has not qualified stable physical reads for this Dataset")
    if plan is not None and capability.plan_sha256 is not None and plan != capability.plan_sha256:
        raise DatasetReadError("Physical Dataset checkpoint differs from its published plan")
    return _version_path(manifest.catalog, manifest.schema, manifest.name, manifest.version)


def discover_physical_member(
    client: Client, manifest: SnapshotDatasetManifest, checkpoint: LocatorCheckpoint | None = None,
) -> LocatorCheckpoint | None:
    """Private metadata-only discovery; the endpoint is disabled by default.

    The server can return an empty/end inventory without opening a Native stream.
    Existing application progress is reauthorized against the exact sealed plan.
    """
    _check_expiry(manifest.retention_until)
    _, response = client._request_json("POST", _qualification_path(manifest) + "/physical-member", body={
        "manifestSha256": manifest.manifest_sha256,
        "checkpointToken": None if checkpoint is None else checkpoint.to_token(),
    })
    wire = object_value(response, "physical Dataset member")
    plan = wire.get("planSha256")
    complete = wire.get("complete")
    token = wire.get("checkpointToken")
    if (wire.get("manifestSha256") != manifest.manifest_sha256 or type(plan) is not str
            or fullmatch(r"[0-9a-f]{64}", plan) is None or type(complete) is not bool
            or (complete != (token is None))
            or (checkpoint is not None and checkpoint.plan_sha256 != plan)):
        raise ProtocolError("Physical Dataset member differs from its exact manifest or plan")
    _check_expiry(manifest.retention_until)
    if complete:
        if checkpoint is not None and not checkpoint.exhausted:
            raise ProtocolError("Physical Dataset member completion differs from the confirmed checkpoint")
        return None
    try:
        result = LocatorCheckpoint.from_token(token)
    except ValueError as exc:
        raise ProtocolError("Invalid discovered physical Dataset member") from exc
    if result.plan_sha256 != plan or result.exhausted:
        raise ProtocolError("Physical Dataset discovery returned a different plan or exhausted member")
    if checkpoint is None or checkpoint.exhausted:
        if result.confirmed_position != -1 or (checkpoint is not None and result.member_id == checkpoint.member_id):
            raise ProtocolError("Physical Dataset discovery did not return a fresh member")
    elif result != checkpoint:
        raise ProtocolError("Physical Dataset discovery changed unexhausted application progress")
    return result


@dataclass(frozen=True, slots=True)
class LocatorMetadataCursor:
    """Metadata discovery progress, not an application row checkpoint."""

    plan_sha256: str
    last_member_id: str

    def __post_init__(self) -> None:
        LocatorCheckpoint(self.plan_sha256, self.last_member_id)


@dataclass(frozen=True, slots=True)
class LocatorMemberPage:
    plan_sha256: str
    starts: tuple[LocatorCheckpoint, ...]
    next: LocatorMetadataCursor | None


def discover_physical_members(
    client: Client, manifest: SnapshotDatasetManifest, after: LocatorMetadataCursor | None = None,
    *, limit: int = MAX_METADATA_MEMBERS, public: bool = False, deadline: float | None = None,
) -> LocatorMemberPage:
    """Private bounded metadata allocation for independently assigned Native readers.

    Each start refers to one immutable member and can be passed to the existing
    physical-page reader under fresh authorization. A short metadata page can
    have a successor. Do not substitute its continuation for consumed row state.
    """
    if type(limit) is not int or not 0 < limit <= MAX_METADATA_MEMBERS:
        raise ValueError("Invalid physical Dataset metadata page limit")
    if after is not None and not isinstance(after, LocatorMetadataCursor):
        raise ValueError("Expected a physical Dataset metadata cursor")
    _check_expiry(manifest.retention_until)
    path = (_public_path(manifest, None if after is None else after.plan_sha256)
            if public else _qualification_path(manifest))
    body = {"manifestSha256": manifest.manifest_sha256,
            "after": None if after is None else {"planSha256": after.plan_sha256, "lastMemberId": after.last_member_id},
            "limit": limit}
    if deadline is None:
        _, response = client._request_json("POST", path + "/physical-members", body=body)
    else:
        _, response = client._request_json("POST", path + "/physical-members", body=body,
                                           timeout=_remaining_timeout(deadline))
        _remaining_timeout(deadline)
    wire = object_value(response, "physical Dataset member page")
    plan = wire.get("planSha256")
    tokens = wire.get("checkpointTokens")
    next_id = wire.get("nextMemberId")
    if (set(wire) != {"manifestSha256", "planSha256", "checkpointTokens", "nextMemberId"}
            or wire.get("manifestSha256") != manifest.manifest_sha256
            or type(plan) is not str or fullmatch(r"[0-9a-f]{64}", plan) is None
            or (after is not None and after.plan_sha256 != plan)
            or type(tokens) is not list or len(tokens) > limit):
        raise ProtocolError("Physical Dataset member page differs from its exact plan")
    if public:
        _public_path(manifest, plan)
    previous = "" if after is None else after.last_member_id
    starts = []
    for token in tokens:
        try:
            start = LocatorCheckpoint.from_token(token)
        except ValueError as exc:
            raise ProtocolError("Invalid physical Dataset member start") from exc
        if (start.plan_sha256 != plan or start.confirmed_position != -1 or start.exhausted
                or start.member_id <= previous):
            raise ProtocolError("Physical Dataset member starts must advance in the same plan")
        previous = start.member_id
        starts.append(start)
    if next_id is not None and (not starts or next_id != starts[-1].member_id):
        raise ProtocolError("Physical Dataset member continuation differs from its page")
    _check_expiry(manifest.retention_until)
    return LocatorMemberPage(plan, tuple(starts),
                             None if next_id is None else LocatorMetadataCursor(plan, next_id))


def read_and_confirm_physical_page(
    client: Client, manifest: SnapshotDatasetManifest, checkpoint: LocatorCheckpoint,
    expected_schema: Schema, max_rows: int, max_bytes: int,
    commit: Callable[[tuple[RecordBatch, ...], LocatorCheckpoint], None], *, public: bool = False,
    deadline: float | None = None,
) -> LocatorCheckpoint:
    """Private route to the actual Native page owner; no retry or implicit checkpoint advancement."""
    receipt = _request_locator_page(client, manifest, checkpoint, expected_schema, max_rows, max_bytes,
                                    public=public, deadline=deadline)
    return consume_locator_page(client, receipt, manifest, checkpoint, expected_schema, max_rows, max_bytes,
                                commit, deadline=deadline)


def read_physical_page_to_draft(
    client: Client, manifest: SnapshotDatasetManifest, checkpoint: LocatorCheckpoint,
    expected_schema: Schema, max_rows: int, max_bytes: int, *,
    declare_schema: Callable[[Schema], None], append: Callable[[RecordBatch], None],
    timeout: float | None = None,
) -> LocatorPageCandidate:
    deadline = _dataset_deadline(timeout)
    receipt = _request_locator_page(client, manifest, checkpoint, expected_schema, max_rows, max_bytes,
                                    public=True, deadline=deadline)
    return _consume_locator_receipt(
        client, receipt, manifest, checkpoint, expected_schema, max_rows, deadline=deadline,
        read_page=lambda stream, read_id: _verify_locator_page(
            stream, checkpoint, expected_schema, max_rows, max_bytes, read_id=read_id,
            declare_schema=declare_schema, append=append))


def _request_locator_page(
    client: Client, manifest: SnapshotDatasetManifest, checkpoint: LocatorCheckpoint,
    expected_schema: Schema, max_rows: int, max_bytes: int, *, public: bool, deadline: float | None,
) -> dict:
    _check_expiry(manifest.retention_until)
    if checkpoint.exhausted:
        raise DatasetReadError("Physical Dataset checkpoint member is exhausted")
    if type(max_rows) is not int or not 0 < max_rows <= MAX_PAGE_ROWS:
        raise ValueError("Locator page row bound exceeds the qualified maximum")
    if type(max_bytes) is not int or not 0 < max_bytes <= MAX_PAGE_BYTES:
        raise ValueError("Locator page byte bound exceeds the qualified maximum")
    columns = _output_projection(manifest, expected_schema)
    body = {"manifestSha256": manifest.manifest_sha256, "checkpointToken": checkpoint.to_token(), "maxRows": max_rows}
    if columns != manifest.columns:
        body["columns"] = list(columns)
    path = _public_path(manifest, checkpoint.plan_sha256) if public else _qualification_path(manifest)
    if public and max_rows > manifest.physical_read.max_page_rows:
        raise ValueError("Locator page exceeds the qualified Dataset budget")
    if deadline is None:
        _, receipt = client._request_json("POST", path + "/physical-page", body=body)
    else:
        _, receipt = client._request_json("POST", path + "/physical-page", body=body,
                                          timeout=_remaining_timeout(deadline))
    return receipt


def iter_physical_member_pages(
    client_factory: Callable[[], Client], manifest: SnapshotDatasetManifest,
    after: LocatorMetadataCursor | None = None, *, limit: int = MAX_METADATA_MEMBERS, public: bool = False,
    timeout: float | None = None,
) -> Iterator[LocatorMemberPage]:
    """Enumerate immutable member assignments one metadata page at a time.

    Intended for an external dispatcher, not independent workers each scanning
    the complete inventory. The caller owns assignment and its durable metadata
    cursor. A member start is not evidence of consumption. Acquire a fresh
    authenticated Client per page and release it before yielding.
    """
    deadline = _dataset_deadline(timeout)
    while True:
        _remaining_timeout(deadline)
        with client_factory() as client:
            page = discover_physical_members(client, manifest, after, limit=limit, public=public, deadline=deadline)
        _remaining_timeout(deadline)
        yield page
        if page.next is None:
            return
        after = page.next


def consume_physical_member(
    client_factory: Callable[[], Client], manifest: SnapshotDatasetManifest,
    checkpoint: LocatorCheckpoint, expected_schema: Schema, *,
    max_rows: int, max_bytes: int, max_pages: int,
    commit: Callable[[LocatorCheckpoint, tuple[RecordBatch, ...], LocatorCheckpoint], None],
    public: bool = False, timeout: float | None = None,
) -> LocatorCheckpoint:
    """Consume a bounded number of pages within one externally assigned member.

    Each page is fully verified through Flight EOF, terminal query success and
    acknowledged close intent before calling commit(previous, batches, next).
    The application owns the atomic publication of its work and checkpoint,
    including an empty final page's exhaustion marker. It may stop between any
    two pages and reopen its durable checkpoint with a fresh Client. No retry,
    implicit checkpoint, reassignment, training or scheduler is provided. If
    a callback or later cleanup fails, recover from the application's durable
    state, not this call's return value. Retain only one bounded page at a time.
    This is a private qualification helper, not a public serving capability.
    """
    if not isinstance(checkpoint, LocatorCheckpoint):
        raise ValueError("Expected an application-confirmed locator checkpoint")
    if type(max_pages) is not int or max_pages <= 0:
        raise ValueError("Member consumption requires a positive page budget")
    if type(max_rows) is not int or not 0 < max_rows <= MAX_PAGE_ROWS:
        raise ValueError("Locator page row bound exceeds the qualified maximum")
    if type(max_bytes) is not int or not 0 < max_bytes <= MAX_PAGE_BYTES:
        raise ValueError("Locator page byte bound exceeds the qualified maximum")

    deadline = _dataset_deadline(timeout)
    # A completed member consumes no new authorization or query. For incomplete
    # members the supplied start/checkpoint is reauthorized by each server read.
    for _ in range(max_pages):
        if checkpoint.exhausted:
            break
        _remaining_timeout(deadline)
        with client_factory() as client:
            candidate = read_and_confirm_physical_page(
                client, manifest, checkpoint, expected_schema, max_rows, max_bytes,
                lambda batches, end: commit(checkpoint, batches, end), public=public, deadline=deadline,
            )
        # Update in-memory progress only after the application callback returns.
        # Persisted progress is authoritative across process or connection loss.
        checkpoint = candidate
    return checkpoint
