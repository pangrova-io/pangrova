"""Authenticated Dataset manifest discovery, page planning and exact range streaming."""

from __future__ import annotations

from base64 import b64decode, b64encode
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass, replace
from re import fullmatch
from datetime import datetime, timezone
from hashlib import sha256
from time import monotonic
from typing import TYPE_CHECKING, BinaryIO
from urllib.parse import quote

from .client import Client, QueryBatchStream, _positive
from ._arrow_ipc import require_ipc_output, CompleteIpcOutput, write_ipc_batches
from .dataset_tensor import DatasetVariableTensorLayout, _binary_cell_views, parse_tensor_layouts, parse_variable_tensor_layouts
from .errors import ProtocolError
from .models import ResultEndpoint, integer, object_value, text
from .dataset import (
    DatasetPhysicalRead,
    DatasetRangeExpired,
    DatasetRangeRequest,
    DatasetRangeSession,
    DatasetReadError,
    DatasetSourceVersion,
    DatasetVersionStatus,
    MaterializedDatasetManifest,
    SnapshotDatasetManifest,
    RecordBatch,
    _MAX_SOURCE_VERSIONS,
    _canonical_source_versions,
    _check_expiry,
    _epoch_ms,
    _projection,
)

if TYPE_CHECKING:
    from numpy import ndarray
    from pyarrow import RecordBatchReader, Schema

_ORDER_VERSION = "artifact-manifest-order-v1"
_MAX_PAGE_OBJECTS = 256
_MAX_PAGE_BYTES = 64 * 1024 * 1024
_MAX_BATCH_ROWS = 65_536
_MAX_BATCH_BYTES = 64 * 1024 * 1024


def _dataset_deadline(timeout: float | None) -> float | None:
    return None if timeout is None else monotonic() + _positive(timeout, "Dataset timeout")


def _remaining_timeout(deadline: float | None) -> float | None:
    if deadline is None:
        return None
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise TimeoutError("Dataset operation deadline exceeded")
    return remaining


def _component(value: str) -> str:
    if (type(value) is not str or not value.strip() or value in (".", "..")
            or any(c in "/\\?#" or ord(c) < 32 or ord(c) == 127 for c in value)):
        raise ValueError("dataset identifier must be one nonempty path component")
    return quote(value, safe="")


def _version_path(catalog: str, schema: str, name: str, version: int) -> str:
    if type(version) is not int or version <= 0:
        raise ValueError("dataset version must be a positive integer")
    return "/v1/training-datasets/" + "/".join(_component(x) for x in (catalog, schema, name)) + f"/versions/{version}"


def _source_versions(response: dict) -> tuple[DatasetSourceVersion, ...]:
    # Every current public lifecycle response must include its enrolled
    # authorized source set, even before publication or after retirement.
    wire = response.get("sourceVersions")
    if not isinstance(wire, list) or not 1 <= len(wire) <= _MAX_SOURCE_VERSIONS:
        raise ProtocolError("Dataset source versions must be a bounded nonempty list")
    try:
        versions = []
        for item in wire:
            if not isinstance(item, dict) or set(item) != {"sourceId", "format", "snapshot"}:
                raise ValueError("Invalid Dataset source version fields")
            versions.append(DatasetSourceVersion(item["sourceId"], item["format"], item["snapshot"]))
        return _canonical_source_versions(versions)
    except (TypeError, ValueError) as exc:
        raise ProtocolError("Invalid Dataset source version set") from exc


def get_dataset_version_status(client: Client, catalog: str, schema: str, name: str, version: int) -> DatasetVersionStatus:
    """Inspect any retained lifecycle state, including pending/failed/retired versions."""
    _, response = client._request_json("GET", _version_path(catalog, schema, name, version))
    return _version_status(catalog, schema, name, version, response)


def _version_status(catalog: str, schema: str, name: str, version: int, response: dict) -> DatasetVersionStatus:
    if (response.get("catalog"), response.get("schema"), response.get("name"), response.get("version")) != (
        catalog, schema, name, version
    ) or type(response.get("version")) is not int:
        raise ProtocolError("Dataset identity differs from requested version")
    state = response.get("state")
    if state not in ("DEFINED", "PUBLISHING", "PUBLISHED", "FAILED", "RETIRING", "RETIRED"):
        raise ProtocolError("Unknown Dataset lifecycle state")
    strategy, capability = response.get("readStrategy"), response.get("readCapability")
    if (strategy, capability) not in (("SNAPSHOT", "SNAPSHOT_SQL"), ("MATERIALIZED", "MATERIALIZED_RANGE")):
        raise ProtocolError("Unknown Dataset read strategy or capability")
    manifest, schema_digest = response.get("manifestSha256"), response.get("schemaSha256")
    if (not isinstance(schema_digest, str) or fullmatch(r"[0-9a-f]{64}", schema_digest) is None
            or (manifest is not None and (not isinstance(manifest, str) or fullmatch(r"[0-9a-f]{64}", manifest) is None))
            or (state == "PUBLISHED" and manifest is None)):
        raise ProtocolError("Invalid Dataset manifest or schema digest")
    if not isinstance(response.get("columns"), list):
        raise ProtocolError("Dataset columns must be ordered names")
    try:
        columns = _projection(response["columns"])
        retention = integer(response.get("retentionUntilEpochMs"), "Dataset retention")
        _epoch_ms(retention, "Dataset retention")
    except (TypeError, ValueError) as exc:
        raise ProtocolError("Invalid Dataset columns or retention") from exc
    order, epoch, counts = response.get("orderVersion"), response.get("epoch"), response.get("splitRowCounts")
    generation, job = response.get("generation"), response.get("jobId")
    rows = None
    if strategy == "SNAPSHOT":
        if any(value is not None for value in (order, epoch, counts, generation, job)):
            raise ProtocolError("Logical snapshot cannot advertise materialized row order or objects")
    else:
        if order != _ORDER_VERSION or type(epoch) is not int or epoch != 0:
            raise ProtocolError("Unsupported dataset manifest ordering contract")
        if counts is not None:
            if not isinstance(counts, dict) or set(counts) != {"all"}:
                raise ProtocolError("Expected all Dataset row count")
            rows = integer(counts["all"], "Dataset row count")
            if rows < 0:
                raise ProtocolError("Invalid Dataset row count")
        if any(value is not None and (not isinstance(value, str) or not value.strip()) for value in (generation, job)):
            raise ProtocolError("Invalid Dataset generation identity")
        if state == "PUBLISHED" and (rows is None or generation is None or job is None):
            raise ProtocolError("Published materialization lacks complete generation metadata")
    sources = _source_versions(response)
    physical = response.get("physicalRead")
    descriptor = None
    if physical is not None:
        try:
            if (type(physical) is not dict or set(physical) != {"contractVersion", "planSha256", "maxPageRows"}
                    or state != "PUBLISHED" or strategy != "SNAPSHOT"):
                raise ValueError("Unexpected physical Dataset metadata")
            descriptor = DatasetPhysicalRead(
                physical["contractVersion"], physical["planSha256"], physical["maxPageRows"])
        except (TypeError, ValueError) as exc:
            raise ProtocolError("Invalid qualified physical Dataset metadata") from exc
    tensors = parse_tensor_layouts(response.get("tensorColumns"), columns)
    variable_tensors = parse_variable_tensor_layouts(response.get("variableTensorColumns"), columns)
    if len({layout.column for layout in (*tensors, *variable_tensors)}) != len(tensors) + len(variable_tensors):
        raise ProtocolError("Fixed and variable tensor metadata cannot overlap")
    if len(tensors) + len(variable_tensors) > 32:
        raise ProtocolError("Too many immutable tensor layouts")
    if (tensors or variable_tensors) and (state != "PUBLISHED" or strategy != "SNAPSHOT"):
        raise ProtocolError("Tensor metadata requires the published snapshot")
    return DatasetVersionStatus(catalog, schema, name, version, state, strategy, capability, manifest,
                                schema_digest, columns, retention, sources,
                                row_count=rows, order_version=order, generation=generation, job_id=job,
                                physical_read=descriptor, tensor_columns=tensors,
                                variable_tensor_columns=variable_tensors)


def _published(client: Client, catalog: str, schema: str, name: str, version: int) -> DatasetVersionStatus:
    status = get_dataset_version_status(client, catalog, schema, name, version)
    if status.state != "PUBLISHED":
        raise ProtocolError("Dataset version is not published")
    return status


def _snapshot_manifest(status: DatasetVersionStatus) -> SnapshotDatasetManifest:
    if status.read_strategy != "SNAPSHOT":
        raise ProtocolError("Dataset is not a logical snapshot")
    if status.manifest_sha256 is None:
        raise ProtocolError("Published snapshot lacks its immutable manifest")
    manifest = SnapshotDatasetManifest(status.catalog, status.schema, status.name, status.version,
        status.manifest_sha256, status.schema_sha256, status.columns, status.retention_until_epoch_ms,
        status.source_versions, status.physical_read, status.tensor_columns, status.variable_tensor_columns)
    _check_expiry(manifest.retention_until)
    return manifest


def _materialized_manifest(status: DatasetVersionStatus) -> MaterializedDatasetManifest:
    if status.read_strategy != "MATERIALIZED":
        raise ProtocolError("Dataset is not an ordered materialization")
    if status.manifest_sha256 is None or status.order_version is None or status.row_count is None:
        raise ProtocolError("Published materialization lacks its ordered manifest")
    manifest = MaterializedDatasetManifest(status.catalog, status.schema, status.name, status.version,
        status.manifest_sha256, status.schema_sha256, status.order_version, status.columns,
        status.row_count, status.retention_until_epoch_ms, status.source_versions)
    _check_expiry(manifest.retention_until)
    return manifest


def get_dataset_manifest(client: Client, catalog: str, schema: str, name: str,
                         version: int, *, timeout: float | None = None
                         ) -> SnapshotDatasetManifest | MaterializedDatasetManifest:
    """Discover the exact immutable publication, including its canonical source version vector.

    Returns the actual operation-specific manifest; it never interprets snapshot SQL as an
    ordered range or fabricates a row count.
    """
    if timeout is None:
        status = _published(client, catalog, schema, name, version)
    else:
        deadline = _dataset_deadline(timeout)
        _, response = client._request_json("GET", _version_path(catalog, schema, name, version),
                                           timeout=_remaining_timeout(deadline))
        status = _version_status(catalog, schema, name, version, response)
        if status.state != "PUBLISHED":
            raise ProtocolError("Dataset version is not published")
        _remaining_timeout(deadline)
    if status.read_strategy == "SNAPSHOT":
        return _snapshot_manifest(status)
    return _materialized_manifest(status)


def get_snapshot_dataset_manifest(client: Client, catalog: str, schema: str,
                                  name: str, version: int) -> SnapshotDatasetManifest:
    """Load one logical Dataset reference, not an ordered materialized range."""
    return _snapshot_manifest(_published(client, catalog, schema, name, version))


def get_materialized_dataset_manifest(client: Client, catalog: str, schema: str,
                                      name: str, version: int) -> MaterializedDatasetManifest:
    """Load an explicitly versioned ordered materialization, never a mutable latest alias."""
    return _materialized_manifest(_published(client, catalog, schema, name, version))


@contextmanager
def _open_dataset_query_stream(client: Client, read_id: str, endpoint_wire: dict,
                               expires: datetime, operation_deadline: float | None) -> Iterator[QueryBatchStream]:
    """Use the existing admitted query authority for either Dataset read strategy."""
    _check_expiry(expires)
    endpoint = ResultEndpoint.from_wire(endpoint_wire)
    remaining = min(client.query_timeout, (expires - datetime.now(timezone.utc)).total_seconds())
    if remaining <= 0:
        raise DatasetRangeExpired("Dataset read expired before Flight open")
    # readId is the server's exact ordinary query execution. These receipts do
    # not carry a signed HA owner route: never invent one, follow a replacement
    # ingress, or replay a consumed Flight result after owner unavailability.
    query = client._resume_dataset_query(read_id, endpoint_wire)
    deadline = monotonic() + remaining
    if operation_deadline is not None:
        deadline = min(deadline, operation_deadline)
    flight_timeout = remaining if operation_deadline is None else _remaining_timeout(deadline)
    with client.open_result(endpoint, timeout=flight_timeout) as flight:
        _check_expiry(expires)
        _remaining_timeout(operation_deadline)
        with QueryBatchStream(query, flight, deadline, None, dataset_endpoint=endpoint) as stream:
            yield stream


@contextmanager
def open_snapshot_dataset(client: Client, manifest: SnapshotDatasetManifest, *,
                          timeout: float | None = None) -> Iterator[QueryBatchStream]:
    """Stream the full defined snapshot projection through an ordinary SQL query.

    No stable row count/order or ordinal resume is implied. The current ingress
    must confirm terminal query success after Flight EOF. No fabricated HA route
    ticket, automatic retry or fallback to a new snapshot is used.
    """
    with _open_snapshot_dataset(client, manifest, _dataset_deadline(timeout)) as stream:
        yield stream


@contextmanager
def _open_snapshot_dataset(client: Client, manifest: SnapshotDatasetManifest,
                           deadline: float | None) -> Iterator[QueryBatchStream]:
    _check_expiry(manifest.retention_until)
    path = _version_path(manifest.catalog, manifest.schema, manifest.name, manifest.version)
    _, response = client._request_json("POST", path + "/open-snapshot",
                                      body={"manifestSha256": manifest.manifest_sha256},
                                      timeout=_remaining_timeout(deadline))
    with _owned_read(client, response) as read_id:
        expires = _snapshot_expiry(response, manifest.manifest_sha256, manifest.retention_until, deadline)
        with _open_dataset_query_stream(client, read_id, response.get("resultEndpoint"), expires, deadline) as stream:
            if tuple(stream.schema.names) != manifest.columns:
                raise ProtocolError("Snapshot result schema differs from the defined projection")
            yield stream
            terminal = stream.terminal_status
    if terminal is not None:
        _check_expiry(expires)
        _remaining_timeout(deadline)


def _snapshot_expiry(response: dict, manifest: str, retention: datetime, deadline: float | None) -> datetime:
    _remaining_timeout(deadline)
    if response.get("manifestSha256") != manifest:
        raise ProtocolError("Snapshot read receipt differs from the immutable manifest")
    try:
        expires = _epoch_ms(integer(response.get("admissionDeadlineEpochMs"), "snapshot read deadline"),
                            "snapshot read deadline")
    except ValueError as exc:
        raise ProtocolError("Invalid snapshot read deadline") from exc
    if expires > retention:
        raise ProtocolError("Snapshot read deadline exceeds immutable retention")
    return expires


@contextmanager
def _owned_read(client: Client, response: dict) -> Iterator[str]:
    """Own cleanup from receipt of the read ID, including any subsequent admission validation failure."""
    read_id = text(response.get("readId"), "dataset read ID")
    close_path = "/v1/training-datasets/reads/" + _component(read_id)
    primary = None
    try:
        yield read_id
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


def _wire_range(request: DatasetRangeRequest) -> dict:
    identity = request.manifest
    if identity.order_version != _ORDER_VERSION:
        raise ValueError("Only the published all split and immutable order version are supported in phase one")
    return {
        "catalog": identity.catalog, "schema": identity.schema, "name": identity.name,
        "version": identity.version, "manifestSha256": identity.manifest_sha256,
        "split": "all", "epoch": 0, "orderVersion": identity.order_version,
        "start": request.start, "stop": request.stop, "columns": list(request.columns),
    }


@dataclass(frozen=True, slots=True)
class DatasetPage:
    """The immutable prefix and full referenced storage bytes of one page."""

    request: DatasetRangeRequest
    full_object_bytes: int
    object_count: int


def next_dataset_page(client: Client, request: DatasetRangeRequest, *,
                      timeout: float | None = None) -> DatasetPage:
    """Plan one bounded page in a logical shard without opening a read lease.

    The Coordinator chooses deterministic immutable manifest segment boundaries
    using full object sizes, count and admitted storage limits. No raw object
    URI, version identity or Flight ticket is part of this metadata exchange.
    """
    return _next_dataset_page(client, request, _dataset_deadline(timeout))


def _next_dataset_page(client: Client, request: DatasetRangeRequest, deadline: float | None) -> DatasetPage:
    body = _wire_range(request)
    _check_expiry(request.manifest.retention_until)
    _, response = client._request_json("POST", "/v1/training-datasets/next-page", body=body,
                                      timeout=_remaining_timeout(deadline))
    _remaining_timeout(deadline)
    if set(response) != {"range", "pageStop", "fullObjectBytes", "objectCount"}:
        raise ProtocolError("Dataset page planner returned invalid metadata fields")
    echo = object_value(response.get("range"), "dataset page request echo")
    if echo != body or any(type(echo.get(field)) is not int for field in ("version", "epoch", "start", "stop")):
        raise ProtocolError("Dataset page receipt differs from the exact immutable range")
    page_stop = integer(response.get("pageStop"), "dataset page stop")
    full_bytes = integer(response.get("fullObjectBytes"), "dataset page full object bytes")
    object_count = integer(response.get("objectCount"), "dataset page object count")
    if not request.start < page_stop <= request.stop:
        raise ProtocolError("Dataset page does not make contiguous progress within its logical range")
    if not 0 < full_bytes <= _MAX_PAGE_BYTES or not 0 < object_count <= _MAX_PAGE_OBJECTS:
        raise ProtocolError("Dataset page exceeds the immutable storage metadata bounds")
    _check_expiry(request.manifest.retention_until)
    page = DatasetPage(replace(request, stop=page_stop), full_bytes, object_count)
    _remaining_timeout(deadline)
    return page


def iter_dataset_pages(client_factory: Callable[[], Client],
                       request: DatasetRangeRequest, *, timeout: float | None = None) -> Iterator[DatasetPage]:
    """Lazily plan bounded, contiguous pages of an immutable materialized range.

    Own only one authenticated metadata call at a time and release its Client
    before yielding the descriptor. No Flight query is opened. The descriptors
    describe storage work only; they do not acknowledge consumption, authorize
    reads, or guarantee the number of rows in a future Arrow batch. Open the
    planned ranges through open_dataset_range under current authorization.
    Optional timeout is a single monotonic budget in seconds from first iteration.
    """
    deadline = _dataset_deadline(timeout)
    position = request.start
    while position < request.stop:
        _remaining_timeout(deadline)
        with client_factory() as client:
            page = _next_dataset_page(client, replace(request, start=position), deadline)
        _remaining_timeout(deadline)
        yield page
        position = page.request.stop


def _verified_page_batches(stream: QueryBatchStream, request: DatasetRangeRequest, expires: datetime,
                           finish_read: Callable[[], None]):
    """Verify the transport page itself, including direct SDK callers.

    Earlier delivered batches cannot be recalled after a later failure. The
    final batch is withheld until clean EOF proves exact page cardinality,
    the authoritative live query confirms FINISHED, and the original read-close
    intent is accepted. This iterator retains only the current Arrow batch and
    the final EOF/status probe.
    """
    position = request.start
    while position < request.stop:
        _check_expiry(expires)
        try:
            batch = next(stream)
        except StopIteration as error:
            raise DatasetReadError("dataset stream ended before the exact requested range") from error
        _check_expiry(expires)
        rows = batch.num_rows
        retained = batch.get_total_buffer_size()
        if type(rows) is not int or not 0 < rows <= _MAX_BATCH_ROWS:
            raise DatasetReadError("dataset batch row count is empty, invalid or exceeds its bound")
        if type(retained) is not int or not 0 <= retained <= _MAX_BATCH_BYTES:
            raise DatasetReadError("dataset batch exceeds its byte bound")
        if tuple(batch.schema.names) != request.columns:
            raise DatasetReadError("dataset batch schema differs from the exact projection order")
        end = position + rows
        if end > request.stop:
            raise DatasetReadError("dataset stream exceeds the exact requested range")
        if end == request.stop:
            try:
                next(stream)
            except StopIteration:
                terminal = stream.terminal_status
                if terminal is None or terminal.state != "FINISHED":
                    raise DatasetReadError("dataset stream lacks confirmed successful terminal EOF")
            else:
                raise DatasetReadError("dataset stream contains extra rows after the requested range")
            _check_expiry(expires)
            finish_read()
            _check_expiry(expires)
        try:
            yield batch
        finally:
            # GeneratorExit or an application exception can unwind a yield.
            # Clear the batch even when a closed frame remains referenced.
            del batch
        position = end


@contextmanager
def open_dataset_range(client: Client, request: DatasetRangeRequest, *,
                       timeout: float | None = None) -> Iterator[DatasetRangeSession]:
    """Open exactly one admitted page; own its receipt until idempotent close.

    Direct callers receive streaming bounded batches; the last one is not
    exposed until exact cardinality, clean Flight EOF and the exact query's
    terminal FINISHED status and close intent are verified. A successful DELETE acknowledges
    close/cancel intent; physical Worker drain
    remains the server's responsibility. No request or expired ticket is retried.
    """
    with _open_dataset_range(client, request, _dataset_deadline(timeout)) as session:
        yield session


@contextmanager
def _open_dataset_range(client: Client, request: DatasetRangeRequest,
                        deadline: float | None) -> Iterator[DatasetRangeSession]:
    body = _wire_range(request)
    _check_expiry(request.manifest.retention_until)
    _, response = client._request_json("POST", "/v1/training-datasets/open-range", body=body,
                                      timeout=_remaining_timeout(deadline))
    # Once an ID has been returned, release that exact read even if its other
    # receipt fields are malformed or the Flight stream cannot be opened.
    read_id = text(response.get("readId"), "dataset read ID")
    close_path = "/v1/training-datasets/reads/" + _component(read_id)
    close_attempted = False

    def close_read() -> None:
        nonlocal close_attempted
        if not close_attempted:
            # A failed response may mean the server received the original close.
            # Never send a second DELETE or present this page as completed.
            close_attempted = True
            client._request_json("DELETE", close_path, accepted=(204,))

    def finish_read() -> None:
        close_read()
        _remaining_timeout(deadline)

    primary = None
    try:
        _remaining_timeout(deadline)  # The original read ID is already owned for cleanup.
        echo = object_value(response.get("range"), "dataset range echo")
        if echo != body or any(type(echo.get(field)) is not int for field in ("version", "epoch", "start", "stop")):
            raise ProtocolError("Dataset read receipt differs from the exact immutable range")
        try:
            expires = _epoch_ms(integer(response.get("expiresAtEpochMs"), "dataset read expiry"), "dataset read expiry")
        except ValueError as exc:
            raise ProtocolError("Invalid dataset read expiry") from exc
        if expires > request.manifest.retention_until:
            raise ProtocolError("Dataset read expiry exceeds immutable manifest retention")
        with _open_dataset_query_stream(client, read_id, response.get("resultEndpoint"), expires, deadline) as stream:
            if tuple(stream.schema.names) != request.columns:
                raise ProtocolError("Dataset result schema differs from the exact projection")
            # Close the suspended generator before releasing its transport and
            # admission. Retaining a session after context exit must not retain
            # the last delivered Arrow batch or leave a readable iterator.
            with closing(_verified_page_batches(stream, request, expires, finish_read)) as batches:
                yield DatasetRangeSession(request, expires, batches)
    except BaseException as exc:
        primary = exc
        raise
    finally:
        try:
            close_read()
        except Exception as cleanup:
            # On primary failure preserve both the original error and failed
            # close. GeneratorExit is invisible to callers of generator.close(),
            # so a failed cleanup must explicitly surface on that path instead.
            if primary is None or isinstance(primary, GeneratorExit):
                raise
            raise primary from cleanup


def export_dataset_range_arrow_ipc(client: Client, request: DatasetRangeRequest, output: BinaryIO, *,
                                   timeout: float | None = None) -> int:
    """Stream one already planned exact materialized page into a caller-owned Arrow IPC draft.

    Successful return follows exact cardinality, terminal FINISHED and accepted
    read close. The caller publishes or discards the draft; this function does
    not close the output, retry a read or advance a consumer checkpoint.
    """
    require_ipc_output(output)
    deadline = _dataset_deadline(timeout)
    with _open_dataset_range(client, request, deadline) as session:
        rows = write_ipc_batches(output, session.batches, schema_error=DatasetReadError)
    _remaining_timeout(deadline)
    return rows


def export_snapshot_dataset_arrow_ipc(client: Client, manifest: SnapshotDatasetManifest,
                                      output: BinaryIO, *, timeout: float | None = None) -> int:
    """Stream the full published snapshot projection into a caller-owned Arrow IPC draft.

    Returns only the row count observed after terminal FINISHED and accepted
    read close, never a stable snapshot ordinal or cardinality guarantee.
    Even an empty snapshot retains the exact Flight schema.
    """
    require_ipc_output(output)
    deadline = _dataset_deadline(timeout)
    with _open_snapshot_dataset(client, manifest, deadline) as stream:
        rows = write_ipc_batches(output, stream, stream.schema, schema_error=DatasetReadError)
    _remaining_timeout(deadline)
    return rows


@dataclass(frozen=True, slots=True)
class DatasetClientReader:
    """Process-local Client factory for paged reads.

    Supply a callable that builds a fresh Client for each page (and
    obtains current authorization locally). Never serialize a live Client or
    an old read token.
    """

    client_factory: Callable[[], Client]

    @contextmanager
    def __call__(self, request: DatasetRangeRequest, *, timeout: float | None = None) -> Iterator[DatasetRangeSession]:
        with _open_planned_page(self.client_factory, request, _dataset_deadline(timeout)) as session:
            yield session


@contextmanager
def _open_planned_page(client_factory: Callable[[], Client], request: DatasetRangeRequest,
                       deadline: float | None) -> Iterator[DatasetRangeSession]:
    _remaining_timeout(deadline)
    with client_factory() as client:
        page = _next_dataset_page(client, request, deadline)
        with _open_dataset_range(client, page.request, deadline) as session:
            yield session


@contextmanager
def iter_dataset_range(client_factory: Callable[[], Client], request: DatasetRangeRequest, *,
                       timeout: float | None = None):
    """Read a logical range as verified contiguous pages and Arrow batches.

    Each result is (start, stop, batch) in immutable global ordinal order
    with one exact Arrow schema across all pages. Consumers persist their own
    next ordinal after consuming a batch. No training topology, checkpoint
    or automatic retry is managed here. Optional timeout covers every page's
    metadata, admission, Flight and terminal observation under one monotonic
    budget; the entered read still receives its ordinary cleanup on abandonment.
    """
    with _iter_dataset_range(client_factory, request, _dataset_deadline(timeout)) as stream:
        yield stream


@contextmanager
def _iter_dataset_range(client_factory: Callable[[], Client], request: DatasetRangeRequest,
                        deadline: float | None, max_pages: int | None = None):
    if max_pages is not None and (type(max_pages) is not int or max_pages < 1):
        raise ValueError("Dataset page budget must be positive")

    def batches():
        position = request.start
        schema = None
        pages = 0
        while position < request.stop:
            if max_pages is not None and pages >= max_pages:
                raise DatasetReadError("Dataset logical page budget exhausted")
            pages += 1
            with _open_planned_page(client_factory, replace(request, start=position), deadline) as session:
                # Flight fixes the schema within a stream. Compare the first
                # batch of each new nonempty admitted page, not every row or
                # batch of the same page. Schema metadata holds no row buffers.
                page_schema_checked = False
                for batch in session.batches:
                    try:
                        if not page_schema_checked:
                            if schema is None:
                                schema = batch.schema
                            elif not batch.schema.equals(schema, check_metadata=True):
                                raise DatasetReadError("Dataset logical pages differ from the original Arrow schema")
                            page_schema_checked = True
                        end = position + batch.num_rows
                        yield position, end, batch
                    finally:
                        del batch
                    position = end
                if position != session.request.stop:
                    raise DatasetReadError("dataset page did not cover its exact range")
            _remaining_timeout(deadline)

    stream = batches()
    primary = None
    try:
        yield stream
    except BaseException as exc:
        primary = exc
        raise
    finally:
        try:
            stream.close()
        except Exception as cleanup:
            if primary is None or isinstance(primary, GeneratorExit):
                raise
            if cleanup is not primary:
                raise primary from cleanup


def export_logical_dataset_range_arrow_ipc(client_factory: Callable[[], Client], request: DatasetRangeRequest,
                                           output: BinaryIO, *, timeout: float | None = None) -> int:
    """Stream one complete ordered logical range into a single caller-owned Arrow IPC draft.

    Each immutable page is planned, read and closed before the next is opened.
    Only a successful return confirms all requested rows and accepted read-close
    intent; the caller owns draft publication and any application checkpoint.
    Optional timeout is one overall monotonic budget, not renewed per page.
    """
    require_ipc_output(output)
    deadline = _dataset_deadline(timeout)
    with _iter_dataset_range(client_factory, request, deadline) as stream:
        def batches():
            for _, _, batch in stream:
                try:
                    yield batch
                finally:
                    del batch

        with closing(batches()) as payload:
            rows = write_ipc_batches(output, payload, schema_error=DatasetReadError)
    _remaining_timeout(deadline)
    return rows


@contextmanager
def iter_dataset_batches(client_factory: Callable[[], Client],
                         selection: SnapshotDatasetManifest | DatasetRangeRequest, *,
                         timeout: float | None = None, max_pages: int | None = None
                         ) -> Iterator[Iterator[tuple[int | None, int | None, RecordBatch]]]:
    """Supply Arrow batches to framework-owned consumers using the exact published read contract.

    An explicitly requested materialized range yields (start, stop, batch). An ordinary
    retained snapshot yields (None, None, batch): its rows are not a stable ordinal space.
    Both paths use the existing per-read bounds, authenticated admission and close behavior.
    The consumer owns distribution, training, transformation and checkpoint persistence.
    """
    deadline = _dataset_deadline(timeout)
    if max_pages is not None and (type(max_pages) is not int or max_pages < 1):
        raise ValueError("Dataset page budget must be positive")
    if isinstance(selection, DatasetRangeRequest):
        with _iter_dataset_range(client_factory, selection, deadline, max_pages) as stream:
            yield stream
        return
    if not isinstance(selection, SnapshotDatasetManifest):
        raise ValueError("An exact snapshot manifest or explicit ordered Dataset range is required")

    with client_factory() as client:
        with _open_snapshot_dataset(client, selection, deadline) as stream:
            def batches():
                for batch in stream:
                    try:
                        yield None, None, batch
                    finally:
                        del batch

            with closing(batches()) as converted:
                yield converted



@contextmanager
def iter_dataset_tensor_batches(client_factory: Callable[[], Client], manifest: SnapshotDatasetManifest,
                                *, timeout: float | None = None
                                ) -> Iterator[Iterator[tuple[int | None, int | None,
                                                           dict[str, tuple[ndarray | None, ...]]]]]:
    """Borrow typed, readonly tensor views from the existing authenticated Dataset batch stream."""
    if not isinstance(manifest, SnapshotDatasetManifest) or not manifest.tensor_columns:
        raise ValueError("An original snapshot manifest with fixed Tensor columns is required")
    from pyarrow.types import is_binary, is_large_binary

    deadline = _dataset_deadline(timeout)
    with client_factory() as client:
        identity = (manifest.catalog, manifest.schema, manifest.name, manifest.version)
        _, response = client._request_json("GET", _version_path(*identity), timeout=_remaining_timeout(deadline))
        current = _snapshot_manifest(_version_status(*identity, response))
        if manifest != current:
            raise ProtocolError("Tensor schema differs from the exact published Dataset manifest")
        with _open_snapshot_dataset(client, manifest, deadline) as stream:
            positions = {layout.column: stream.schema.get_field_index(layout.column)
                         for layout in manifest.tensor_columns}
            for pos in positions.values():
                if pos < 0 or not (is_binary(stream.schema.field(pos).type)
                                   or is_large_binary(stream.schema.field(pos).type)):
                    raise ProtocolError("Tensor Dataset output is not the original Arrow binary field")

            def views():
                for batch in stream:
                    columns = {}
                    for layout in manifest.tensor_columns:
                        field = batch.column(positions[layout.column])
                        columns[layout.column] = tuple(
                            layout.view(payload) for payload in _binary_cell_views(field))
                    yield None, None, columns

            with closing(views()) as batches:
                yield batches

@contextmanager
def iter_dataset_variable_tensor_batches(
    client_factory: Callable[[], Client], manifest: SnapshotDatasetManifest,
    layouts: tuple[DatasetVariableTensorLayout, ...] | None = None, *, timeout: float | None = None,
) -> Iterator[Iterator[dict[str, tuple[ndarray | None, ...]]]]:
    """Borrow binary and per-row shape columns under the exact published, immutable snapshot layout."""
    from pyarrow.types import is_binary, is_fixed_size_list, is_int32, is_large_binary, is_large_list, is_list

    if not isinstance(manifest, SnapshotDatasetManifest) or not manifest.variable_tensor_columns:
        raise ValueError("Variable tensors require original published snapshot metadata")
    if layouts is not None and layouts != manifest.variable_tensor_columns:
        raise ValueError("Caller variable tensor layouts differ from the original published metadata")
    layouts = manifest.variable_tensor_columns
    deadline = _dataset_deadline(timeout)
    with client_factory() as client:
        identity = (manifest.catalog, manifest.schema, manifest.name, manifest.version)
        _, response = client._request_json("GET", _version_path(*identity), timeout=_remaining_timeout(deadline))
        if manifest != _snapshot_manifest(_version_status(*identity, response)):
            raise ProtocolError("Variable tensor schema differs from the exact published Dataset manifest")
        with _open_snapshot_dataset(client, manifest, deadline) as stream:
            pairs = []
            for layout in layouts:
                value_pos = stream.schema.get_field_index(layout.column)
                shape_pos = stream.schema.get_field_index(layout.shape_column)
                if value_pos < 0 or shape_pos < 0:
                    raise ProtocolError("Variable tensor value or shape column is absent or ambiguous")
                value_type = stream.schema.field(value_pos).type
                shape_type = stream.schema.field(shape_pos).type
                if (not (is_binary(value_type) or is_large_binary(value_type))
                        or not (is_list(shape_type) or is_large_list(shape_type) or is_fixed_size_list(shape_type))
                        or not is_int32(shape_type.value_type)
                        or (is_fixed_size_list(shape_type) and shape_type.list_size != len(layout.axes))):
                    raise ProtocolError("Variable tensor requires Arrow binary and matching integer-list shape")
                pairs.append((layout, value_pos, shape_pos))

            def views():
                for batch in stream:
                    columns = {}
                    for layout, value_pos, shape_pos in pairs:
                        data = []
                        for payload, shape in zip(_binary_cell_views(batch.column(value_pos)),
                                                  batch.column(shape_pos), strict=True):
                            dimensions = None
                            if shape.is_valid:
                                if len(shape.values) != len(layout.axes):
                                    raise ProtocolError("Variable tensor shape rank differs from its named axes")
                                dimensions = tuple(shape.values.to_pylist())
                            data.append(layout.view(payload, dimensions))
                        columns[layout.column] = tuple(data)
                    yield columns

            with closing(views()) as batches:
                yield batches


def _ordered_reader_batches(first: RecordBatch, stream) -> Iterator[RecordBatch]:
    try:
        yield first
    finally:
        del first
    for _, _, batch in stream:
        try:
            yield batch
        finally:
            del batch


def _empty_materialized_schema_stream(client: Client, manifest: MaterializedDatasetManifest,
                                      deadline: float | None) -> tuple[Schema, bytes]:
    from pyarrow import BufferReader, ipc

    if manifest.row_count != 0:
        raise ValueError("Nonempty materialized Datasets require an explicit ordered range")
    _check_expiry(manifest.retention_until)
    path = _version_path(manifest.catalog, manifest.schema, manifest.name, manifest.version)
    _, body = client._request_json("GET", path + "?includeArrowSchema=true", timeout=_remaining_timeout(deadline))
    status = _version_status(manifest.catalog, manifest.schema, manifest.name, manifest.version, body)
    if status.state != "PUBLISHED" or _materialized_manifest(status) != manifest:
        raise ProtocolError("Empty Dataset schema differs from the requested publication")

    evidence = body.get("arrowSchema")
    if (not isinstance(evidence, dict) or evidence.get("format") != "ARROW_IPC_SCHEMA_STREAM_V1"
            or evidence.get("logicalSchemaSha256") != manifest.schema_sha256):
        raise ProtocolError("Empty Dataset lacks matching published Arrow schema evidence")
    encoded = evidence.get("ipcBase64")
    max_bytes = 1 << 20
    if not isinstance(encoded, str) or not 0 < len(encoded) <= ((max_bytes + 2) // 3) * 4:
        raise ProtocolError("Empty Dataset schema is missing or exceeds the IPC limit")
    try:
        payload = b64decode(encoded, validate=True)
    except ValueError as exc:
        raise ProtocolError("Invalid empty Dataset IPC encoding") from exc
    if len(payload) > max_bytes or sha256(payload).hexdigest() != evidence.get("ipcSha256"):
        raise ProtocolError("Empty Dataset IPC digest or byte size differs")
    if b64encode(payload).decode("ascii") != encoded:
        raise ProtocolError("Expected canonical Base64 for the empty Dataset IPC schema")
    # PyArrow also reads legacy framing. The published V1 format, like the Java
    # reader, requires a continuation marker, one metadata message, and modern EOS.
    continuation = b"\xff" * 4
    if (len(payload) <= 16 or payload[:4] != continuation
            or int.from_bytes(payload[4:8], "little") != len(payload) - 16
            or payload[-8:] != continuation + b"\x00" * 4):
        raise ProtocolError("Expected one framed Arrow IPC schema message followed by EOS")
    with BufferReader(payload) as source:
        try:
            message = ipc.read_message(source)
            if message.type != "schema" or source.tell() != len(payload) - 8:
                raise ProtocolError("Expected one Arrow IPC schema message followed by EOS")
            schema = ipc.read_schema(message)
        except (ValueError, OSError, EOFError, StopIteration) as exc:
            raise ProtocolError("Invalid published empty Dataset IPC schema") from exc
    if tuple(schema.names) != manifest.columns:
        raise ProtocolError("Empty Dataset Arrow schema differs from the published column order")
    _remaining_timeout(deadline)
    _check_expiry(manifest.retention_until)
    return schema, payload


def export_empty_dataset_arrow_ipc(client: Client, manifest: MaterializedDatasetManifest,
                                    output: BinaryIO, *, timeout: float | None = None) -> int:
    """Copy the exact published Arrow schema stream of a zero-row materialization.

    The original authenticated version metadata supplies a single schema message
    and EOS. It is validated exactly as for the standard Arrow reader; no
    Flight read, fabricated range, or checkpoint is created. Return zero rows
    only after all bytes have been written to the caller-owned draft. Neither
    reserialize the schema nor close the destination. Nonempty materializations
    must use an explicitly assigned range.
    """
    if not isinstance(manifest, MaterializedDatasetManifest):
        raise ValueError("An exact zero-row materialized Dataset manifest is required")
    require_ipc_output(output)
    deadline = _dataset_deadline(timeout)
    _, payload = _empty_materialized_schema_stream(client, manifest, deadline)
    # Borrow any supported synchronous sink. Preserve the actual published IPC
    # stream bytes, including padding and metadata, just as the Java client does.
    CompleteIpcOutput(output).write(payload)
    _remaining_timeout(deadline)
    _check_expiry(manifest.retention_until)
    return 0


@contextmanager
def open_dataset_record_batch_reader(client_factory: Callable[[], Client],
                                     selection: SnapshotDatasetManifest | MaterializedDatasetManifest | DatasetRangeRequest, *,
                                     timeout: float | None = None) -> Iterator[RecordBatchReader]:
    """Borrow a standard PyArrow RecordBatchReader over a published Dataset.

    The reader and any Arrow C Stream consumer must be used within this
    context. The SDK closes the entered Flight read on exit, including after
    early consumer close. A snapshot always exposes its Flight schema, even
    when it has no rows. For a published zero-row materialization, pass its
    exact manifest instead of inventing a range. The existing version endpoint
    supplies the recorded Arrow schema; absence is an error, not a guessed type.
    An ordered range opens its first verified batch to
    establish the exact Arrow schema, then consumes successive bounded pages
    using the original range reader. No additional row order or application
    checkpoint is implied by this reader; use iter_dataset_batches when
    verified ordinal intervals are needed. Consumers own any further buffering,
    transforms, materialization and checkpoint persistence.
    """
    from pyarrow import RecordBatchReader

    deadline = _dataset_deadline(timeout)
    if isinstance(selection, MaterializedDatasetManifest):
        with client_factory() as client:
            schema = _empty_materialized_schema_stream(client, selection, deadline)[0]
        with closing(RecordBatchReader.from_batches(schema, ())) as reader:
            yield reader
        return
    if isinstance(selection, SnapshotDatasetManifest):
        with client_factory() as client:
            with _open_snapshot_dataset(client, selection, deadline) as stream:
                with closing(RecordBatchReader.from_batches(stream.schema, stream)) as reader:
                    yield reader
        return
    if not isinstance(selection, DatasetRangeRequest):
        raise ValueError("An exact snapshot manifest or explicit ordered Dataset range is required")

    with _iter_dataset_range(client_factory, selection, deadline) as stream:
        try:
            first = next(stream)[2]
        except StopIteration as error:
            raise DatasetReadError("Nonempty Dataset range ended before its first batch") from error
        schema = first.schema
        # Explicitly close the Python producer as well as the Arrow reader:
        # an external Arrow C Stream owner may still hold the iterator.
        with closing(_ordered_reader_batches(first, stream)) as batches:
            del first
            with closing(RecordBatchReader.from_batches(schema, batches)) as reader:
                yield reader
