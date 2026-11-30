"""Authenticated Dataset manifest discovery, page planning and exact range streaming."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from urllib.parse import quote

from .client import Client, QueryBatchStream
from .errors import ProtocolError
from .models import ResultEndpoint, integer, object_value, text
from .dataset import (
    SnapshotDatasetManifest, MaterializedDatasetManifest, DatasetRangeExpired, DatasetRangeSession, DatasetRangeRequest, DatasetReadError,
    _check_expiry, _epoch_ms,
)

_ORDER_VERSION = "artifact-manifest-order-v1"
_MAX_PAGE_OBJECTS = 256
_MAX_PAGE_BYTES = 64 * 1024 * 1024
_MAX_BATCH_ROWS = 65_536
_MAX_BATCH_BYTES = 64 * 1024 * 1024


def _component(value: str) -> str:
    if (type(value) is not str or not value.strip() or value in (".", "..")
            or any(c in "/\\?#" or ord(c) < 32 or ord(c) == 127 for c in value)):
        raise ValueError("dataset identifier must be one nonempty path component")
    return quote(value, safe="")


def _version_path(catalog: str, schema: str, name: str, version: int) -> str:
    if type(version) is not int or version <= 0:
        raise ValueError("dataset version must be a positive integer")
    return "/v1/training-datasets/" + "/".join(_component(x) for x in (catalog, schema, name)) + f"/versions/{version}"


def _published(client: Client, catalog: str, schema: str, name: str, version: int) -> dict:
    _, response = client._request_json("GET", _version_path(catalog, schema, name, version))
    if (response.get("catalog"), response.get("schema"), response.get("name"), response.get("version")) != (
        catalog, schema, name, version
    ) or type(response.get("version")) is not int:
        raise ProtocolError("Dataset identity differs from requested version")
    if response.get("state") != "PUBLISHED":
        raise ProtocolError("Dataset version is not published")
    return response


def get_snapshot_dataset_manifest(client: Client, catalog: str, schema: str, name: str, version: int) -> SnapshotDatasetManifest:
    """Load one logical Dataset reference, not an ordered materialized range."""
    response = _published(client, catalog, schema, name, version)
    if (response.get("readStrategy"), response.get("readCapability")) != ("SNAPSHOT", "SNAPSHOT_SQL"):
        raise ProtocolError("Dataset is not a logical snapshot")
    if any(response.get(field) is not None for field in ("orderVersion", "epoch", "splitRowCounts", "generation", "jobId")):
        raise ProtocolError("Logical snapshot cannot advertise materialized row order or objects")
    if not isinstance(response.get("columns"), list):
        raise ProtocolError("Dataset columns must be ordered names")
    try:
        manifest = SnapshotDatasetManifest(catalog, schema, name, version, response.get("manifestSha256"),
                                           response.get("schemaSha256"), tuple(response["columns"]),
                                           response.get("retentionUntilEpochMs"))
    except (TypeError, ValueError) as exc:
        raise ProtocolError("Invalid immutable snapshot dataset manifest") from exc
    _check_expiry(manifest.retention_until)
    return manifest


def get_materialized_dataset_manifest(client: Client, catalog: str, schema: str, name: str, version: int) -> MaterializedDatasetManifest:
    """Load an explicitly versioned ordered materialization, never a mutable latest alias."""
    response = _published(client, catalog, schema, name, version)
    if (response.get("readStrategy"), response.get("readCapability")) != ("MATERIALIZED", "MATERIALIZED_RANGE"):
        raise ProtocolError("Dataset is not an ordered materialization")
    if response.get("orderVersion") != _ORDER_VERSION or type(response.get("epoch")) is not int or response["epoch"] != 0:
        raise ProtocolError("Unsupported dataset manifest ordering contract")
    counts = object_value(response.get("splitRowCounts"), "dataset row counts")
    columns = response.get("columns")
    if set(counts) != {"all"} or not isinstance(columns, list):
        raise ProtocolError("Phase one requires the published all split and ordered columns")
    try:
        manifest = MaterializedDatasetManifest(
            catalog, schema, name, version, response.get("manifestSha256"), response.get("schemaSha256"),
            _ORDER_VERSION, tuple(columns), counts["all"], response.get("retentionUntilEpochMs"),
        )
    except (TypeError, ValueError) as exc:
        raise ProtocolError("Invalid immutable dataset manifest") from exc
    _check_expiry(manifest.retention_until)
    return manifest


@contextmanager
def open_snapshot_dataset(client: Client, manifest: SnapshotDatasetManifest) -> Iterator[QueryBatchStream]:
    """Stream the full defined snapshot projection through an ordinary SQL query.

    No stable row count/order or ordinal resume is implied. The current ingress
    must confirm terminal query success after Flight EOF. No fabricated HA route
    ticket, automatic retry or fallback to a new snapshot is used.
    """
    from time import monotonic

    _check_expiry(manifest.retention_until)
    path = _version_path(manifest.catalog, manifest.schema, manifest.name, manifest.version)
    _, response = client._request_json("POST", path + "/open-snapshot",
                                      body={"manifestSha256": manifest.manifest_sha256})
    read_id = text(response.get("readId"), "dataset read ID")
    close_path = "/v1/training-datasets/reads/" + _component(read_id)
    primary = None
    try:
        if response.get("manifestSha256") != manifest.manifest_sha256:
            raise ProtocolError("Snapshot read receipt differs from the immutable manifest")
        try:
            expires = _epoch_ms(integer(response.get("admissionDeadlineEpochMs"), "snapshot read deadline"),
                                "snapshot read deadline")
        except ValueError as exc:
            raise ProtocolError("Invalid snapshot read deadline") from exc
        if expires > manifest.retention_until:
            raise ProtocolError("Snapshot read deadline exceeds immutable retention")
        _check_expiry(expires)
        endpoint = ResultEndpoint.from_wire(response.get("resultEndpoint"))
        remaining = min(client.query_timeout, (expires - datetime.now(timezone.utc)).total_seconds())
        if remaining <= 0:
            raise DatasetRangeExpired("snapshot read expired before Flight open")
        # The server's readId is the ordinary query ID. It deliberately does
        # not include a signed owner-routing receipt, so only the configured
        # ingress's authenticated live status can confirm completion.
        query = client.resume_query({"query_id": read_id, "state": "RUNNING",
                                     "result_disposition": "STREAM",
                                     "result_endpoint": response["resultEndpoint"]})
        deadline = monotonic() + remaining
        with client.open_result(endpoint, timeout=remaining) as flight:
            if tuple(flight.schema.names) != manifest.columns:
                raise ProtocolError("Snapshot result schema differs from the defined projection")
            with QueryBatchStream(query, flight, deadline, None) as stream:
                yield stream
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


def next_dataset_page(client: Client, request: DatasetRangeRequest) -> DatasetPage:
    """Plan one bounded page in a logical shard without opening a read lease.

    The Coordinator chooses deterministic immutable manifest segment boundaries
    using full object sizes, count and admitted storage limits. No raw object
    URI, version identity or Flight ticket is part of this metadata exchange.
    """
    body = _wire_range(request)
    _check_expiry(request.manifest.retention_until)
    _, response = client._request_json("POST", "/v1/training-datasets/next-page", body=body)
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
    return DatasetPage(replace(request, stop=page_stop), full_bytes, object_count)


def _verified_page_batches(stream, request: DatasetRangeRequest, expires: datetime):
    """Verify the transport page itself, including direct SDK callers.

    Earlier delivered batches cannot be recalled after a later failure. The
    final batch is withheld until clean EOF proves the exact page cardinality.
    This iterator retains only the current Arrow batch and the final EOF probe.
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
                if not stream.eof:
                    raise DatasetReadError("dataset stream lacks clean Flight EOF")
            else:
                raise DatasetReadError("dataset stream contains extra rows after the requested range")
            _check_expiry(expires)
        yield batch
        position = end


@contextmanager
def open_dataset_range(client: Client, request: DatasetRangeRequest) -> Iterator[DatasetRangeSession]:
    """Open exactly one admitted page; own its receipt until idempotent close.

    Direct callers receive streaming bounded batches; the last one is not
    exposed until exact cardinality and clean Flight EOF are verified. A
    successful DELETE acknowledges close/cancel intent; physical Worker drain
    remains the server's responsibility. No request or expired ticket is retried.
    """
    body = _wire_range(request)
    _check_expiry(request.manifest.retention_until)
    _, response = client._request_json("POST", "/v1/training-datasets/open-range", body=body)
    # Once an ID has been returned, release that exact read even if its other
    # receipt fields are malformed or the Flight stream cannot be opened.
    read_id = text(response.get("readId"), "dataset read ID")
    close_path = "/v1/training-datasets/reads/" + _component(read_id)
    primary = None
    try:
        echo = object_value(response.get("range"), "dataset range echo")
        if echo != body or any(type(echo.get(field)) is not int for field in ("version", "epoch", "start", "stop")):
            raise ProtocolError("Dataset read receipt differs from the exact immutable range")
        try:
            expires = _epoch_ms(integer(response.get("expiresAtEpochMs"), "dataset read expiry"), "dataset read expiry")
        except ValueError as exc:
            raise ProtocolError("Invalid dataset read expiry") from exc
        if expires > request.manifest.retention_until:
            raise ProtocolError("Dataset read expiry exceeds immutable manifest retention")
        _check_expiry(expires)
        endpoint = ResultEndpoint.from_wire(response.get("resultEndpoint"))
        remaining = (expires - datetime.now(timezone.utc)).total_seconds()
        if remaining <= 0:
            raise DatasetRangeExpired("dataset read expired before Flight open")
        with client.open_result(endpoint, timeout=min(client.query_timeout, remaining)) as stream:
            _check_expiry(expires)
            if tuple(stream.schema.names) != request.columns:
                raise ProtocolError("Dataset result schema differs from the exact projection")
            yield DatasetRangeSession(request, expires, _verified_page_batches(stream, request, expires))
    except BaseException as exc:
        primary = exc
        raise
    finally:
        try:
            client._request_json("DELETE", close_path, accepted=(204,))
        except Exception as cleanup:
            # On primary failure preserve both the original error and failed
            # close. GeneratorExit is invisible to callers of generator.close(),
            # so a failed cleanup must explicitly surface on that path instead.
            if primary is None or isinstance(primary, GeneratorExit):
                raise
            raise primary from cleanup


@dataclass(frozen=True, slots=True)
class DatasetClientReader:
    """Process-local Client factory for paged reads.

    Supply a callable that builds a fresh Client for each page (and
    obtains current authorization locally). Never serialize a live Client or
    an old read token.
    """

    client_factory: Callable[[], Client]

    @contextmanager
    def __call__(self, request: DatasetRangeRequest) -> Iterator[DatasetRangeSession]:
        with self.client_factory() as client:
            page = next_dataset_page(client, request)
            with open_dataset_range(client, page.request) as session:
                yield session

@contextmanager
def iter_dataset_range(client_factory: Callable[[], Client], request: DatasetRangeRequest):
    """Read a logical range as verified contiguous pages and Arrow batches.

    Each result is (start, stop, batch) in immutable global ordinal order.
    Consumers persist their own next ordinal after consuming a batch. No
    training topology, checkpoint or automatic retry is managed here.
    """
    reader = DatasetClientReader(client_factory)

    def batches():
        position = request.start
        while position < request.stop:
            with reader(replace(request, start=position)) as session:
                for batch in session.batches:
                    end = position + batch.num_rows
                    yield position, end, batch
                    position = end
                if position != session.request.stop:
                    raise DatasetReadError("dataset page did not cover its exact range")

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
