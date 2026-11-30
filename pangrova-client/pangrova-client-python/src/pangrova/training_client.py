"""Authenticated training-manifest discovery, page planning and exact range streaming."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from urllib.parse import quote

from .client import Client
from .errors import ProtocolError
from .models import ResultEndpoint, integer, object_value, text
from .training import (
    TrainingManifest, TrainingRangeExpired, TrainingRangeSession, TrainingReadRequest, TrainingReadError,
    _check_expiry, _epoch_ms,
)

_ORDER_VERSION = "artifact-manifest-order-v1"
_MAX_PAGE_OBJECTS = 256
_MAX_PAGE_BYTES = 64 * 1024 * 1024
_MAX_BATCH_ROWS = 65_536
_MAX_BATCH_BYTES = 64 * 1024 * 1024


def _component(value: str) -> str:
    if not isinstance(value, str) or not value.strip() or "\x1f" in value:
        raise ValueError("training identifier components must be nonempty text")
    return quote(value, safe="")


def get_training_manifest(client: Client, catalog: str, schema: str, name: str, version: int) -> TrainingManifest:
    """Load one explicitly versioned published manifest, never a mutable latest alias."""
    if type(version) is not int or version <= 0:
        raise ValueError("training dataset version must be a positive integer")
    path = "/v1/training-datasets/" + "/".join(_component(x) for x in (catalog, schema, name))
    _, response = client._request_json("GET", path + f"/versions/{version}")
    if (response.get("catalog"), response.get("schema"), response.get("name"), response.get("version")) != (
        catalog, schema, name, version
    ) or type(response.get("version")) is not int:
        raise ProtocolError("Training dataset identity differs from requested version")
    if response.get("state") != "PUBLISHED":
        raise ProtocolError("Training dataset version is not published")
    if response.get("orderVersion") != _ORDER_VERSION or type(response.get("epoch")) is not int or response["epoch"] != 0:
        raise ProtocolError("Unsupported training manifest ordering contract")
    counts = object_value(response.get("splitRowCounts"), "training split row counts")
    columns = response.get("columns")
    if set(counts) != {"all"} or not isinstance(columns, list):
        raise ProtocolError("Phase one requires the published all split and ordered columns")
    try:
        manifest = TrainingManifest(
            catalog, schema, name, version, response.get("manifestSha256"), response.get("schemaSha256"),
            _ORDER_VERSION, tuple(columns), tuple(counts.items()), response.get("retentionUntilEpochMs"),
        )
    except (TypeError, ValueError) as exc:
        raise ProtocolError("Invalid immutable training manifest") from exc
    _check_expiry(manifest.retention_until)
    return manifest


def _wire_range(request: TrainingReadRequest) -> dict:
    identity = request.manifest
    if request.split != "all" or request.epoch != 0 or identity.order_version != _ORDER_VERSION:
        raise ValueError("Only the published all split and immutable order version are supported in phase one")
    return {
        "catalog": identity.catalog, "schema": identity.schema, "name": identity.name,
        "version": identity.version, "manifestSha256": identity.manifest_sha256,
        "split": request.split, "epoch": request.epoch, "orderVersion": identity.order_version,
        "start": request.start, "stop": request.stop, "columns": list(request.columns),
    }


@dataclass(frozen=True, slots=True)
class TrainingPage:
    """The immutable prefix and full referenced storage bytes of one page."""

    request: TrainingReadRequest
    full_object_bytes: int
    object_count: int


def next_training_page(client: Client, request: TrainingReadRequest) -> TrainingPage:
    """Plan one bounded page in a logical shard without opening a read lease.

    The Coordinator chooses deterministic immutable manifest segment boundaries
    using full object sizes, count and admitted storage limits. No raw object
    URI, version identity or Flight ticket is part of this metadata exchange.
    """
    body = _wire_range(request)
    _check_expiry(request.manifest.retention_until)
    _, response = client._request_json("POST", "/v1/training-datasets/next-page", body=body)
    if set(response) != {"range", "pageStop", "fullObjectBytes", "objectCount"}:
        raise ProtocolError("Training page planner returned invalid metadata fields")
    echo = object_value(response.get("range"), "training page request echo")
    if echo != body or any(type(echo.get(field)) is not int for field in ("version", "epoch", "start", "stop")):
        raise ProtocolError("Training page receipt differs from the exact immutable range")
    page_stop = integer(response.get("pageStop"), "training page stop")
    full_bytes = integer(response.get("fullObjectBytes"), "training page full object bytes")
    object_count = integer(response.get("objectCount"), "training page object count")
    if not request.start < page_stop <= request.stop:
        raise ProtocolError("Training page does not make contiguous progress within its logical range")
    if not 0 < full_bytes <= _MAX_PAGE_BYTES or not 0 < object_count <= _MAX_PAGE_OBJECTS:
        raise ProtocolError("Training page exceeds the immutable storage metadata bounds")
    _check_expiry(request.manifest.retention_until)
    return TrainingPage(replace(request, stop=page_stop), full_bytes, object_count)


def _verified_page_batches(stream, request: TrainingReadRequest, expires: datetime):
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
            raise TrainingReadError("training stream ended before the exact requested range") from error
        _check_expiry(expires)
        rows = batch.num_rows
        retained = batch.get_total_buffer_size()
        if type(rows) is not int or not 0 < rows <= _MAX_BATCH_ROWS:
            raise TrainingReadError("training batch row count is empty, invalid or exceeds its bound")
        if type(retained) is not int or not 0 <= retained <= _MAX_BATCH_BYTES:
            raise TrainingReadError("training batch exceeds its byte bound")
        if tuple(batch.schema.names) != request.columns:
            raise TrainingReadError("training batch schema differs from the exact projection order")
        end = position + rows
        if end > request.stop:
            raise TrainingReadError("training stream exceeds the exact requested range")
        if end == request.stop:
            try:
                next(stream)
            except StopIteration:
                if not stream.eof:
                    raise TrainingReadError("training stream lacks clean Flight EOF")
            else:
                raise TrainingReadError("training stream contains extra rows after the requested range")
            _check_expiry(expires)
        yield batch
        position = end


@contextmanager
def open_training_range(client: Client, request: TrainingReadRequest) -> Iterator[TrainingRangeSession]:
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
    read_id = text(response.get("readId"), "training read ID")
    close_path = "/v1/training-datasets/reads/" + _component(read_id)
    primary = None
    try:
        echo = object_value(response.get("range"), "training range echo")
        if echo != body or any(type(echo.get(field)) is not int for field in ("version", "epoch", "start", "stop")):
            raise ProtocolError("Training read receipt differs from the exact immutable range")
        try:
            expires = _epoch_ms(integer(response.get("expiresAtEpochMs"), "training read expiry"), "training read expiry")
        except ValueError as exc:
            raise ProtocolError("Invalid training read expiry") from exc
        if expires > request.manifest.retention_until:
            raise ProtocolError("Training read expiry exceeds immutable manifest retention")
        _check_expiry(expires)
        endpoint = ResultEndpoint.from_wire(response.get("resultEndpoint"))
        remaining = (expires - datetime.now(timezone.utc)).total_seconds()
        if remaining <= 0:
            raise TrainingRangeExpired("training read expired before Flight open")
        with client.open_result(endpoint, timeout=min(client.query_timeout, remaining)) as stream:
            _check_expiry(expires)
            if tuple(stream.schema.names) != request.columns:
                raise ProtocolError("Training result schema differs from the exact projection")
            yield TrainingRangeSession(request, expires, _verified_page_batches(stream, request, expires))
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
class TrainingClientReader:
    """Process-local Client factory suitable for pickling into DataLoader workers.

    Supply a top-level callable that builds a fresh Client for each page (and
    obtains current authorization locally). Never serialize a live Client or
    an old read token.
    """

    client_factory: Callable[[], Client]

    @contextmanager
    def __call__(self, request: TrainingReadRequest) -> Iterator[TrainingRangeSession]:
        with self.client_factory() as client:
            page = next_training_page(client, request)
            with open_training_range(client, page.request) as session:
                yield session
