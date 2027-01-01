"""Bounded Blob reads from a public retained Dataset snapshot."""
from __future__ import annotations

from base64 import b64decode, b64encode
from binascii import Error as Base64Error
from collections.abc import Iterator
from dataclasses import dataclass
from hashlib import sha256
from re import fullmatch
from typing import TYPE_CHECKING

from .dataset import SnapshotDatasetManifest, _check_expiry
from .dataset_client import (
    _dataset_deadline, _open_dataset_query_stream, _owned_read, _remaining_timeout,
    _snapshot_expiry, _version_path,
)
from .errors import ProtocolError

if TYPE_CHECKING:
    from .client import Client, QueryBatchStream

_MAX_WINDOW_BYTES = 64 * 1024
_MAX_JAVA_LONG = (1 << 63) - 1


@dataclass(frozen=True, slots=True)
class DatasetBlobCell:
    """Exact source manifest and selected bytes; None is NULL, not an empty value."""

    source_manifest_sha256: str
    size_bytes: int | None
    data: bytes | None


def read_dataset_blob_window(
    client: Client, manifest: SnapshotDatasetManifest, column: str, row_id: int, *,
    offset: int, length: int, timeout: float | None = None,
    media_cache=None, expectation=None,
) -> DatasetBlobCell:
    """Read bytes from a single retained source by a stable row ID, never a storage URI.

    The optional explicit ``VerifiedMediaRead`` hook opts into the verified
    media cache for this exact nonempty window. ``expectation`` must carry the
    independent trusted source manifest, complete object size and range
    SHA-256. Misses and cached handle reads recheck the hook's authorization;
    any mismatch is refused. The default ``None`` keeps the original read path
    unchanged.
    """
    if media_cache is None:
        if expectation is not None:
            raise ValueError("A Blob window cache expectation requires an explicit VerifiedMediaRead")
        return _read_dataset_blob_window(client, manifest, column, row_id, offset=offset, length=length,
                                         timeout=timeout)
    from .integrations.cache import (BlobWindowExpectation, VerifiedMediaRead,
                                     blob_window_identity, read_verified_media)
    if not isinstance(media_cache, VerifiedMediaRead):
        raise TypeError("Blob media cache hook must be one explicit VerifiedMediaRead")
    if not isinstance(expectation, BlobWindowExpectation):
        raise ValueError("Verified Blob cache read requires one exact BlobWindowExpectation")
    _window_request(manifest, column, row_id, offset, length)
    if length <= 0:
        raise ValueError("Verified Blob cache read requires a nonempty exact window")
    identity = blob_window_identity(media_cache.binding, manifest, column, row_id, expectation,
                                    offset=offset, length=length)

    def loader(_):
        return _verified_blob_cell(
            _read_dataset_blob_window(client, manifest, column, row_id, offset=offset, length=length,
                                      timeout=timeout),
            expectation, offset, length)

    data = read_verified_media(identity, loader=loader, authorize=media_cache.authorize,
                               cache=media_cache.cache)
    return DatasetBlobCell(expectation.source_manifest_sha256, expectation.size_bytes, data)


def _read_dataset_blob_window(
    client: Client, manifest: SnapshotDatasetManifest, column: str, row_id: int, *,
    offset: int, length: int, timeout: float | None = None,
) -> DatasetBlobCell:
    path, body = _window_request(manifest, column, row_id, offset, length)
    deadline = _dataset_deadline(timeout)
    _check_expiry(manifest.retention_until)
    encoded_length = 4 * ((length + 2) // 3)
    _, response = client._request_json("POST", path + "/blob-window", body=body,
                                      timeout=_remaining_timeout(deadline), response_limit=encoded_length + 1024)
    _remaining_timeout(deadline)
    _check_expiry(manifest.retention_until)
    return _decode(response, manifest.manifest_sha256, offset, length, encoded_length)


def read_dataset_blob_window_flight(
    client: Client, manifest: SnapshotDatasetManifest, column: str, row_id: int, *,
    offset: int, length: int, timeout: float | None = None,
    media_cache=None, expectation=None,
) -> DatasetBlobCell:
    """Return one detached binary window only after Flight completion, read close and physical drain.

    Requires the Arrow extra and a separately qualified Blob Flight Worker. No REST fallback or retry is used.
    The optional explicit ``VerifiedMediaRead`` hook has the same exact-window
    cache semantics as :func:`read_dataset_blob_window`; the default is unchanged.
    """
    if media_cache is None:
        if expectation is not None:
            raise ValueError("A Blob window cache expectation requires an explicit VerifiedMediaRead")
        return _read_dataset_blob_window_flight(client, manifest, column, row_id, offset=offset, length=length,
                                                timeout=timeout)
    from .integrations.cache import (BlobWindowExpectation, VerifiedMediaRead,
                                     blob_window_identity, read_verified_media)
    if not isinstance(media_cache, VerifiedMediaRead):
        raise TypeError("Blob media cache hook must be one explicit VerifiedMediaRead")
    if not isinstance(expectation, BlobWindowExpectation):
        raise ValueError("Verified Blob cache read requires one exact BlobWindowExpectation")
    _window_request(manifest, column, row_id, offset, length)
    if length <= 0:
        raise ValueError("Verified Blob cache read requires a nonempty exact window")
    identity = blob_window_identity(media_cache.binding, manifest, column, row_id, expectation,
                                    offset=offset, length=length)

    def loader(_):
        return _verified_blob_cell(
            _read_dataset_blob_window_flight(client, manifest, column, row_id, offset=offset, length=length,
                                             timeout=timeout),
            expectation, offset, length)

    data = read_verified_media(identity, loader=loader, authorize=media_cache.authorize,
                               cache=media_cache.cache)
    return DatasetBlobCell(expectation.source_manifest_sha256, expectation.size_bytes, data)


def _verified_blob_cell(cell: DatasetBlobCell, expectation, offset: int, length: int) -> bytes:
    if (not isinstance(cell, DatasetBlobCell) or cell.data is None
            or cell.size_bytes != expectation.size_bytes
            or cell.source_manifest_sha256 != expectation.source_manifest_sha256
            or len(cell.data) != length
            or sha256(cell.data).hexdigest() != expectation.sha256):
        raise ProtocolError("Retained Dataset Blob window differs from its exact cache expectation")
    return cell.data


def _read_dataset_blob_window_flight(
    client: Client, manifest: SnapshotDatasetManifest, column: str, row_id: int, *,
    offset: int, length: int, timeout: float | None = None,
) -> DatasetBlobCell:
    path, body = _window_request(manifest, column, row_id, offset, length)
    deadline = _dataset_deadline(timeout)
    _check_expiry(manifest.retention_until)
    _, response = client._request_json("POST", path + "/blob-flight", body=body,
                                      timeout=_remaining_timeout(deadline))
    with _owned_read(client, response) as read_id:
        expires = _snapshot_expiry(response, manifest.manifest_sha256, manifest.retention_until, deadline)
        with _open_dataset_query_stream(client, read_id, response.get("resultEndpoint"), expires, deadline) as stream:
            result = _consume_flight_window(stream, manifest.manifest_sha256, offset, length)
    # DELETE only accepted the original close intent. For direct results the
    # server may need that close to release the Worker task; prove actual
    # retirement on the same query before returning bytes or opening a new window.
    _check_expiry(expires)
    _remaining_timeout(deadline)
    stream._require_drained()
    _check_expiry(expires)
    _remaining_timeout(deadline)
    return result


@dataclass(frozen=True, slots=True)
class DatasetBlobRangeChunk:
    """One half-open interval from a closed read of an explicitly identified Blob."""

    start: int
    stop: int
    data: bytes


def iter_dataset_blob_range_flight(
    client: Client, manifest: SnapshotDatasetManifest, column: str, row_id: int, *,
    start: int, stop: int, expected_size_bytes: int, source_manifest_sha256: str,
    window_bytes: int = _MAX_WINDOW_BYTES, timeout: float | None = None,
) -> Iterator[DatasetBlobRangeChunk]:
    """Stream an exact retained Blob range through fresh Flight lease admissions.

    Supply the original source manifest and cell size from trusted release
    evidence. Every bounded request uses the same immutable Dataset and source
    commitments and must reach its own terminal, closed and physically drained
    state before bytes are yielded.
    The client never falls back to REST or the latest object. A later rejection
    stops consumption; already yielded chunks are not a durable application ACK.
    """
    if (type(expected_size_bytes) is not int or not 0 < expected_size_bytes <= _MAX_JAVA_LONG
            or type(start) is not int or type(stop) is not int or not 0 <= start < stop <= expected_size_bytes
            or type(window_bytes) is not int or not 1 <= window_bytes <= _MAX_WINDOW_BYTES
            or type(source_manifest_sha256) is not str or fullmatch("[0-9a-f]{64}", source_manifest_sha256) is None):
        raise ValueError("Invalid exact retained Dataset Blob range or source identity")
    deadline = _dataset_deadline(timeout)
    _window_request(manifest, column, row_id, start, min(window_bytes, stop - start))
    offset = start
    while offset < stop:
        next_offset = min(stop, offset + window_bytes)
        cell = read_dataset_blob_window_flight(
            client, manifest, column, row_id, offset=offset, length=next_offset - offset,
            timeout=_remaining_timeout(deadline))
        if (cell.source_manifest_sha256 != source_manifest_sha256 or cell.size_bytes != expected_size_bytes
                or cell.data is None):
            raise ProtocolError("Retained Dataset Blob source changed between exact range windows")
        yield DatasetBlobRangeChunk(offset, next_offset, cell.data)
        offset = next_offset


def _window_request(manifest: SnapshotDatasetManifest, column: str, row_id: int,
                    offset: int, length: int) -> tuple[str, dict]:
    if (not isinstance(manifest, SnapshotDatasetManifest) or len(manifest.source_versions) != 1
            or type(column) is not str or len(column) > 256 or column not in manifest.columns
            or type(row_id) is not int or not 0 <= row_id <= _MAX_JAVA_LONG
            or type(offset) is not int or type(length) is not int or not 0 <= length <= _MAX_WINDOW_BYTES
            or not 0 <= offset <= _MAX_JAVA_LONG - length):
        raise ValueError("Invalid bounded Dataset Blob window")
    path = _version_path(manifest.catalog, manifest.schema, manifest.name, manifest.version)
    return path, {"manifestSha256": manifest.manifest_sha256, "column": column,
                  "rowId": row_id, "offset": offset, "length": length}


def _consume_flight_window(stream: QueryBatchStream, manifest: str, offset: int, length: int) -> DatasetBlobCell:
    import pyarrow as pa

    schema = pa.schema([
        pa.field("manifest_sha256", pa.binary(), nullable=False),
        pa.field("source_manifest_sha256", pa.binary(), nullable=False),
        pa.field("size_bytes", pa.int64()), pa.field("data", pa.binary()),
    ])
    if stream.schema is None or not schema.equals(stream.schema):
        raise ProtocolError("Invalid retained Blob Flight binary schema")
    result = None
    for batch in stream:
        if batch.num_rows == 0:
            continue
        if result is not None or batch.num_rows != 1:
            raise ProtocolError("Retained Blob Flight requires exactly one binary result")
        digest, source, size, data = (column[0].as_py() for column in batch.columns)
        result = _decode_flight(digest, source, size, data, manifest, offset, length)
    if result is None or stream.terminal_status is None:
        raise ProtocolError("Retained Blob Flight did not confirm its original binary result")
    return result


def _decode_flight(digest: object, source: object, size: object, data: object,
                   manifest: str, offset: int, length: int) -> DatasetBlobCell:
    invalid = "Retained Dataset Blob Flight response differs from the admitted window"
    if (type(digest) is not bytes or len(digest) != 32 or digest.hex() != manifest
            or type(source) is not bytes or len(source) != 32):
        raise ProtocolError(invalid)
    if size is None and data is None and offset == 0 and length == 0:
        return DatasetBlobCell(source.hex(), None, None)
    if (type(size) is not int or not offset + length <= size <= _MAX_JAVA_LONG
            or type(data) is not bytes or len(data) != length):
        raise ProtocolError(invalid)
    return DatasetBlobCell(source.hex(), size, data)


def _decode(response: dict, manifest: str, offset: int, length: int, encoded_length: int) -> DatasetBlobCell:
    invalid = "Retained Dataset Blob response differs from the admitted window"
    if set(response) != {"manifestSha256", "sourceManifestSha256", "isNull", "sizeBytes", "dataBase64"}:
        raise ProtocolError(invalid)
    source = response["sourceManifestSha256"]
    is_null, size, encoded = response["isNull"], response["sizeBytes"], response["dataBase64"]
    if (response["manifestSha256"] != manifest or type(source) is not str
            or fullmatch(r"[0-9a-f]{64}", source) is None or type(is_null) is not bool):
        raise ProtocolError(invalid)
    if is_null:
        if size is not None or encoded is not None or offset != 0 or length != 0:
            raise ProtocolError(invalid)
        return DatasetBlobCell(source, None, None)
    if (type(size) is not int or not offset + length <= size <= _MAX_JAVA_LONG
            or type(encoded) is not str or len(encoded) != encoded_length):
        raise ProtocolError(invalid)
    try:
        data = b64decode(encoded, validate=True)
    except (ValueError, Base64Error) as exc:
        raise ProtocolError(invalid) from exc
    if len(data) != length or b64encode(data).decode("ascii") != encoded:
        raise ProtocolError(invalid)
    return DatasetBlobCell(source, size, data)
