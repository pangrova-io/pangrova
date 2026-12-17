"""One bounded, immutable Blob window from a public retained Dataset snapshot."""
from __future__ import annotations

from base64 import b64decode, b64encode
from binascii import Error as Base64Error
from dataclasses import dataclass
from re import fullmatch
from typing import TYPE_CHECKING

from .dataset import SnapshotDatasetManifest, _check_expiry
from .dataset_client import _dataset_deadline, _remaining_timeout, _version_path
from .errors import ProtocolError

if TYPE_CHECKING:
    from .client import Client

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
) -> DatasetBlobCell:
    """Read bytes from a single retained source by a stable row ID, never a storage URI."""
    if (not isinstance(manifest, SnapshotDatasetManifest) or len(manifest.source_versions) != 1
            or type(column) is not str or len(column) > 256 or column not in manifest.columns
            or type(row_id) is not int or not 0 <= row_id <= _MAX_JAVA_LONG
            or type(offset) is not int or type(length) is not int or not 0 <= length <= _MAX_WINDOW_BYTES
            or not 0 <= offset <= _MAX_JAVA_LONG - length):
        raise ValueError("Invalid bounded Dataset Blob window")
    deadline = _dataset_deadline(timeout)
    _check_expiry(manifest.retention_until)
    path = _version_path(manifest.catalog, manifest.schema, manifest.name, manifest.version) + "/blob-window"
    encoded_length = 4 * ((length + 2) // 3)
    _, response = client._request_json("POST", path, body={
        "manifestSha256": manifest.manifest_sha256, "column": column,
        "rowId": row_id, "offset": offset, "length": length,
    }, timeout=_remaining_timeout(deadline), response_limit=encoded_length + 1024)
    _remaining_timeout(deadline)
    _check_expiry(manifest.retention_until)
    return _decode(response, manifest.manifest_sha256, offset, length, encoded_length)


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
