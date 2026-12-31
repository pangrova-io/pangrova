"""Lazy bounded reads of one authorized media cell from a published SQL table."""

from __future__ import annotations

import base64
import binascii
import io
import operator
import re
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from .errors import ProtocolError

if TYPE_CHECKING:
    from .client import Client

WINDOW_BYTES = 64 * 1024


def _coordinate(value: int, name: str) -> int:
    if type(value) is not int or not 0 <= value < 2**63:
        raise ValueError(f"{name} must be a nonnegative BIGINT")
    return value


def _window(client: Client, catalog: str, selection: tuple, offset: int, length: int):
    import pyarrow as pa
    import pyarrow.compute as pc
    from .client import _identifier

    column_types = (pa.bool_(), pa.int64(), pa.string(), pa.string())
    encoded_length = 4 * ((length + 2) // 3)
    sql = f"CALL {_identifier(catalog)}.read_blob(?, ?, ?, ?, ?, ?)"
    row = None
    with client.submit(sql, (*selection, offset, length)) as query, query.batches() as batches:
        for batch in batches:
            if (batch.num_columns != 4 or batch.num_rows > 1 or (row is not None and batch.num_rows)
                    or tuple(batch.schema.types) != column_types
                    or [key.lower() for key in batch.schema.names] != [
                        "is_null", "size_bytes", "data_base64", "manifest_sha256"]):
                raise ProtocolError("Unexpected Blob window result shape")
            if batch.num_rows:
                # Selecting a StringScalar itself copies its bytes in PyArrow 20.
                # binary_length inspects the logical offsets (also for sliced/null arrays)
                # before either untrusted variable-width value can be materialized.
                data_bytes = pc.binary_length(batch.column(2))[0].as_py()
                manifest_bytes = pc.binary_length(batch.column(3))[0].as_py()
                if manifest_bytes != 64 or (data_bytes is not None and data_bytes != encoded_length):
                    raise ProtocolError("Invalid bounded Blob window encoding")
                row = tuple(batch.column(i)[0].as_py() for i in range(4))
        if row is None:
            raise ProtocolError("Missing Blob window result")
        # FINISHED is not physical drain. Reusing a single SQL slot for the next range
        # must wait on this execution's terminal receipt, never submit the read again.
        batches._require_drained()
    absent, size, encoded, digest = row
    if type(digest) is not str or not re.fullmatch("[0-9a-f]{64}", digest):
        raise ProtocolError("Missing exact Blob manifest identity")
    if absent is True and size is None and encoded is None and not offset and not length:
        return None
    if (absent is not False or type(size) is not int or not offset + length <= size < 2**63
            or type(encoded) is not str or len(encoded) != 4 * ((length + 2) // 3)):
        raise ProtocolError("Invalid Blob range or presence")
    try:
        data = base64.b64decode(encoded, validate=True)
    except (binascii.Error, ValueError) as failure:
        raise ProtocolError("Malformed Blob window") from failure
    if len(data) != length:
        raise ProtocolError("Incomplete Blob window")
    return digest, size, data


@dataclass(frozen=True)
class MediaRef:
    """An immutable logical cell descriptor. Each range rechecks access and manifest identity."""

    _client: Client = field(repr=False)
    _catalog: str
    _selection: tuple = field(repr=False)
    manifest_sha256: str
    size: int

    def read_at(self, offset: int, length: int) -> bytes:
        """Read exactly one byte window without changing any open cursor."""
        _coordinate(offset, "offset")
        _coordinate(length, "length")
        if length > WINDOW_BYTES or offset + length > self.size:
            raise ValueError("Range exceeds the media or 65536-byte window")
        result = _window(self._client, self._catalog, self._selection, offset, length)
        if result is None or result[:2] != (self.manifest_sha256, self.size):
            raise ProtocolError("Blob changed since the original selection")
        return result[2]

    def open(self) -> io.RawIOBase:
        """Open an independent seekable stream. Each readinto fetches at most one window."""
        return _MediaStream(self)


class _MediaStream(io.RawIOBase):
    def __init__(self, ref: MediaRef):
        super().__init__()
        self._ref = ref
        self._position = 0

    def readable(self):
        self._checkClosed()
        return True

    def seekable(self):
        self._checkClosed()
        return True

    def tell(self):
        self._checkClosed()
        return self._position

    def seek(self, offset, whence=io.SEEK_SET):
        self._checkClosed()
        origins = {io.SEEK_SET: 0, io.SEEK_CUR: self._position, io.SEEK_END: self._ref.size}
        if whence not in origins:
            raise ValueError("Unknown seek origin")
        position = origins[whence] + operator.index(offset)
        if position < 0:
            raise ValueError("Negative media position")
        self._position = position
        return position

    def read(self, size=-1):
        self._checkClosed()
        size = operator.index(size)
        available = max(0, self._ref.size - self._position)
        count = available if size < 0 else min(available, size)
        if count > WINDOW_BYTES:
            raise ValueError("Use bounded reads of at most 65536 bytes")
        if not count:
            return b""
        data = self._ref.read_at(self._position, count)
        self._position += count
        return data

    def readall(self):
        return self.read()

    def readinto(self, buffer):
        self._checkClosed()
        with memoryview(buffer).cast("B") as target:
            if target.readonly:
                raise TypeError("Media read requires a writable buffer")
            count = min(len(target), WINDOW_BYTES, self._ref.size - self._position)
            if count <= 0:
                return 0
            target[:count] = self._ref.read_at(self._position, count)
            self._position += count
            return count


def resolve_media(client: Client, catalog: str, schema: str, table: str, column: str,
                  version: int, row_id: int) -> MediaRef | None:
    if not _coordinate(version, "version"):
        raise ValueError("Published version must be positive")
    selection = (f"{schema}.{table}", column, version, _coordinate(row_id, "row_id"))
    result = _window(client, catalog, selection, 0, 0)
    if result is None:
        return None
    digest, size, _ = result
    return MediaRef(client, catalog, selection, digest, size)
