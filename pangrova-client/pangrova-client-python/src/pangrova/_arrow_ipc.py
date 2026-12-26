"""One shared, borrowed Arrow IPC output path for SQL and Dataset streams."""

from __future__ import annotations

from collections.abc import Iterator
from io import RawIOBase
from typing import TYPE_CHECKING, BinaryIO

from .errors import PangrovaError, ProtocolError, _close_preserving

if TYPE_CHECKING:
    from pyarrow import RecordBatch


def require_ipc_output(output: BinaryIO) -> None:
    from pyarrow import BufferedOutputStream, CompressedOutputStream, PythonFile

    # These bridges can hide a Python sink that legitimately reports a short
    # synchronous write. The Arrow wrapper then reports a complete write even
    # though the underlying draft is incomplete, and exposes no reliable
    # underlying byte count. Borrow the Python sink directly instead.
    if isinstance(output, (PythonFile, BufferedOutputStream, CompressedOutputStream)):
        raise ValueError("Arrow IPC export requires the direct Python binary sink or a native "
                         "Arrow output such as OSFile or BufferOutputStream, not an opaque Arrow wrapper")
    if output.closed or not output.writable():
        raise ValueError("Arrow IPC output must be an open writable binary stream")


class CompleteIpcOutput(RawIOBase):
    """Borrow a Python binary sink whose ordinary writes may commit a prefix."""

    def __init__(self, output: BinaryIO):
        self._output = output

    def writable(self) -> bool:
        return self._output.writable()

    def write(self, data) -> int:
        size = len(data)
        if size == 0:
            return 0
        written = self._output.write(data)
        if type(written) is int and written == size:
            return size
        # PyArrow's Python file bridge assumes a synchronous write consumes the
        # complete buffer. Finish a short write without copying the remainder;
        # a sink that cannot make progress must fail instead of losing bytes.
        view = memoryview(data)
        offset = 0
        while True:
            if written is None or written == 0:
                raise BlockingIOError("Arrow IPC output could not complete a synchronous write")
            if type(written) is not int or not 0 < written <= size - offset:
                raise OSError("Arrow IPC output reported an invalid byte count")
            offset += written
            if offset == size:
                return size
            written = self._output.write(view[offset:])


def write_ipc_batches(output: BinaryIO, batches: Iterator[RecordBatch], schema=None, *,
                      schema_error: type[PangrovaError] = ProtocolError) -> int:
    """Stream batches into a borrowed IPC sink, retaining at most the current batch."""
    from pyarrow import ipc

    # Bounded nonempty pages obtain schema from their exact first batch.
    # Snapshot or query streams supply their schema even when no rows exist.
    first = next(batches) if schema is None else None
    if first is not None:
        schema = first.schema
    rows = 0
    # Keep Arrow's actual native output stream path and borrow only Python sinks.
    # Closing the IPC writer must not close the caller-owned destination.
    from pyarrow import NativeFile

    sink = output if isinstance(output, NativeFile) else CompleteIpcOutput(output)
    writer = ipc.new_stream(sink, schema)
    primary = None
    try:
        if first is not None:
            writer.write_batch(first)
            rows += first.num_rows
            del first
        for batch in batches:
            if not batch.schema.equals(schema, check_metadata=True):
                raise schema_error("Arrow IPC batches differ from the exact export schema")
            writer.write_batch(batch)
            rows += batch.num_rows
            del batch
    except BaseException as failure:
        primary = failure
        raise
    finally:
        # An EOS/close write may fail too. Preserve the original source or
        # data-write error while exposing any cleanup error as its cause.
        _close_preserving(writer.close, primary)
    return rows
