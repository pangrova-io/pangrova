"""Shared Arrow IPC writer ownership and primary-failure preservation."""
from io import BytesIO, RawIOBase
import unittest

import pyarrow as pa

from pangrova._arrow_ipc import write_ipc_batches


class _PrimaryError(OSError):
    pass


class _CloseError(OSError):
    pass


class _FailingSink(RawIOBase):
    def __init__(self):
        self.pending = []
        self.seen = []
        self.output = bytearray()

    def writable(self):
        return True

    def write(self, data):
        if self.pending:
            error = self.pending.pop(0)
            self.seen.append(error)
            raise error
        self.output.extend(data)
        return len(data)


class ArrowIpcResourceLifecycleTest(unittest.TestCase):
    def setUp(self):
        self.schema = pa.schema([pa.field("id", pa.int64(), nullable=False)],
                                metadata={b"schema": b"exact"})
        self.batch = pa.RecordBatch.from_arrays([pa.array([1, 2], type=pa.int64())], schema=self.schema)

    def test_source_failure_is_primary_even_when_writer_close_also_fails(self):
        sink = _FailingSink()
        primary = _PrimaryError("upstream batch failed")
        cleanup = _CloseError("EOS write failed")

        def batches():
            yield self.batch
            # The first Arrow batch is fully emitted before the source fails.
            # Only writer.close can now encounter this sink failure.
            sink.pending.append(cleanup)
            raise primary

        with self.assertRaises(_PrimaryError) as failure:
            write_ipc_batches(sink, batches(), self.schema)
        self.assertIs(failure.exception, primary)
        self.assertIs(failure.exception.__cause__, cleanup)
        self.assertEqual(sink.seen, [cleanup])
        self.assertFalse(sink.closed)

    def test_data_write_failure_is_primary_and_preserves_any_close_failure(self):
        sink = _FailingSink()
        primary = _PrimaryError("batch write failed")
        cleanup = _CloseError("EOS after batch write failed")

        def batches():
            yield self.batch
            sink.pending.extend((primary, cleanup))
            yield self.batch

        with self.assertRaises(_PrimaryError) as failure:
            write_ipc_batches(sink, batches(), self.schema)
        self.assertIs(failure.exception, primary)
        self.assertIs(sink.seen[0], primary)
        # Arrow may stop its writer internally after a failed write. If close
        # attempts the EOS and encounters our second error, retain that cause.
        if cleanup in sink.seen:
            self.assertIs(failure.exception.__cause__, cleanup)
            self.assertEqual(sink.seen, [primary, cleanup])
        self.assertFalse(sink.closed)

    def test_writer_close_only_failure_is_not_suppressed(self):
        sink = _FailingSink()
        cleanup = _CloseError("EOS write failed")

        def batches():
            yield self.batch
            sink.pending.append(cleanup)

        with self.assertRaises(_CloseError) as failure:
            write_ipc_batches(sink, batches(), self.schema)
        self.assertIs(failure.exception, cleanup)
        self.assertEqual(sink.seen, [cleanup])
        self.assertFalse(sink.closed)

    def test_empty_result_retains_typed_schema_without_closing_caller_sink(self):
        sink = BytesIO()
        self.assertEqual(write_ipc_batches(sink, iter(()), self.schema), 0)
        self.assertFalse(sink.closed)
        with pa.ipc.open_stream(sink.getvalue()) as reader:
            self.assertTrue(reader.schema.equals(self.schema, check_metadata=True))
            self.assertEqual(reader.read_all().num_rows, 0)


if __name__ == "__main__":
    unittest.main()
