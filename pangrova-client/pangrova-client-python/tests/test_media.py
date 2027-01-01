"""Exact Flight page decoding and seekable media selection."""

from contextlib import contextmanager
import io
import unittest
from time import monotonic

import pyarrow as pa

from pangrova import Client, ProtocolError
from pangrova.client import QueryBatchStream
from pangrova.models import QueryStatus


def batch(size=8, encoded="", digest="a" * 64):
    return pa.record_batch([[size is None], [size], [encoded], [digest]], schema=pa.schema([
        ("is_null", pa.bool_()), ("size_bytes", pa.int64()),
        ("data_base64", pa.string()), ("manifest_sha256", pa.string())]))


class Pages:
    def __init__(self, *responses):
        self.requests = []
        self.responses = iter(responses)
        self.waits = []
        self.fail_drain = False

    @contextmanager
    def submit(self, sql, parameters):
        self.requests.append((sql, parameters))
        yield self

    def batches(self):
        class ArrowRows:
            schema = None

            def __init__(self, response):
                self.rows = iter(response)

            def __next__(self):
                return next(self.rows)

            def close(self):
                pass

        return QueryBatchStream(self, ArrowRows(next(self.responses)), monotonic() + 30, None)

    def _wait_deadline(self, target, deadline):
        self.waits.append((len(self.requests), target))
        if target == "DRAINED" and self.fail_drain:
            raise TimeoutError("original read did not drain")
        return QueryStatus(str(len(self.requests)), "FINISHED", "STREAM", drained=target == "DRAINED")

    def ref(self, row=0):
        return Client.media_ref(self, ('a"b', 'default'), 'records', "payload", version=2, row_id=row)


class MediaTest(unittest.TestCase):
    def test_null_and_empty(self):
        pages = Pages([batch(None, None)], [batch(0)])
        self.assertIsNone(pages.ref())
        with pages.ref(1).open() as stream:
            self.assertEqual(stream.read(), b"")
        self.assertEqual(len(pages.requests), 2)
        self.assertEqual(pages.requests[1], ('CALL "a""b".read_blob(?, ?, ?, ?, ?, ?)',
                                             ("default.records", "payload", 2, 1, 0, 0)))

    def test_explicit_empty_range_waits_for_its_own_drain_without_resubmitting(self):
        pages = Pages([batch()], [batch()], [batch()])
        ref = pages.ref()
        self.assertEqual(ref.read_at(ref.size, 0), b"")
        pages.fail_drain = True
        with self.assertRaisesRegex(TimeoutError, "original read did not drain"):
            ref.read_at(1, 0)
        self.assertEqual([args[-2:] for _, args in pages.requests], [(0, 0), (8, 0), (1, 0)])
        self.assertEqual(pages.waits, [(i, target) for i in range(1, 4)
                                       for target in ("TERMINAL", "DRAINED")])

    def test_mismatched_pages_never_advance_or_mutate_the_buffer(self):
        for malformed in ([], [batch(encoded="YWI=")] * 2, [batch(encoded="YQ==")],
                          [batch(encoded="!!!!")], [batch(7, "YWI=")], [batch(8, "YWI=", "b" * 64)]):
            with Pages([batch()], malformed).ref().open() as stream:
                stream.seek(-2, io.SEEK_END)
                target = bytearray(b"xx")
                with self.assertRaises(ProtocolError):
                    stream.readinto(target)
                self.assertEqual(target, b"xx")
                self.assertEqual(stream.tell(), 6)

    def test_large_unbounded_read_refused_before_io(self):
        pages = Pages([batch(100000)], [batch(100000, "YWI=")])
        with pages.ref().open() as stream:
            with self.assertRaises(ValueError):
                stream.read()
            self.assertEqual(stream.tell(), 0)
            stream.seek(65535)
            target = bytearray(2)
            self.assertEqual(stream.readinto(target), 2)
            self.assertEqual(target, b"ab")
        self.assertEqual(pages.requests[-1][1][-2:], (65535, 2))
        with self.assertRaises(ValueError):
            stream.read(0)

    def test_rejects_a_narrowed_sql_type_and_oversized_wire_string(self):
        row = batch()
        narrowed = pa.record_batch([row.column(0), pa.array([8], type=pa.int8()),
                                    row.column(2), row.column(3)], names=row.schema.names)
        for wrong in (narrowed, batch(encoded="A" * 131072), batch(digest="a" * 1024)):
            with self.assertRaises(ProtocolError):
                Pages([wrong]).ref()

    def test_sliced_string_windows_measure_the_selected_bytes_not_the_backing_buffer(self):
        origins = [batch(8, "a" * 131072, "b" * 2048), batch(), batch(8, "YWI="), batch(None, None)]
        original = pa.Table.from_batches(origins).combine_chunks().to_batches()[0]
        pages = Pages([original.slice(1, 1)], [original.slice(2, 1)], [original.slice(3, 1)])
        ref = pages.ref()
        self.assertEqual(ref.read_at(1, 2), b"ab")
        self.assertIsNone(pages.ref(1))

    def test_coordinates_are_exact_bigints(self):
        pages = Pages()
        for invalid in (True, -1, 2**63, 0.5, "1"):
            with self.assertRaises(ValueError):
                pages.ref(invalid)
        self.assertEqual(pages.requests, [])
