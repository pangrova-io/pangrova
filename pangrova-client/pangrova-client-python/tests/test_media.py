"""Exact Flight page decoding and seekable media selection."""

from contextlib import contextmanager, nullcontext
import io
import unittest

import pyarrow as pa

from pangrova import Client, ProtocolError


def batch(size=8, encoded="", digest="a" * 64):
    return pa.record_batch([[size is None], [size], [encoded], [digest]],
                           names=["is_null", "size_bytes", "data_base64", "manifest_sha256"])


class Pages:
    def __init__(self, *responses):
        self.requests = []
        self.responses = iter(responses)

    @contextmanager
    def submit(self, sql, parameters):
        self.requests.append((sql, parameters))
        yield self

    def batches(self):
        return nullcontext(next(self.responses))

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

    def test_coordinates_are_exact_bigints(self):
        pages = Pages()
        for invalid in (True, -1, 2**63, 0.5, "1"):
            with self.assertRaises(ValueError):
                pages.ref(invalid)
        self.assertEqual(pages.requests, [])
