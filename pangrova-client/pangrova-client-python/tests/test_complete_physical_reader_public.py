"""The public framework-neutral wrapper over an already selected local page stream."""
from contextlib import contextmanager
from dataclasses import dataclass, replace
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import pyarrow as pa

from pangrova import integrations
from pangrova.dataset import DatasetReadError
from pangrova.integrations import _reader, open_complete_physical_shard_batches


@dataclass(frozen=True)
class _Position:
    plan_sha256: str
    member_id: str
    confirmed_position: int
    exhausted: bool = False


class CompletePhysicalReaderPublicTest(unittest.TestCase):
    def setUp(self):
        self.start = _Position("plan", "member", 0)
        self.mid = replace(self.start, confirmed_position=2)
        self.end = replace(self.mid, confirmed_position=3, exhausted=True)
        self.shard = SimpleNamespace(start=self.start)
        self.factory = object()
        self.schema = pa.schema([("id", pa.int64())])
        self.events = []

    def _batch(self, value):
        return pa.record_batch([pa.array([value], type=pa.int64())], schema=self.schema)

    def _pages(self, packets):
        @contextmanager
        def open_pages(factory, shard, start, schema):
            self.assertIs(factory, self.factory)
            self.assertIs(shard, self.shard)
            self.assertIs(start, self.start)
            self.assertTrue(schema.equals(self.schema, check_metadata=True))
            self.events.append("enter")

            def pages():
                for index, packet in enumerate(packets):
                    self.events.append(index)
                    yield packet

            source = pages()
            try:
                yield source
            finally:
                source.close()
                self.events.append("close")

        return open_pages

    def test_facade_is_the_single_original_reader_and_preserves_complete_member(self):
        self.assertIn("open_complete_physical_shard_batches", integrations.__all__)
        self.assertIs(open_complete_physical_shard_batches, _reader.open_complete_physical_shard_batches)
        packets = [(self.start, (self._batch(1), self._batch(2)), self.mid),
                   (self.mid, (self._batch(3),), self.end)]
        with patch.object(_reader, "open_physical_shard_pages", side_effect=self._pages(packets)):
            with open_complete_physical_shard_batches(self.factory, self.shard, self.schema) as batches:
                rows = [(start, stop, batch.column("id").to_pylist()) for start, stop, batch in batches]
        self.assertEqual(rows, [(None, None, [1]), (None, None, [2]), (None, None, [3])])
        self.assertEqual(self.events, ["enter", 0, 1, "close"])

    def test_early_close_releases_without_requesting_next_page(self):
        packets = [(self.start, (self._batch(1), self._batch(2)), self.mid),
                   (self.mid, (self._batch(3),), self.end)]
        with patch.object(_reader, "open_physical_shard_pages", side_effect=self._pages(packets)):
            with open_complete_physical_shard_batches(self.factory, self.shard, self.schema) as batches:
                self.assertEqual(next(batches)[2].column("id").to_pylist(), [1])
        self.assertEqual(self.events, ["enter", 0, "close"])

    def test_incomplete_member_does_not_report_successful_eof(self):
        packets = [(self.start, (self._batch(1), self._batch(2)), self.mid)]
        with patch.object(_reader, "open_physical_shard_pages", side_effect=self._pages(packets)):
            with open_complete_physical_shard_batches(self.factory, self.shard, self.schema) as batches:
                self.assertEqual(next(batches)[2].column("id").to_pylist(), [1])
                self.assertEqual(next(batches)[2].column("id").to_pylist(), [2])
                with self.assertRaisesRegex(DatasetReadError, "did not exhaust"):
                    next(batches)
        self.assertEqual(self.events, ["enter", 0, "close"])

    def test_discontinuous_page_is_not_published(self):
        packets = [(replace(self.start, confirmed_position=1), (self._batch(9),), self.mid)]
        with patch.object(_reader, "open_physical_shard_pages", side_effect=self._pages(packets)):
            with open_complete_physical_shard_batches(self.factory, self.shard, self.schema) as batches:
                with self.assertRaisesRegex(DatasetReadError, "exact member continuation"):
                    next(batches)
        self.assertEqual(self.events, ["enter", 0, "close"])


if __name__ == "__main__":
    unittest.main()
