"""Physical Daft adapter contracts use the same qualified page as Ray."""
import asyncio
from contextlib import contextmanager
from dataclasses import replace
import unittest
from unittest.mock import patch

import pyarrow as pa
from daft.io.pushdowns import Pushdowns
from pangrova.dataset import DatasetPhysicalRead, DatasetReadError, DatasetSourceVersion, SnapshotDatasetManifest
from pangrova.dataset_physical import PhysicalDatasetCheckpoint
from pangrova.integrations import InputSelection, PhysicalInputShard, ReadBudget, WorkerClientFactory
from pangrova_daft import DatasetSource, discover_physical_sources

SCHEMA = pa.schema([("sample", pa.int64()), ("value", pa.int64())])
FACTORY = WorkerClientFactory("fixture_worker", "connect")


def selection():
    manifest = SnapshotDatasetManifest("lake", "training", "samples", 7, "a"*64, "b"*64,
                                       tuple(SCHEMA.names), 4102444800000,
                                       (DatasetSourceVersion("lake.raw.samples", "ICEBERG", "1"),),
                                       DatasetPhysicalRead("source-occurrence-locator-v1", "c"*64, 4))
    return InputSelection(manifest, "PHYSICAL", manifest.columns, ReadBudget(8, 4096, 4, 2, 15))


def member(selected, identifier):
    return PhysicalInputShard(selected, PhysicalDatasetCheckpoint("c"*64, identifier*64))


def batch(values):
    return pa.record_batch([pa.array(values, type=pa.int64()), pa.array([11]*len(values), type=pa.int64())], schema=SCHEMA)


class DaftPhysicalTest(unittest.TestCase):
    def test_discovery_bounded_and_sparse_projected_member_replay(self):
        selected = selection()
        a, b = member(selected, "d"), member(selected, "e")
        events = []

        def discovered(factory, selected, after, limit):
            self.assertEqual(limit, 1)
            yield "next-metadata", (a,)
            yield None, (b,)

        with patch("pangrova_daft.source.discover_physical_shards", discovered):
            plans = discover_physical_sources(selected, FACTORY, SCHEMA, limit=1)
            token, first = next(plans)
            self.assertEqual(token, "next-metadata")
            self.assertEqual(first._physical_shards, (a,))
            token, second = next(plans)
            self.assertIsNone(token)
            self.assertEqual(second._physical_shards, (b,))
            plans.close()
        with self.assertRaises(ValueError):
            DatasetSource(selected, FACTORY, SCHEMA, physical_shards=(a, a))
        with self.assertRaises(ValueError):
            next(discover_physical_sources(selected, FACTORY, SCHEMA, limit=3))
        middle = replace(a.start, confirmed_position=99)
        end = replace(middle, confirmed_position=800, exhausted=True)

        @contextmanager
        def pages(factory, shard, checkpoint, schema):
            self.assertEqual(shard, a)
            self.assertEqual(schema, SCHEMA)
            events.append(("open", checkpoint))
            try:
                yield iter([(a.start, (batch([10, None]),), middle),
                            (middle, (batch([20]),), end)])
            finally:
                events.append(("close", checkpoint))

        async def read():
            task, = [t async for t in first.get_tasks(Pushdowns(columns=["sample"]))]
            self.assertEqual(task._shard.selection.projection, tuple(SCHEMA.names))
            result = []
            async for block in task.read():
                data = block.to_arrow_record_batch()
                self.assertEqual(data.schema.names, ["sample"])
                result.extend(data.column(0).to_pylist())
            return result

        with patch("pangrova.integrations._reader.open_physical_shard_pages", pages):
            self.assertEqual(asyncio.run(read()), [10, None, 20])
            self.assertEqual(asyncio.run(read()), [10, None, 20])
        self.assertEqual(events, [("open", a.start), ("close", a.start)]*2)
        self.assertEqual(a.start.confirmed_position, -1)

    def test_native_residual_keeps_sparse_member_exact_then_projects(self):
        import daft
        selected = selection()
        a = member(selected, "d")
        source = DatasetSource(selected, FACTORY, SCHEMA, physical_shards=(a,))
        expected = pa.record_batch([pa.array([10, 20, 30], type=pa.int64()),
                                    pa.array([None, 1, 0], type=pa.int64())], schema=SCHEMA)
        end = replace(a.start, confirmed_position=800, exhausted=True)
        events = []

        @contextmanager
        def pages(factory, shard, checkpoint, schema):
            self.assertEqual(shard, a)
            self.assertEqual(schema, SCHEMA)
            events.append("open")
            try:
                yield iter([(checkpoint, (expected,), end)])
            finally:
                events.append("close")

        with patch("pangrova.integrations._reader.open_physical_shard_pages", pages):
            actual = source.read().where(daft.col("value") > 0).select("sample").to_pydict()
            self.assertEqual(actual, {"sample": [20]})
            prefix = source.read().where(daft.col("value") >= 0).select("sample").limit(1).to_pydict()
            self.assertEqual(prefix, {"sample": [20]})
            before = len(events)
            self.assertEqual(source.read().select("sample").limit(0).to_pydict(), {"sample": []})
            self.assertEqual(len(events), before)
        self.assertEqual(events, ["open", "close"] * 2)
        self.assertEqual(a.start.confirmed_position, -1)

    def test_incomplete_member_cannot_silently_complete(self):
        selected = selection()
        a = member(selected, "d")
        source = DatasetSource(selected, FACTORY, SCHEMA, physical_shards=(a,))

        @contextmanager
        def pages(factory, shard, checkpoint, schema):
            yield iter([(a.start, (batch([10]),), replace(a.start, confirmed_position=8))])

        async def read():
            task, = [t async for t in source.get_tasks(Pushdowns.empty())]
            return [block async for block in task.read()]

        with patch("pangrova.integrations._reader.open_physical_shard_pages", pages):
            with self.assertRaisesRegex(DatasetReadError, "did not exhaust"):
                asyncio.run(read())
