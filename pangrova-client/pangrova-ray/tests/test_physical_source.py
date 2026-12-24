"""Physical adapter contract with actual core identities and real Arrow."""
from contextlib import contextmanager
from dataclasses import replace
import unittest
from unittest.mock import patch

from pangrova.dataset import DatasetPhysicalRead, DatasetReadError
from pangrova.dataset_physical import PhysicalDatasetCheckpoint
from pangrova.integrations._input import InputSelection, PhysicalInputShard
from pangrova_ray.source import (ORDINAL, PhysicalRayReadPlan, _blocks, _task,
                                 discover_ray_physical_plans)

from test_source import FACTORY, SCHEMA, batch, selection


def selected_physical():
    snapshot = selection(mode="SNAPSHOT")
    manifest = replace(snapshot.manifest, physical_read=DatasetPhysicalRead(
        "source-occurrence-locator-v1", "c" * 64, 4))
    return InputSelection(manifest, "PHYSICAL", snapshot.projection, snapshot.budget)


def member(selected, identity="d"):
    return PhysicalInputShard(selected, PhysicalDatasetCheckpoint("c"*64, identity*64))


def controlled_pages(parts, events):
    @contextmanager
    def reader(factory, shard, checkpoint, schema):
        events.append(("open", checkpoint))
        try:
            yield iter(parts)
        finally:
            events.append(("close", checkpoint))
    return reader


class PhysicalSourceContractTest(unittest.TestCase):
    def test_discovery_only_one_page_at_a_time(self):
        selected = selected_physical()
        a, b = member(selected, "d"), member(selected, "e")
        events = []

        def discovered(factory, selected, after, limit):
            events.append(("request", after, limit))
            try:
                yield "next-metadata", (a,)
                events.append(("second", after, limit))
                yield None, (b,)
            finally:
                events.append(("closed", after, limit))

        with patch("pangrova_ray.source.discover_physical_shards", discovered):
            plans = discover_ray_physical_plans(selected, FACTORY, SCHEMA, limit=1, max_block_bytes=1024)
            token, first = next(plans)
            self.assertEqual(token, "next-metadata")
            self.assertEqual(first.shards, (a,))
            self.assertEqual([e[0] for e in events], ["request"])
            token, second = next(plans)
            self.assertEqual(second.shards, (b,))
            self.assertIsNone(token)
            plans.close()
        self.assertEqual([e[0] for e in events], ["request", "second", "closed"])
        self.assertNotEqual(first.shards[0].shard_id, second.shards[0].shard_id)
        with self.assertRaises(ValueError):
            PhysicalRayReadPlan(selected, FACTORY, SCHEMA, (a, a), 1024)

    def test_verified_sparse_member_replay_no_fake_ordinals(self):
        selected = selected_physical()
        shard = member(selected)
        plan = PhysicalRayReadPlan(selected, FACTORY, SCHEMA, (shard,), 1024)
        task = _task(plan, shard)
        first = replace(shard.start, confirmed_position=99)
        last = replace(first, confirmed_position=800, exhausted=True)
        parts = [(shard.start, (batch([10, None]),), first),
                 (first, (batch([20]),), last)]
        events = []
        with patch("pangrova.integrations._reader.open_physical_shard_pages", controlled_pages(parts, events)):
            result = list(_blocks(task))
            self.assertEqual(result, list(_blocks(task)))
        self.assertEqual([b["sample"].to_pylist() for b in result], [[10, None], [20]])
        self.assertTrue(all(ORDINAL not in b.schema.names for b in result))
        self.assertEqual([event[1] for event in events], [shard.start] * 4)

    def test_incomplete_wrong_member_and_prefix_cancel(self):
        selected = selected_physical()
        shard = member(selected)
        plan = PhysicalRayReadPlan(selected, FACTORY, SCHEMA, (shard,), 1024)
        task = _task(plan, shard)
        cursor = replace(shard.start, confirmed_position=9)
        for parts in (
                [(shard.start, (batch([3]),), cursor)],
                [(shard.start, (batch([3]),), replace(cursor, member_id="e"*64, exhausted=True))],
                [(shard.start, (batch([3]),), shard.start)]):
            events = []
            with patch("pangrova.integrations._reader.open_physical_shard_pages", controlled_pages(parts, events)):
                with self.assertRaises(DatasetReadError):
                    list(_blocks(task))
            self.assertEqual([event[0] for event in events], ["open", "close"])
        events = []
        with patch("pangrova.integrations._reader.open_physical_shard_pages",
                   controlled_pages([(shard.start, (batch([1, 2]),), cursor)], events)):
            result = list(_blocks(task, 1))
        self.assertEqual(result[0]["sample"].to_pylist(), [1])
        self.assertEqual([event[0] for event in events], ["open", "close"])

if __name__ == "__main__":
    unittest.main()
