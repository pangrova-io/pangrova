"""Run without Ray: real Arrow and core contracts; controlled reader boundary."""
from contextlib import contextmanager
import pickle
import unittest
from unittest.mock import patch

import pyarrow as pa

from pangrova.dataset import (
    DatasetReadError, DatasetSourceVersion, MaterializedDatasetManifest,
    SnapshotDatasetManifest,
)
from pangrova.integrations._input import InputSelection, ReadBudget, WorkerClientFactory
from pangrova_ray.source import ORDINAL, RayReadPlan, _blocks, _task


FACTORY = WorkerClientFactory("test_factory_module", "connect")
SCHEMA = pa.schema([pa.field("sample", pa.int64(), nullable=True)])
START = (1 << 53) + 7


def selection(*, mode="MATERIALIZED", rows=8, start=START, budget=None, columns=("sample",)):
    common = dict(catalog="cat", schema="sc", name="ds", version=2,
                  manifest_sha256="a" * 64, schema_sha256="b" * 64, columns=columns,
                  retention_until_epoch_ms=4102444800000,
                  source_versions=(DatasetSourceVersion("cat.sc.source", "lance", "12"),))
    budget = budget or ReadBudget(100, 65536, 16, 2, 30)
    if mode == "MATERIALIZED":
        manifest = MaterializedDatasetManifest(**common, order_version="1", row_count=start + rows)
        return InputSelection(manifest, mode, columns, budget, start, start + rows)
    return InputSelection(SnapshotDatasetManifest(**common), mode, columns, budget)


def batch(values, schema=SCHEMA):
    return pa.RecordBatch.from_arrays([pa.array(values, type=schema[0].type)], schema=schema)


def controlled(parts, events):
    @contextmanager
    def reader(factory, shard):
        events.append(("open", factory, shard.shard_id))
        try:
            yield iter(parts)
        finally:
            events.append(("close", shard.shard_id))
    return reader


class RaySourceContractTest(unittest.TestCase):
    def test_immutable_roster_and_worker_factory_serialization(self):
        plan = RayReadPlan(selection(), FACTORY, SCHEMA, 3, 1024)
        self.assertEqual([(s.request.start, s.request.stop) for s in plan.shards],
                         [(START, START+3), (START+3, START+6), (START+6, START+8)])
        encoded = pickle.dumps(plan)
        restored = pickle.loads(encoded)
        self.assertEqual([s.shard_id for s in restored.shards], [s.shard_id for s in plan.shards])
        self.assertEqual(restored.client_factory, FACTORY)
        self.assertNotIn(b"secret-token", encoded)
        large = RayReadPlan(selection(rows=4096, budget=ReadBudget(100, 65536, 16, 2, 30)),
                            FACTORY, SCHEMA, 4096, 1024)
        task = _task(large, large.shards[0])
        self.assertLess(len(pickle.dumps(task)), 4096)
        self.assertEqual(pickle.loads(pickle.dumps(task)).shard.shard_id, large.shards[0].shard_id)
        with self.assertRaises(TypeError):
            RayReadPlan(selection(), lambda: "secret-token", SCHEMA, 1, 1024)

    def test_exact_bigint_ordinals_nulls_and_replay(self):
        plan = RayReadPlan(selection(rows=4), FACTORY, SCHEMA, 1, 1024)
        parts = [(START, START+2, batch([START, None])),
                 (START+2, START+4, batch([0, START+3]))]
        events = []
        with patch("pangrova_ray.source.open_shard_batches", controlled(parts, events)):
            first = list(_blocks(_task(plan, plan.shards[0])))
            second = list(_blocks(_task(plan, plan.shards[0])))
        self.assertEqual(first, second)
        self.assertEqual(pa.concat_tables(first)[ORDINAL].to_pylist(), list(range(START, START+4)))
        self.assertEqual(pa.concat_tables(first)["sample"].to_pylist(), [START, None, 0, START+3])
        self.assertFalse(first[0].schema.field(ORDINAL).nullable)
        self.assertEqual([event[0] for event in events], ["open", "close", "open", "close"])

    def test_limit_and_cancellation_close_without_checkpoint(self):
        plan = RayReadPlan(selection(rows=4), FACTORY, SCHEMA, 1, 1024)
        parts = [(START, START+4, batch([0, 1, 2, 3]))]
        events = []
        with patch("pangrova_ray.source.open_shard_batches", controlled(parts, events)):
            one = list(_blocks(_task(plan, plan.shards[0]), 1))
            self.assertEqual(one[0][ORDINAL].to_pylist(), [START])
            self.assertEqual(list(_blocks(_task(plan, plan.shards[0]), 0)), [])
            gen = _blocks(_task(plan, plan.shards[0]))
            next(gen)
            gen.close()
        self.assertEqual([event[0] for event in events], ["open", "close", "open", "close"])

    def test_snapshot_never_creates_ordinal_or_offset(self):
        selected = selection(mode="SNAPSHOT")
        with self.assertRaises(ValueError):
            RayReadPlan(selected, FACTORY, SCHEMA, 2, 1024)
        plan = RayReadPlan(selected, FACTORY, SCHEMA, 1, 1024)
        events = []
        with patch("pangrova_ray.source.open_shard_batches",
                   controlled([(None, None, batch([1, None]))], events)):
            output = list(_blocks(_task(plan, plan.shards[0])))
        self.assertEqual(output[0].schema, SCHEMA)
        self.assertNotIn(ORDINAL, output[0].schema.names)
        with patch("pangrova_ray.source.open_shard_batches",
                   controlled([(0, 2, batch([1, None]))], events)):
            with self.assertRaises(DatasetReadError):
                list(_blocks(_task(plan, plan.shards[0])))

    def test_fail_closed_schema_order_short_read_and_buffer_bound(self):
        plan = RayReadPlan(selection(rows=2), FACTORY, SCHEMA, 1, 1024)
        wrong_schema = pa.schema([pa.field("sample", pa.int32())])
        for parts in (
                [(START, START+2, batch([1, 2], wrong_schema))],
                [(START+1, START+2, batch([1]))],
                [(START, START+1, batch([1]))],
                [(START, START+3, batch([1, 2, 3]))]):
            events = []
            with patch("pangrova_ray.source.open_shard_batches", controlled(parts, events)):
                with self.assertRaises(DatasetReadError):
                    list(_blocks(_task(plan, plan.shards[0])))
            self.assertEqual([event[0] for event in events], ["open", "close"])
        small = RayReadPlan(selection(rows=2), FACTORY, SCHEMA, 1, 16)
        with patch("pangrova_ray.source.open_shard_batches",
                   controlled([(START, START+2, batch([1, 2]))], [])):
            with self.assertRaises(DatasetReadError):
                list(_blocks(_task(small, small.shards[0])))

    def test_projection_reserved_empty_and_budget(self):
        with self.assertRaises(ValueError):
            RayReadPlan(selection(), FACTORY, pa.schema([("other", pa.int64())]), 1, 1024)
        with self.assertRaises(ValueError):
            RayReadPlan(selection(columns=(ORDINAL.upper(),)), FACTORY,
                        pa.schema([(ORDINAL.upper(), pa.int64())]), 1, 1024)
        empty = RayReadPlan(selection(rows=0, start=0), FACTORY, SCHEMA, 4, 1024)
        self.assertEqual(empty.shards, ())
        with self.assertRaises(ValueError):
            RayReadPlan(selection(rows=8, budget=ReadBudget(2, 65536, 4, 2, 10)),
                        FACTORY, SCHEMA, 3, 1024)

    def test_adapter_uses_only_public_pangrova_integration_imports(self):
        import ast
        from pathlib import Path
        import pangrova_ray.source as ray_source
        private_imports = []
        for path in sorted(Path(ray_source.__file__).resolve().parent.glob("*.py")):
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom) and node.module and node.module.startswith("pangrova.integrations."):
                    private_imports.append((path.name, node.module))
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if alias.name.startswith("pangrova.integrations."):
                            private_imports.append((path.name, alias.name))
        self.assertEqual(private_imports, [])

if __name__ == "__main__":
    unittest.main()
