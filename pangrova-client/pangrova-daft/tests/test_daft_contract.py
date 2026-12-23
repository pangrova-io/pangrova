"""Requires real pinned Daft, PyArrow and B1 SDK. No fake Daft classes."""
import asyncio
from contextlib import contextmanager
import pickle
import unittest
from unittest.mock import patch

import pyarrow as pa
from daft.io.pushdowns import Pushdowns
from pangrova.dataset import MaterializedDatasetManifest, DatasetSourceVersion
from pangrova.integrations._input import ReadBudget, InputSelection, WorkerClientFactory
from pangrova_daft.source import DatasetSource, _convert, _schema


class DaftContractTests(unittest.TestCase):
    def test_nullable_type_value_roundtrip(self):
        schema = pa.schema([pa.field("id", pa.int64()), pa.field("text", pa.string())])
        batch = pa.RecordBatch.from_arrays([pa.array([1, None]), pa.array(["a", None])], schema=schema)
        self.assertTrue(_convert(batch, schema).to_arrow_record_batch().equals(batch))
        self.assertIsNotNone(_schema(schema))
        for unsupported in (pa.schema([pa.field("id", pa.int64(), nullable=False)]),
                            schema.with_metadata({b"key": b"value"})):
            with self.assertRaises(ValueError):
                _schema(unsupported)
        with self.assertRaises(ValueError):
            _convert(batch, pa.schema([pa.field("id", pa.int32()), pa.field("text", pa.string())]))

    def test_exact_empty_and_logical_tasks(self):
        schema = pa.schema([pa.field("id", pa.int64())])
        factory = WorkerClientFactory("my_worker", "factory")
        def selection(rows):
            m = MaterializedDatasetManifest("c", "s", "d", 1, "a"*64, "b"*64, "order-v1",
                                            ("id",), rows, 9999999999999,
                                            (DatasetSourceVersion("c.s.src", "ICEBERG", "1"),))
            return InputSelection(m, "MATERIALIZED", ("id",), ReadBudget(10, 4096, 4, 4, 1.0), 0, rows)
        async def tasks(source, pushdowns):
            return [task async for task in source.get_tasks(pushdowns)]
        source = DatasetSource(selection(3), factory, schema, partitions=4)
        result = asyncio.run(tasks(source, Pushdowns.empty()))
        self.assertEqual(len(result), 3)
        self.assertEqual(len({task._shard.shard_id for task in result}), 3)
        self.assertEqual(pickle.loads(pickle.dumps(result[0]))._shard, result[0]._shard)
        self.assertEqual(asyncio.run(tasks(DatasetSource(selection(0), factory, schema), Pushdowns.empty())), [])
        with self.assertRaises(NotImplementedError):
            asyncio.run(tasks(source, Pushdowns(limit=1)))
        with self.assertRaises(NotImplementedError):
            asyncio.run(tasks(source, Pushdowns(columns=[])))

        @contextmanager
        def fixture_reader(factory, shard):
            batch = pa.RecordBatch.from_arrays([pa.array([shard.request.start], type=pa.int64())], schema=schema)
            yield iter([(shard.request.start, shard.request.stop, batch)])
        # Real framework-native conversion/run; the SDK I/O itself is a fixture, not production.
        with patch("pangrova_daft.source.open_shard_batches", fixture_reader):
            async def read_task():
                return [x.to_arrow_record_batch() async for x in result[0].read()]
            self.assertEqual(asyncio.run(read_task())[0].column(0).to_pylist(), [result[0]._shard.request.start])


if __name__ == "__main__":
    unittest.main()
