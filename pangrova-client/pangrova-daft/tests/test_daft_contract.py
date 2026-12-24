"""Requires real pinned Daft, PyArrow and B1 SDK. No fake Daft classes."""
import asyncio
from contextlib import contextmanager
import pickle
import unittest
from unittest.mock import patch

import pyarrow as pa
from daft.io.pushdowns import Pushdowns
from pangrova.dataset import MaterializedDatasetManifest, SnapshotDatasetManifest, DatasetSourceVersion
from pangrova.integrations._input import ReadBudget, InputSelection, WorkerClientFactory
from pangrova_daft.source import DatasetSource, _convert, _schema


class DaftContractTests(unittest.TestCase):
    def test_nullable_type_value_roundtrip(self):
        schema = pa.schema([pa.field("id", pa.int64()), pa.field("value", pa.int64())])
        batch = pa.RecordBatch.from_arrays([pa.array([1, None]), pa.array([7, None])], schema=schema)
        self.assertTrue(_convert(batch, schema).to_arrow_record_batch().equals(batch))
        self.assertIsNotNone(_schema(schema))
        for unsupported in (pa.schema([pa.field("id", pa.int64(), nullable=False)]),
                            schema.with_metadata({b"key": b"value"})):
            with self.assertRaises(ValueError):
                _schema(unsupported)
        with self.assertRaises(ValueError):
            _convert(batch, pa.schema([pa.field("id", pa.int32()), pa.field("value", pa.int64())]))

    def test_original_arrow_type_and_value_admission_matrix(self):
        # Actual pinned Daft conversion, not a fake framework or a live
        # production Dataset. Preserve the selected Arrow physical type and
        # value exactly or classify it as unqualified at empty preflight.
        # A supported type changing content is an actual failing regression.
        f32 = pa.array([0x7FC00021, -(1 << 31), 0x7F800000, None], type=pa.int32()).view(pa.float32())
        f64 = pa.array([0x7FF8000000000021, -(1 << 63), 0x7FF0000000000000, None],
                       type=pa.int64()).view(pa.float64())
        vector_field = pa.field("value", pa.list_(pa.float32(), 2),
                                metadata={b"ARROW:extension:name": b"pangrova.vector",
                                          b"ARROW:extension:metadata": b"2"})
        arrays = [
            ("bool", pa.field("value", pa.bool_()), pa.array([True, False, None], pa.bool_())),
            ("int8", pa.field("value", pa.int8()), pa.array([-128, 127, None], pa.int8())),
            ("uint8", pa.field("value", pa.uint8()), pa.array([0, 255, None], pa.uint8())),
            ("int16", pa.field("value", pa.int16()), pa.array([-32768, 32767, None], pa.int16())),
            ("int32", pa.field("value", pa.int32()), pa.array([-(1 << 31), (1 << 31)-1, None], pa.int32())),
            ("int64", pa.field("value", pa.int64()), pa.array([(1 << 53)+1, -(1 << 63), None], pa.int64())),
            ("float32", pa.field("value", pa.float32()), f32),
            ("float64", pa.field("value", pa.float64()), f64),
            ("binary", pa.field("value", pa.binary()), pa.array([b"\x00\xff", b"", None], pa.binary())),
            ("large_binary", pa.field("value", pa.large_binary()),
             pa.array([b"\x00\xff", b"", None], pa.large_binary())),
            ("fixed_binary", pa.field("value", pa.binary(4)),
             pa.array([b"\x00\x01\xff\xfe", None], pa.binary(4))),
            ("string", pa.field("value", pa.string()), pa.array(["文本😀", "", None], pa.string())),
            ("large_string", pa.field("value", pa.large_string()),
             pa.array(["文本😀", "", None], pa.large_string())),
            ("list", pa.field("value", pa.list_(pa.int32())),
             pa.array([[1, -2], None, []], pa.list_(pa.int32()))),
            ("large_list", pa.field("value", pa.large_list(pa.int32())),
             pa.array([[1, -2], None, []], pa.large_list(pa.int32()))),
            ("vector_metadata", vector_field, pa.array([[1.0, -0.0], None], vector_field.type)),
        ]
        qualified, unsupported = [], []
        for name, field, original in arrays:
            with self.subTest(name=name):
                schema = pa.schema([field])
                try:
                    _schema(schema)
                except ValueError as error:
                    if str(error) != "Pinned Daft conversion cannot preserve this exact Arrow schema":
                        raise
                    unsupported.append(name)
                    continue
                batch = pa.RecordBatch.from_arrays([original], schema=schema)
                # Never classify a data-dependent failure as a harmless empty
                # schema incompatibility. Exact source contents must be intact.
                restored = _convert(batch, schema).to_arrow_record_batch()
                self.assertTrue(restored.schema.equals(schema, check_metadata=True))
                actual = restored.column(0)
                if name in ("float32", "float64"):
                    bits = pa.int32() if name == "float32" else pa.int64()
                    self.assertTrue(actual.view(bits).equals(original.view(bits)))
                elif name == "vector_metadata":
                    self.assertEqual(actual.is_valid().to_pylist(), original.is_valid().to_pylist())
                    for a, b in zip(actual, original, strict=True):
                        if b.is_valid:
                            self.assertTrue(a.values.view(pa.int32()).equals(b.values.view(pa.int32())))
                else:
                    self.assertTrue(actual.equals(original))
                qualified.append(name)
        self.assertIn("int64", qualified)
        self.assertEqual(len(qualified) + len(unsupported), len(arrays))
        print("Daft exact conversion qualified:", ",".join(qualified))
        print("Daft exact conversion unqualified at preflight:", ",".join(unsupported))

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
        self.assertEqual(len(asyncio.run(tasks(source, Pushdowns(limit=1)))), 3)
        self.assertEqual(asyncio.run(tasks(source, Pushdowns(limit=0))), [])
        with self.assertRaises(ValueError):
            asyncio.run(tasks(source, Pushdowns(limit=-1)))
        with self.assertRaisesRegex(ValueError, "Projection must be a nonempty subset of the authorized selection"):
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

    def test_real_projection_materialized_snapshot_and_optimizer(self):
        schema = pa.schema([pa.field("a", pa.int64()), pa.field("b", pa.int64())])
        factory = WorkerClientFactory("my_worker", "factory")
        budget = ReadBudget(10, 4096, 4, 2, 1.0)
        versions = (DatasetSourceVersion("c.s.src", "ICEBERG", "1"),)
        materialized = MaterializedDatasetManifest(
            "c", "s", "d", 1, "a"*64, "b"*64, "order-v1",
            ("a", "b"), 2, 9999999999999, versions)
        snapshot = SnapshotDatasetManifest(
            "c", "s", "snp", 1, "c"*64, "d"*64, ("a", "b"),
            9999999999999, versions)
        selections = (
            InputSelection(materialized, "MATERIALIZED", ("a", "b"), budget, 0, 2),
            InputSelection(snapshot, "SNAPSHOT", ("a", "b"), budget),
        )

        @contextmanager
        def fixture_reader(factory, shard):
            # SDK I/O fixture only. Original server normally establishes identity.
            selected = shard.selection.projection
            values = {"a": [10, 11], "b": [20, None]}
            batch = pa.RecordBatch.from_arrays(
                [pa.array(values[name], type=pa.int64()) for name in selected],
                names=selected)
            yield iter([(0, 2, batch)])

        for selection in selections:
            source = DatasetSource(selection, factory, schema)
            async def tasks():
                return [task async for task in source.get_tasks(Pushdowns(columns=["b"]))]
            task, = asyncio.run(tasks())
            self.assertEqual(task._shard.selection.projection,
                             ("b",) if selection.mode == "MATERIALIZED" else ("a", "b"))
            if selection.mode == "MATERIALIZED":
                self.assertEqual((task._shard.request.start, task._shard.request.stop), (0, 2))
            with patch("pangrova_daft.source.open_shard_batches", fixture_reader):
                async def read_task():
                    return [x.to_arrow_record_batch() async for x in task.read()]
                batch, = asyncio.run(read_task())
                self.assertEqual(batch.schema.names, ["b"])
                self.assertEqual(batch.column(0).to_pylist(), [20, None])
                # Exercises pinned real Daft optimizer rather than manual Pushdowns only.
                self.assertEqual(source.read().select("b").to_pydict(), {"b": [20, None]})
            with self.assertRaises(ValueError):
                async def bad_tasks():
                    return [task async for task in source.get_tasks(Pushdowns(columns=["secret"]))]
                asyncio.run(bad_tasks())

    def test_native_residual_uses_authorized_hidden_column_in_both_modes(self):
        import daft
        schema = pa.schema([("a", pa.int64()), ("b", pa.int64())])
        factory = WorkerClientFactory("my_worker", "factory")
        budget = ReadBudget(10, 4096, 4, 2, 10)
        versions = (DatasetSourceVersion("c.s.src", "ICEBERG", "1"),)
        ordered = MaterializedDatasetManifest("c", "s", "d", 1, "a"*64, "b"*64, "order-v1",
            ("a", "b"), 4, 9999999999999, versions)
        snapshot = SnapshotDatasetManifest("c", "s", "snp", 1, "c"*64, "d"*64, ("a", "b"),
            9999999999999, versions)
        selections = (InputSelection(ordered, "MATERIALIZED", ("a", "b"), budget, 0, 4),
                      InputSelection(snapshot, "SNAPSHOT", ("a", "b"), budget))
        @contextmanager
        def reader(factory, shard):
            self.assertEqual(shard.selection.projection, ("a", "b"))
            batch = pa.RecordBatch.from_arrays([pa.array([1, 2, 3, 4]), pa.array([50, None, 20, 10])], schema=schema)
            yield iter([(0, 4, batch)])
        for selection in selections:
            source = DatasetSource(selection, factory, schema)
            async def tasks(push):
                return [task async for task in source.get_tasks(push)]
            predicate = daft.col("b") < 30
            task, = asyncio.run(tasks(Pushdowns(columns=["a"], filters=predicate)))
            self.assertEqual(tuple(task._output_schema.names), ("a", "b"))
            with self.assertRaisesRegex(ValueError, "outside the authorized selection"):
                asyncio.run(tasks(Pushdowns(columns=["a"], filters=daft.col("secret") == 1)))
            with patch("pangrova_daft.source.open_shard_batches", reader):
                self.assertEqual(source.read().where(predicate).select("a").to_pydict(), {"a": [3, 4]})
                self.assertEqual(source.read().where(daft.col("b").is_null()).select("a").to_pydict(), {"a": [2]})
                self.assertEqual(source.read().where(predicate & (daft.col("a") > 3)).select("a").to_pydict(), {"a": [4]})
                self.assertEqual(source.read().where(daft.col("b") < 0).select("a").to_pydict(), {"a": []})
                self.assertEqual(source.read().where(predicate).select("a").limit(1).to_pydict(), {"a": [3]})
                self.assertEqual(source.read().select("a").limit(0).to_pydict(), {"a": []})

    def test_native_aggregate_stays_above_authorized_input(self):
        import daft
        schema = pa.schema([("a", pa.int64()), ("b", pa.int64())])
        factory = WorkerClientFactory("my_worker", "factory")
        budget = ReadBudget(10, 4096, 4, 2, 10)
        versions = (DatasetSourceVersion("c.s.src", "ICEBERG", "1"),)
        ordered = MaterializedDatasetManifest("c", "s", "d", 1, "a"*64, "b"*64, "order-v1",
            ("a", "b"), 4, 9999999999999, versions)
        snapshot = SnapshotDatasetManifest("c", "s", "snp", 1, "c"*64, "d"*64, ("a", "b"),
            9999999999999, versions)
        selections = (InputSelection(ordered, "MATERIALIZED", ("a", "b"), budget, 0, 4),
                      InputSelection(snapshot, "SNAPSHOT", ("a", "b"), budget))
        projections = []

        @contextmanager
        def reader(factory, shard):
            fields = shard.selection.projection
            projections.append(fields)
            values = {"a": [1, 2, 3, 4], "b": [50, None, 20, 10]}
            batch = pa.RecordBatch.from_arrays(
                [pa.array(values[name], type=pa.int64()) for name in fields], names=fields)
            yield iter([(0, 4, batch)])

        for selection in selections:
            source = DatasetSource(selection, factory, schema)
            narrow = ("a",) if selection.mode == "MATERIALIZED" else ("a", "b")
            with patch("pangrova_daft.source.open_shard_batches", reader):
                projections.clear()
                self.assertEqual(source.read().count_rows(), 4)
                self.assertEqual(projections, [narrow])
                projections.clear()
                self.assertEqual(source.read().agg(daft.col("a").count()).to_pydict(), {"a": [4]})
                self.assertEqual(projections, [narrow])
                projections.clear()
                self.assertEqual(source.read().where(daft.col("b") < 30).count_rows(), 2)
                self.assertEqual(projections, [("a", "b")])


if __name__ == "__main__":
    unittest.main()
