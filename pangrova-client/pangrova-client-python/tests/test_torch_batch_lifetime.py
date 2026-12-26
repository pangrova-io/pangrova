"""Ordinary logical consumer buffer ownership, independent of remote services."""
from contextlib import contextmanager
import unittest
from unittest.mock import patch
import weakref

import numpy as np
import pyarrow as pa
import torch

from pangrova.dataset import DatasetSourceVersion, MaterializedDatasetManifest, SnapshotDatasetManifest
from pangrova.dataset_tensor import DatasetTensorLayout, DatasetVariableTensorLayout
from pangrova.integrations import InputSelection, ReadBudget, WorkerClientFactory
from pangrova.integrations import torch as integration


def never_connect():
    raise AssertionError("The ownership test uses only a local Arrow source")


class TorchBatchLifetimeTest(unittest.TestCase):
    def _manifest(self, columns, *, row_count=None, fixed=(), variable=()):
        common = dict(catalog="lake", schema="training", name="samples", version=1,
                      manifest_sha256="a" * 64, schema_sha256="b" * 64, columns=columns,
                      retention_until_epoch_ms=4102444800000,
                      source_versions=(DatasetSourceVersion("lake.training.source", "iceberg", "1"),))
        if row_count is not None:
            return MaterializedDatasetManifest(**common, order_version="v1", row_count=row_count)
        return SnapshotDatasetManifest(**common, tensor_columns=fixed, variable_tensor_columns=variable)

    def _dataset(self, manifest, *, columns=None, media_columns=()):
        budget = ReadBudget(4, 65536, 1, 1, 10)
        if isinstance(manifest, MaterializedDatasetManifest):
            selection = InputSelection(manifest, "MATERIALIZED", manifest.columns, budget,
                                       0, manifest.row_count)
        else:
            selection = InputSelection(manifest, "SNAPSHOT", manifest.columns, budget)
        factory = WorkerClientFactory("test_torch_batch_lifetime", "never_connect")
        with patch.object(integration, "_global_rank", return_value=(0, 1)):
            return integration.PangrovaIterableDataset(
                selection, factory, columns=columns, media_columns=media_columns)

    @staticmethod
    def _reader(pool, schema, packets, observations, events):
        @contextmanager
        def reader(*args, **kwargs):
            events.append("enter")

            def batches():
                for start, stop, values in packets:
                    batch = pa.RecordBatch.from_arrays(
                        [pa.array(v, type=f.type, memory_pool=pool) for f, v in zip(schema, values)],
                        schema=schema)
                    events.append("batch")
                    before = pool.bytes_allocated()
                    previous = weakref.ref(batch)
                    yield start, stop, batch
                    del batch
                    # At the exact point before the subsequent read/decode,
                    # the consumer may retain its owned output, not our input.
                    observations.append((previous() is None, pool.bytes_allocated(), before))

            stream = batches()
            try:
                yield stream
            finally:
                stream.close()
                events.append("close")

        return reader

    def test_snapshot_drops_each_arrow_backing_buffer_before_decoding_next_batch(self):
        fixed = DatasetTensorLayout("fixed", "int16", (2,), ("x",), "big", "m", 4)
        ragged = DatasetVariableTensorLayout("ragged", "shape", "float32", ("x",), "little", "m")
        tags = {b"ARROW:extension:name": b"pangrova.vector", b"ARROW:extension:metadata": b"2"}
        schema = pa.schema([
            pa.field("id", pa.int64()), pa.field("flag", pa.bool_()),
            pa.field("fixed", pa.binary()), pa.field("ragged", pa.binary()),
            pa.field("shape", pa.list_(pa.int32())), pa.field("media_bin", pa.binary()),
            pa.field("media_text", pa.string()), pa.field("vector", pa.list_(pa.float32()), metadata=tags),
        ])
        manifest = self._manifest(tuple(schema.names), fixed=(fixed,), variable=(ragged,))
        columns = tuple(name for name in schema.names if name != "shape")
        dataset = self._dataset(manifest, columns=columns, media_columns=("media_bin", "media_text"))

        def values(base):
            return [[base, None], [True, None],
                    [np.array([2, 4], dtype=">i2").tobytes(), None],
                    [None, np.array([1.5, 2.5, 3.5], dtype="<f4").tobytes()],
                    [None, [3]], [bytes((1, 2)), None], ["asset-图", None], [[1.25, 2.5], None]]

        pool = pa.proxy_memory_pool(pa.default_memory_pool())
        observations, events = [], []
        packets = [(None, None, values(2**60 + 1)), (None, None, values(2**60 + 2))]
        with patch.object(integration, "open_shard_batches",
                          side_effect=self._reader(pool, schema, packets, observations, events)):
            first, second = list(dataset)
        self.assertEqual(events, ["enter", "batch", "batch", "close"])
        self.assertEqual(len(observations), 2)
        for released, retained, before in observations:
            self.assertGreater(before, 0)
            self.assertTrue(released)
            self.assertEqual(retained, 0)
        self.assertEqual(pool.bytes_allocated(), 0)
        self.assertIsNone(first["start"])
        self.assertIsNone(first["candidate"])
        first, second = first["columns"], second["columns"]
        self.assertEqual(first["id"]["values"].dtype, torch.int64)
        self.assertEqual(first["id"]["values"].tolist(), [2**60 + 1, 0])
        self.assertEqual(second["id"]["values"].tolist(), [2**60 + 2, 0])
        self.assertEqual(first["id"]["valid"].tolist(), [True, False])
        self.assertEqual(first["flag"]["values"].tolist(), [True, False])
        self.assertEqual(first["fixed"]["values"][0].dtype, torch.int16)
        self.assertEqual(first["fixed"]["values"][0].tolist(), [2, 4])
        self.assertIsNone(first["fixed"]["values"][1])
        self.assertEqual(first["ragged"]["values"][1].tolist(), [1.5, 2.5, 3.5])
        self.assertIsNone(first["ragged"]["values"][0])
        self.assertEqual(first["media_bin"]["values"], (bytes((1, 2)), None))
        self.assertEqual(first["media_text"]["values"], ("asset-图", None))
        self.assertEqual(first["vector"]["values"].tolist(), [[1.25, 2.5], [0.0, 0.0]])
        # The original buffers are already released. The output is still owned
        # and writable, including the endian-converting fixed tensor.
        first["fixed"]["values"][0][0] = 99
        self.assertEqual(first["fixed"]["values"][0].tolist(), [99, 4])
        self.assertEqual(second["fixed"]["values"][0].tolist(), [2, 4])

    def test_ordered_ranges_keep_the_exact_draft_positions_with_owned_outputs(self):
        manifest = self._manifest(("id",), row_count=4)
        dataset = self._dataset(manifest)
        schema = pa.schema([("id", pa.int64())])
        pool = pa.proxy_memory_pool(pa.default_memory_pool())
        observations, events = [], []
        packets = [(0, 2, [[1, 2]]), (2, 4, [[3, 4]])]
        with patch.object(integration, "open_shard_batches",
                          side_effect=self._reader(pool, schema, packets, observations, events)):
            first, second = list(dataset)
        self.assertEqual(events, ["enter", "batch", "batch", "close"])
        self.assertEqual([(a, b) for a, b, _ in observations], [(True, 0), (True, 0)])
        self.assertEqual(pool.bytes_allocated(), 0)
        self.assertEqual((first["start"], first["stop"], second["start"], second["stop"]), (0, 2, 2, 4))
        self.assertEqual(first["previous"].next_position, 0)
        self.assertEqual(first["candidate"].next_position, 2)
        self.assertEqual(second["previous"], first["candidate"])
        self.assertEqual(second["candidate"].next_position, 4)
        self.assertEqual(first["columns"]["id"]["values"].tolist(), [1, 2])
        self.assertEqual(second["columns"]["id"]["values"].tolist(), [3, 4])

    def test_early_close_and_conversion_error_close_without_prefetch(self):
        for invalid in (False, True):
            with self.subTest(invalid=invalid):
                dataset = self._dataset(self._manifest(("id",)))
                typ = pa.string() if invalid else pa.int64()
                schema = pa.schema([("id", typ)])
                first = ["bad"] if invalid else [7]
                packets = [(None, None, [first]), (None, None, [first])]
                pool = pa.proxy_memory_pool(pa.default_memory_pool())
                observations, events = [], []
                with patch.object(integration, "open_shard_batches",
                                  side_effect=self._reader(pool, schema, packets, observations, events)):
                    reader = iter(dataset)
                    try:
                        if invalid:
                            with self.assertRaisesRegex(ValueError, "unsupported Arrow training type"):
                                next(reader)
                        else:
                            draft = next(reader)
                    finally:
                        reader.close()
                self.assertEqual(events, ["enter", "batch", "close"])
                self.assertEqual(observations, [])
                self.assertEqual(pool.bytes_allocated(), 0)
                if not invalid:
                    self.assertEqual(draft["columns"]["id"]["values"].tolist(), [7])


if __name__ == "__main__":
    unittest.main()
