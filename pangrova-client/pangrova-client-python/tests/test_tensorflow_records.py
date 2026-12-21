"""Verify the offline TensorFlow example's exact Arrow-to-NumPy boundary."""

from dataclasses import replace
import hashlib
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from pangrova.dataset import DatasetRangeRequest, DatasetSourceVersion, MaterializedDatasetManifest

EXAMPLES = Path(__file__).resolve().parents[3] / "examples/python"
sys.path.insert(0, str(EXAMPLES))
try:
    import parquet_dataset_export as parquet
    from tensorflow_records import _stage
finally:
    sys.path.remove(str(EXAMPLES))


class NumericShardTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.file = self.root / "part.parquet"
        manifest = MaterializedDatasetManifest(
            "lake", "training", "pairs", 1, "a" * 64, "b" * 64, "artifact-manifest-order-v1",
            ("id", "score"), 2048, 1900000000000, (DatasetSourceVersion("lake.db.source", "ICEBERG", "2"),))
        self.request = DatasetRangeRequest(manifest, 9, 1036, manifest.columns)

    def write(self, scores):
        table = pa.table({"id": pa.array(range(2**53 + 1, 2**53 + 1028)), "score": scores})
        with pq.ParquetWriter(self.file, table.schema) as writer:
            writer.add_key_value_metadata({parquet.FOOTER_KEY: parquet.range_footer(self.request)})
            writer.write_table(table, row_group_size=128)
        return hashlib.sha256(self.file.read_bytes()).hexdigest()

    def test_preserves_large_ids_and_partial_final_batch(self):
        digest = self.write(pa.array(range(1027), pa.int32()))
        _stage(self.file, digest, self.request, self.root)
        ids = np.load(self.root / "id.npy", allow_pickle=False)
        labels = np.load(self.root / "score.npy", allow_pickle=False)
        self.assertEqual((ids.dtype, labels.dtype), (np.int64, np.int32))
        self.assertEqual(ids.tolist(), list(range(2**53 + 1, 2**53 + 1028)))
        self.assertEqual(labels.tolist(), list(range(1027)))

    def test_rejects_other_bytes_interval_or_manifest(self):
        digest = self.write(pa.array(range(1027), pa.int32()))
        changed = replace(self.request.manifest, manifest_sha256="c" * 64)
        for checksum, request in (("0" * 64, self.request), (digest, replace(self.request, start=10, stop=1037)),
                                  (digest, replace(self.request, manifest=changed))):
            with self.subTest(checksum=checksum, request=request), self.assertRaises(ValueError):
                _stage(self.file, checksum, request, self.root)

    def test_rejects_null_and_widened_labels(self):
        for scores in (pa.array([0] * 1026 + [None], pa.int32()), pa.array(range(1027), pa.int64())):
            with self.subTest(dtype=scores.type), self.assertRaises(ValueError):
                _stage(self.file, self.write(scores), self.request, self.root)
