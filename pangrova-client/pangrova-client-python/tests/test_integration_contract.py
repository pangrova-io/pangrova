import pickle
import unittest
from dataclasses import replace

from pangrova.dataset import (DatasetPhysicalRead, DatasetSourceVersion, MaterializedDatasetManifest,
                              SnapshotDatasetManifest)
from pangrova.integrations._input import InputSelection, InputShard, ReadBudget


class IntegrationContractTest(unittest.TestCase):
    def setUp(self):
        base = dict(catalog="lake", schema="ml", name="training", version=9007199254740993,
                    manifest_sha256="a" * 64, schema_sha256="b" * 64, columns=("id", "vector"),
                    retention_until_epoch_ms=2000000000000,
                    source_versions=(DatasetSourceVersion("lake.ml.table", "ICEBERG", "9007199254740993"),))
        self.materialized = MaterializedDatasetManifest(**base, order_version="v1", row_count=10)
        self.snapshot = SnapshotDatasetManifest(**base)
        self.budget = ReadBudget(100, 4096, 10, 2, 10)

    def select(self, **kwargs):
        fields = dict(manifest=self.materialized, mode="MATERIALIZED", projection=("id",),
                      budget=self.budget, start=0, stop=10)
        fields.update(kwargs)
        return InputSelection(**fields)

    def test_stable_exact_identity_and_no_loss_of_large_integer_source(self):
        selected = self.select()
        reloaded = pickle.loads(pickle.dumps(selected))
        self.assertEqual(selected.selection_digest, reloaded.selection_digest)
        self.assertNotEqual(selected.selection_digest,
                            self.select(manifest=replace(self.materialized, version=9007199254740992)).selection_digest)
        self.assertNotEqual(selected.selection_digest, self.select(projection=("vector",)).selection_digest)
        self.assertNotEqual(selected.selection_digest,
                            self.select(manifest=replace(self.materialized, source_versions=(
                                DatasetSourceVersion("lake.ml.table", "ICEBERG", "9007199254740992"),
                            ))).selection_digest)
        self.assertEqual(selected.selection_digest,
                         self.select(budget=replace(self.budget, max_bytes=8192)).selection_digest)

    def test_disjoint_constant_space_shards_and_empty(self):
        selected = self.select()
        shards = [selected.shard(i, 3) for i in range(3)]
        self.assertEqual([(s.request.start, s.request.stop) for s in shards], [(0, 4), (4, 7), (7, 10)])
        self.assertEqual(shards[0].shard_id, pickle.loads(pickle.dumps(shards[0])).shard_id)
        self.assertEqual(len({s.shard_id for s in shards}), 3)
        self.assertIsNone(selected.shard(10, 11))
        empty = self.select(manifest=replace(self.materialized, row_count=0), stop=0)
        self.assertIsNone(empty.shard(0, 1))
        with self.assertRaises(ValueError):
            InputShard(selected, 0, 3, shards[1].request)

    def test_unqualified_modes_and_no_fake_snapshot_ordinals(self):
        with self.assertRaises(ValueError):
            self.select(manifest=self.snapshot)
        with self.assertRaises(ValueError):
            self.select(manifest=self.snapshot, mode="SNAPSHOT")
        with self.assertRaises(ValueError):
            self.select(manifest=self.snapshot, mode="SNAPSHOT", start=None, stop=None)
        snapshot = self.select(manifest=self.snapshot, mode="SNAPSHOT", start=None, stop=None,
                               projection=self.snapshot.columns)
        self.assertIs(snapshot.shard(0, 1).original, self.snapshot)
        with self.assertRaises(ValueError):
            snapshot.shard(0, 2)
        with self.assertRaises(ValueError):
            self.select(manifest=self.snapshot, mode="PHYSICAL", start=None, stop=None,
                        projection=self.snapshot.columns)
        physical = self.select(manifest=replace(self.snapshot, physical_read=DatasetPhysicalRead(
            "source-occurrence-locator-v1", "f" * 64, 4096)), mode="PHYSICAL", start=None, stop=None,
            projection=self.snapshot.columns)
        with self.assertRaises(ValueError):
            physical.shard(0, 1)
        self.assertNotEqual(snapshot.selection_digest, physical.selection_digest)

    def test_bad_budgets_and_projection_fail_closed(self):
        for values in ((True, 1, 1, 1, 1), (1, 0, 1, 1, 1), (1, 1, 1, 1, float("inf")),
                       (1, 1, 1, 4097, 1)):
            with self.assertRaises(ValueError):
                ReadBudget(*values)
        with self.assertRaises(ValueError):
            self.select(projection=("id", "id"))
        with self.assertRaises(ValueError):
            self.select(start=0, stop=11)

    def test_public_export_surface_is_clean_and_framework_free(self):
        import os
        import subprocess
        import sys
        from pangrova import integrations
        self.assertEqual(len(integrations.__all__), len(set(integrations.__all__)))
        self.assertTrue(all(name.isidentifier() and not name.startswith("_") for name in integrations.__all__))
        self.assertTrue(all(hasattr(integrations, name) for name in integrations.__all__))
        script = (
            "import sys\n"
            "import pangrova\n"
            "import pangrova.integrations\n"
            "import pangrova.integrations.cache\n"
            "forbidden = {'torch', 'ray', 'daft', 'pyarrow', 'numpy'}\n"
            "assert not forbidden.intersection(sys.modules), sorted(forbidden.intersection(sys.modules))\n"
        )
        result = subprocess.run([sys.executable, "-c", script], capture_output=True,
                                text=True, check=False, env=os.environ.copy())
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
