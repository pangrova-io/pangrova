"""Check the live case driver's frozen inputs and SDK boundary without a cloud cluster."""

from contextlib import contextmanager
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from pangrova.dataset import DatasetSourceVersion, MaterializedDatasetManifest


_examples = Path(__file__).resolve().parents[3] / "examples/python"
sys.path.insert(0, str(_examples))
try:
    import multimodal_publish_index as driver
finally:
    sys.path.remove(str(_examples))


class IndexPublicationTest(unittest.TestCase):
    table = "lake.media.release_files"
    dataset = "lake.media.release_samples"
    rows = {
        "a": ("a", "approved caption", "corpus/a", "v1", 9, None, "a"*64, "text/plain"),
        "b": ("b", "", "corpus/b", "v2", 6, '"etag"', "b"*64, "audio/wav"),
    }

    @classmethod
    def records(cls):
        return [dict(zip(driver._SCHEMA, row, strict=True)) for row in cls.rows.values()]

    def test_index_binds_raw_values_not_sql_literals(self):
        with patch.object(driver, "_sql", side_effect=[[], [], [], self.records(), [{"snapshot_id": 8}]]) as sql:
            self.assertEqual(driver.create_index(object(), self.table, self.rows), [{"snapshot_id": 8}])
            insert = sql.call_args_list[1].args
            self.assertIn("CAST(? AS VARCHAR)", insert[1])
            self.assertNotIn("corpus/a", insert[1])
            self.assertEqual(insert[2], self.rows["a"])

    def test_only_exact_canonical_name_and_positive_version_reach_sql(self):
        with patch.object(driver, "_sql") as sql:
            for table, version in ((self.table + "; DROP TABLE t", "42"), (self.table, "042"),
                                   (self.table, str(1 << 63)), ("only.table", "42")):
                with self.assertRaises(ValueError):
                    driver.verify_snapshot(object(), table, version, self.rows)
            sql.assert_not_called()

    def test_snapshot_validation_rejects_duplicate_missing_and_changed_rows(self):
        sample, other = self.records()
        for records in ([sample, sample], [sample], [sample, other | {"media_version": "latest"}]):
            with patch.object(driver, "_sql", return_value=records):
                with self.assertRaises(ValueError):
                    driver.verify_snapshot(object(), self.table, "42", self.rows)

    def test_selection_requires_the_exact_captioned_member_and_shared_shard_schema(self):
        with patch.object(driver, "_sql") as sql:
            self.assertEqual(driver._selected_rows(self.rows, "a"), {"a": self.rows["a"]})
            self.assertEqual(tuple(driver._SCHEMA), driver.COLUMNS)
            for invalid in ("b", "unlisted", "a' OR 1=1"):
                with self.assertRaises(ValueError):
                    driver._selected_rows(self.rows, invalid)
            sql.assert_not_called()

    def test_publication_freezes_exact_source_and_disjoint_consumer_partitions(self):
        client = object()

        @contextmanager
        def factory():
            yield client

        source = DatasetSourceVersion(self.table, "ICEBERG", "42")
        manifest = MaterializedDatasetManifest("lake", "media", "release_samples", 1, "d"*64, "a"*64,
                                               "order-v1", tuple(driver._SCHEMA), 2, 1893456000000, (source,))
        requests = []

        @contextmanager
        def reader(_, request):
            requests.append((request.start, request.stop))
            rows = self.records()[request.start:request.stop]
            batch = SimpleNamespace(num_rows=len(rows), to_pylist=lambda: rows)
            yield [(request.start, request.stop, batch)]

        with (patch.object(driver, "_sql", side_effect=[self.records(), [], []]) as sql,
              patch.object(driver, "get_dataset_version_status", return_value=SimpleNamespace(state="PUBLISHED")),
              patch.object(driver, "get_materialized_dataset_manifest", return_value=manifest),
              patch.object(driver, "iter_dataset_range", side_effect=reader)):
            recorded = driver.publish(factory, self.table, "42", self.dataset, "1", self.rows)
            self.assertEqual(requests, [(0, 1), (1, 2)])
            self.assertIn("FOR VERSION AS OF 42", sql.call_args_list[0].args[1])
            self.assertIn('"read_strategy": "MATERIALIZED"', sql.call_args_list[1].args[1])
            self.assertEqual((recorded["row_count"], recorded["manifest_sha256"]), (2, "d"*64))
            with self.assertRaisesRegex(ValueError, "identity differs"):
                driver._check_published(factory, self.table, "42", self.dataset, "1", self.rows, "e"*64)

    def test_recover_only_existing_published_receipt_by_exact_source_and_full_readback(self):
        @contextmanager
        def factory():
            yield object()

        source = DatasetSourceVersion(self.table, "ICEBERG", "42")
        manifest = MaterializedDatasetManifest("lake", "media", "release_samples", 1, "d"*64, "a"*64,
                                               "order-v1", tuple(driver._SCHEMA), 2, 1893456000000, (source,))
        status = SimpleNamespace(state="PUBLISHED", read_strategy="MATERIALIZED",
                                 source_versions=(source,), columns=tuple(driver._SCHEMA),
                                 manifest_sha256=manifest.manifest_sha256, row_count=2)
        reads = []

        @contextmanager
        def reader(_, request):
            rows = self.records()[request.start:request.stop]
            reads.append((request.start, request.stop))
            yield [(request.start, request.stop, SimpleNamespace(num_rows=len(rows), to_pylist=lambda: rows))]

        with (patch.object(driver, "_sql", return_value=self.records()) as sql,
              patch.object(driver, "get_dataset_version_status", return_value=status) as lookup,
              patch.object(driver, "get_materialized_dataset_manifest", return_value=manifest) as discover,
              patch.object(driver, "iter_dataset_range", side_effect=reader)):
            result = driver.recover(factory, self.table, "42", self.dataset, "1", self.rows)
            self.assertEqual(result, {"dataset": self.dataset, "version": 1, "source": self.table,
                                     "snapshot": "42", "manifest_sha256": "d"*64, "row_count": 2,
                                     "selected_sample": None})
            self.assertEqual(reads, [(0, 1), (1, 2)])
            self.assertEqual([args.args[1] for args in sql.call_args_list],
                             [f"SELECT * FROM {self.table} FOR VERSION AS OF 42"])
            lookup.assert_called_once()
            discover.assert_called_once()

        for different in (
                {"state": "PUBLISHING"}, {"state": "DEFINED"},
                {"source_versions": (DatasetSourceVersion(self.table, "ICEBERG", "43"),)},
                {"columns": (*driver._SCHEMA, "unrelated")}, {"row_count": 3},
                {"manifest_sha256": None}, {"manifest_sha256": "e"*64}):
            with (self.subTest(different=different),
                    patch.object(driver, "_sql", return_value=self.records()) as sql,
                    patch.object(driver, "get_dataset_version_status",
                                 return_value=SimpleNamespace(**(vars(status) | different))),
                    patch.object(driver, "get_materialized_dataset_manifest", return_value=manifest),
                    patch.object(driver, "iter_dataset_range") as ranges):
                with self.assertRaises(ValueError):
                    driver.recover(factory, self.table, "42", self.dataset, "1", self.rows)
                ranges.assert_not_called()
                self.assertTrue(all(call.args[1].startswith("SELECT") for call in sql.call_args_list))
