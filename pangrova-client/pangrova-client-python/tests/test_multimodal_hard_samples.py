"""Independent SQL semantics fixture; this is not a deployed Native acceptance run."""

from contextlib import contextmanager
import importlib.util
from pathlib import Path
import sqlite3
import sys
import unittest
from unittest.mock import patch
from uuid import UUID

from pangrova.dataset import DatasetSourceVersion, SnapshotDatasetManifest
from pangrova.dataset_external_media import ExternalMediaManifest, ExternalMediaMember


class _Batch:
    def __init__(self, rows):
        self.rows = rows

    def to_pylist(self):
        return [dict(row) for row in self.rows]


class _Query:
    def __init__(self, rows):
        self.rows = rows

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    @contextmanager
    def batches(self):
        yield iter((_Batch(self.rows),))


class _SqlOracle:
    def __init__(self, columns):
        self.db = sqlite3.connect(":memory:")
        self.db.row_factory = sqlite3.Row
        self.db.execute("CREATE TABLE feedback (" + ",".join(columns) + ")")
        self.requests = {}

    @staticmethod
    def _local_table(sql):
        return sql.replace('"lake"."training"."feedback"', "feedback")

    def execute_update(self, sql, parameters, *, idempotency_key):
        request = (sql, parameters)
        prior = self.requests.get(idempotency_key)
        if prior is not None:
            if prior != request:
                raise ValueError("exact retry conflict")
            return 0
        self.requests[idempotency_key] = request
        return self.db.execute(self._local_table(sql), parameters).rowcount

    def submit(self, sql, parameters):
        return _Query(self.db.execute(self._local_table(sql), parameters).fetchall())


class MultimodalHardSamplesTest(unittest.TestCase):
    def test_feedback_version_replay_conflict_and_hard_sample_selection(self):
        root = Path(__file__).resolve().parents[3]
        spec = importlib.util.spec_from_file_location(
            "hard_sample_oracle_example", root / "examples/python/multimodal_hard_samples.py")
        module = importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules, {spec.name: module}):
            spec.loader.exec_module(module)
            self.verify(module)

    def verify(self, module):
        release = SnapshotDatasetManifest("lake", "training", "samples", 7, "a" * 64, "b" * 64,
                                          ("id",), 2_051_222_400_000,
                                          (DatasetSourceVersion("lake.raw.samples", "ICEBERG", "3"),))
        cam = ExternalMediaMember("cam", 64, 36, "c" * 64)
        manifest = ExternalMediaManifest(release, "d" * 64, (cam,))

        evaluator, policy = "e" * 64, "f" * 64
        event = UUID("a084e340-dca6-41d6-b9ef-75e42d02bab2")
        request = module.ExternalFeedback(event, cam.member_id, evaluator, policy, 700_000, True)
        oracle = _SqlOracle(module._COLUMNS)
        table = "lake.training.feedback"
        with patch.object(module, "discover_external_media", return_value=manifest) as discover:
            self.assertEqual(module.record_feedback(oracle, manifest, table, request), 1)
            self.assertEqual(module.record_feedback(oracle, manifest, table, request), 0)
            collision = module.ExternalFeedback(event, cam.member_id, evaluator, policy, 900_000, True)
            with self.assertRaisesRegex(ValueError, "exact retry conflict"):
                module.record_feedback(oracle, manifest, table, collision)
            foreign = module.ExternalFeedback(event, "unknown", evaluator, policy, 200_000, True)
            with self.assertRaisesRegex(ValueError, "outside"):
                module.record_feedback(oracle, manifest, table, foreign)
            scanned = module.select_hard_samples(oracle, manifest, table, evaluator_sha256=evaluator,
                                                 policy_sha256=policy, minimum_ppm=500_000)
            self.assertEqual(scanned, (("cam", 700_000),))
            hidden = module.select_hard_samples(oracle, manifest, table, evaluator_sha256=evaluator,
                                                policy_sha256="0" * 64)
            self.assertEqual(hidden, ())
            self.assertGreaterEqual(discover.call_count, 8)
            oracle.db.execute("UPDATE feedback SET member_id = NULL, object_sha256 = NULL")
            with self.assertRaisesRegex(ValueError, "authorized release"):
                module.select_hard_samples(oracle, manifest, table, evaluator_sha256=evaluator,
                                           policy_sha256=policy)
        oracle.db.close()
