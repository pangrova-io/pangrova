"""Local independent oracle tests, not a deployed Arrow or PyTorch acceptance run."""

import argparse
import hashlib
import json
import os
import pickle
from pathlib import Path
import struct
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from consumer import rss_bytes, RowOracle, OrdinalOracle, fixture_bounds, ranges_for, snapshot_token
from live import require_lineage, verify_deployment
from pangrova.dataset import DatasetRangeRequest, DatasetSourceVersion, MaterializedDatasetManifest


class ConsumerOracleTest(unittest.TestCase):
    def test_peak_rss_converts_host_units_exactly_once(self):
        with patch("consumer.resource.getrusage", return_value=SimpleNamespace(ru_maxrss=32768)):
            with patch("consumer.sys.platform", "darwin"):
                self.assertEqual(rss_bytes(), 32768)
            with patch("consumer.sys.platform", "linux"):
                self.assertEqual(rss_bytes(), 32768 * 1024)

    def test_exact_ordered_rows_and_independent_digest(self):
        oracle = RowOracle(5, 3, ordered=True)
        for number in range(5):
            oracle.add(number, number % 4096, "ppp")
        expected = hashlib.sha256(b"".join(struct.pack(">qq", i, i) + b"ppp" for i in range(5))).hexdigest()
        self.assertEqual(oracle.finish(), expected)

    def test_unordered_materialized_rows_cover_each_id_once(self):
        oracle = RowOracle(5, 2, ordered=False)
        order = (3, 0, 4, 2, 1)
        for number in order:
            oracle.add(number, number, "pp")
        expected = hashlib.sha256(b"".join(struct.pack(">qq", i, i) + b"pp" for i in order)).hexdigest()
        self.assertEqual(oracle.finish(), expected)
        duplicate = RowOracle(3, 1, ordered=False)
        duplicate.add(1, 1, "p")
        with self.assertRaisesRegex(AssertionError, "repeated"):
            duplicate.add(1, 1, "p")

    def test_rejects_wrong_payload_numeric_type_order_and_missing_rows(self):
        for row in ((True, 1, "pp"), (0, False, "pp"), (0, 0, "p"),
                    (0, 1, "pp"), (1, 1, "pp"), (5, 5, "pp")):
            with self.subTest(row=row), self.assertRaises(AssertionError):
                RowOracle(5, 2, ordered=True).add(*row)
        with self.assertRaisesRegex(AssertionError, "ended before"):
            RowOracle(5, 2, ordered=False).finish()

    def test_ordinal_projection_digests_ignore_worker_interleaving_not_order(self):
        ranges = ranges_for(7, 3)
        self.assertEqual(ranges, ((0, 2), (2, 4), (4, 7)))
        ids = (5, 2, 6, 4, 1, 0, 3)
        ordered = OrdinalOracle(ranges)
        for ordinal, row_id in enumerate(ids):
            ordered.add(ordinal, row_id, row_id)
        expected = tuple(hashlib.sha256(b"".join(
            struct.pack(">qqq", ordinal, ids[ordinal], ids[ordinal])
            for ordinal in range(start, stop))).hexdigest() for start, stop in ranges)
        self.assertEqual(ordered.finish(), expected)
        external = OrdinalOracle(ranges)
        for start, stop in ((4, 6), (0, 2), (2, 3), (6, 7), (3, 4)):
            external.require_one_range(start, stop)
            for ordinal in range(start, stop):
                external.add(ordinal, ids[ordinal], ids[ordinal])
        self.assertEqual(external.finish(), expected)
        wrong_projection = OrdinalOracle(ranges)
        for ordinal, row_id in enumerate(reversed(ids)):
            wrong_projection.add(ordinal, row_id, row_id)
        self.assertNotEqual(wrong_projection.finish(), expected)

    def test_ordinal_overlap_skip_repetition_and_partial_receipt_fail(self):
        oracle = OrdinalOracle(((0, 3), (3, 6)))
        for start, stop in ((0, 4), (1, 3), (True, 3), (3, 7), (2, 2)):
            with self.subTest(start=start, stop=stop), self.assertRaises(AssertionError):
                oracle.require_one_range(start, stop)
        oracle.add(0, 0, 0)
        with self.assertRaisesRegex(AssertionError, "repeated"):
            oracle.add(0, 0, 0)
        with self.assertRaisesRegex(AssertionError, "finish"):
            oracle.finish()
        for malformed in (((0, 4), (3, 5)), ((0, 2), (3, 5)), ((1, 3),), ((0, 0),)):
            with self.subTest(ranges=malformed), self.assertRaises(AssertionError):
                OrdinalOracle(malformed)

    def test_scale_fixture_has_explicit_bounded_work(self):
        fixture_bounds(1_000_000, 1024, 2)
        for args in ((999_999, 1024, 2), (1_000_000, 1, 2), (2**24+1, 1024, 2),
                     (1_000_000, 4097, 2), (1_000_000, 1024, 1), (1_000_000, 1024, 9)):
            with self.subTest(args=args), self.assertRaises(AssertionError):
                fixture_bounds(*args)
        self.assertEqual(snapshot_token("9007199254740993"), "9007199254740993")
        for value in ("0", "01", "1;SELECT", str(2**63), "1.5"):
            with self.assertRaises(argparse.ArgumentTypeError):
                snapshot_token(value)

    def test_spawn_payload_is_only_immutable_dataset_requests(self):
        # Actual SDK dataclasses carried into external spawn workers are
        # serializable without a Client, ticket, transport or connection.
        manifest = MaterializedDatasetManifest("lake", "acceptance", "fixture", 1, "a" * 64, "b" * 64,
            "artifact-manifest-order-v1", ("id", "feature", "payload"), 10, 2_000_000_000_000,
            (DatasetSourceVersion("lake.raw.fixture", "ICEBERG", "1"),))
        requests = tuple(DatasetRangeRequest(manifest, start, stop, ("id", "feature"))
                         for start, stop in ranges_for(10, 3))
        restored = pickle.loads(pickle.dumps(requests))
        self.assertEqual(restored, requests)
        self.assertEqual([(request.start, request.stop) for request in restored], [(0, 3), (3, 6), (6, 10)])

    def test_same_revision_and_exact_lineage_are_not_optional_for_live_gate(self):
        source, token = "lake.acceptance.fixture", "9007199254740993"
        require_lineage(SimpleNamespace(source_versions=(DatasetSourceVersion(source, "ICEBERG", token),)), source, token)
        for versions in (None, (), (DatasetSourceVersion(source, "ICEBERG", "7"),),
                         (DatasetSourceVersion(source, "LANCE", token),)):
            with self.assertRaises(AssertionError):
                require_lineage(SimpleNamespace(source_versions=versions), source, token)
        revision, url = "a" * 40, "https://coordinator.example.test"
        evidence = {"gitRevision": revision, "coordinator": url, "imageDigest": "sha256:" + "b" * 64,
                    "workers": [{"id": "role-1", "endpoint": "worker1:5001"},
                                {"id": "role-2", "endpoint": "worker2:5001"}]}
        with tempfile.TemporaryDirectory() as temp, patch.dict(os.environ, {
                "PANGROVA_ACCEPTANCE_REVISION": revision, "PANGROVA_URL": url}):
            path = Path(temp) / "deployment.json"
            path.write_text(json.dumps(evidence))
            verified = verify_deployment(path)
            self.assertEqual(verified.worker_ids, {"role-1", "role-2"})
            self.assertEqual(verified.image_digest, evidence["imageDigest"])
            evidence["workers"][1]["endpoint"] = evidence["workers"][0]["endpoint"]
            path.write_text(json.dumps(evidence))
            with self.assertRaises(AssertionError):
                verify_deployment(path)


if __name__ == "__main__":
    unittest.main()
