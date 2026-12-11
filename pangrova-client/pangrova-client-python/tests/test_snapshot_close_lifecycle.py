"""Ordinary snapshot completion lifecycle without the optional Arrow runtime."""

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from pangrova.dataset import DatasetRangeExpired, DatasetSourceVersion, SnapshotDatasetManifest, _check_expiry
from pangrova.dataset_client import open_snapshot_dataset


class SnapshotCloseLifecycleTest(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2030, 1, 1, tzinfo=timezone.utc)
        self.expiry = self.now + timedelta(minutes=1)
        self.manifest = SnapshotDatasetManifest("lake", "training", "samples", 7, "a" * 64, "b" * 64,
            ("id",), int((self.now + timedelta(hours=1)).timestamp() * 1000),
            (DatasetSourceVersion("lake.raw.samples", "iceberg", "3"),))
        self.events = []
        self.observed = []
        self.finished = True
        self.advance_on_close = False

    def _request_json(self, method, path, **kwargs):
        self.events.append(method)
        if method == "POST":
            return 200, {"readId": "original-read", "manifestSha256": self.manifest.manifest_sha256,
                "admissionDeadlineEpochMs": int(self.expiry.timestamp() * 1000), "resultEndpoint": {}}
        self.assertEqual(path, "/v1/training-datasets/reads/original-read")
        self.assertEqual(kwargs["accepted"], (204,))
        if self.advance_on_close:
            self.now = self.expiry
        return 204, {}

    @contextmanager
    def stream(self, client, read_id, endpoint, expiry, deadline):
        self.assertEqual(read_id, "original-read")
        yield SimpleNamespace(schema=SimpleNamespace(names=["id"]),
            terminal_status=SimpleNamespace(state="FINISHED") if self.finished else None)

    def check(self, expiry):
        self.observed.append((expiry, tuple(self.events)))
        _check_expiry(expiry, lambda: self.now)

    def read(self):
        with patch("pangrova.dataset_client._open_dataset_query_stream", self.stream), \
                patch("pangrova.dataset_client._check_expiry", self.check):
            with open_snapshot_dataset(self, self.manifest, timeout=60):
                pass

    def test_successful_eof_checks_original_expiry_after_exact_close(self):
        self.read()
        self.assertEqual(self.events, ["POST", "DELETE"])
        self.assertEqual(self.observed[-1], (self.expiry, ("POST", "DELETE")))

    def test_completed_snapshot_reports_normal_expiry_during_close(self):
        self.advance_on_close = True
        with self.assertRaises(DatasetRangeExpired):
            self.read()
        self.assertEqual(self.events, ["POST", "DELETE"])

    def test_early_exit_preserves_ordinary_close_without_claiming_completion(self):
        self.finished = False
        self.advance_on_close = True
        self.read()
        self.assertEqual(self.events, ["POST", "DELETE"])
        self.assertEqual(len(self.observed), 1)


if __name__ == "__main__":
    unittest.main()
