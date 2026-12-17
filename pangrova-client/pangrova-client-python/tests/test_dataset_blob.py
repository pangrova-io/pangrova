"""Public retained Blob reads on the actual SDK HTTP transport."""
from datetime import datetime, timedelta, timezone
import unittest

from pangrova import Client, ProtocolError
from pangrova.dataset import DatasetSourceVersion, SnapshotDatasetManifest
from pangrova.dataset_blob import read_dataset_blob_window
from pangrova.dataset_client import get_snapshot_dataset_manifest
from test_client import CoordinatorFixture, coordinator


class DatasetBlobTest(unittest.TestCase):
    manifest = "a" * 64
    source = "b" * 64

    def snapshot(self):
        expiry = datetime.now(timezone.utc) + timedelta(minutes=1)
        return SnapshotDatasetManifest(
            "lake", "training", "samples", 7, self.manifest, "c" * 64, ("payload",),
            int(expiry.timestamp() * 1000), (DatasetSourceVersion("lake.raw.samples", "LANCE", "3"),),
        )

    def response(self, null, size, payload):
        return {"manifestSha256": self.manifest, "sourceManifestSha256": self.source,
                "isNull": null, "sizeBytes": size, "dataBase64": payload}

    def test_authenticated_exact_public_window_and_binary_result(self):
        fixture = CoordinatorFixture()
        advertised = {
            "catalog": "lake", "schema": "training", "name": "samples", "version": 7,
            "state": "PUBLISHED", "generation": None, "manifestSha256": self.manifest,
            "schemaSha256": "c" * 64, "columns": ["payload"], "splitRowCounts": None,
            "orderVersion": None, "epoch": None,
            "retentionUntilEpochMs": self.snapshot().retention_until_epoch_ms,
            "jobId": None, "readStrategy": "SNAPSHOT", "readCapability": "SNAPSHOT_SQL",
            "sourceVersions": [{"sourceId": "lake.raw.samples", "format": "LANCE", "snapshot": "3"}],
            "physicalRead": {"contractVersion": "source-occurrence-locator-v1",
                             "planSha256": None, "maxPageRows": 8},
        }
        fixture.override = lambda method, path, body: (
            200, advertised if method == "GET" else self.response(False, 3, "CxY="))
        with coordinator(fixture) as url, Client(url, token="fixture", allow_insecure=True) as client:
            snapshot = get_snapshot_dataset_manifest(client, "lake", "training", "samples", 7)
            self.assertIsNotNone(snapshot.physical_read)
            result = read_dataset_blob_window(client, snapshot, "payload", 9, offset=1, length=2, timeout=8)
        self.assertEqual(result.source_manifest_sha256, self.source)
        self.assertEqual(result.data, bytes([11, 22]))
        self.assertEqual(result.size_bytes, 3)
        self.assertEqual(len(fixture.requests), 2)
        self.assertEqual(fixture.requests[0][:2], ("GET", "/v1/training-datasets/lake/training/samples/versions/7"))
        method, path, headers, body = fixture.requests[1]
        self.assertEqual((method, path), (
            "POST", "/v1/training-datasets/lake/training/samples/versions/7/blob-window"))
        self.assertEqual(headers["Authorization"], "Bearer fixture")
        self.assertEqual(body, {"manifestSha256": self.manifest, "column": "payload",
                                "rowId": 9, "offset": 1, "length": 2})

    def test_distinguishes_null_and_empty(self):
        fixture = CoordinatorFixture()
        values = iter((self.response(True, None, None), self.response(False, 0, "")))
        fixture.override = lambda method, path, body: (200, next(values))
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            null = read_dataset_blob_window(client, self.snapshot(), "payload", 9, offset=0, length=0)
            empty = read_dataset_blob_window(client, self.snapshot(), "payload", 9, offset=0, length=0)
        self.assertIsNone(null.data)
        self.assertIsNone(null.size_bytes)
        self.assertEqual(empty.data, b"")
        self.assertEqual(empty.size_bytes, 0)

    def test_limits_response_before_decoding(self):
        fixture = CoordinatorFixture()
        fixture.override = lambda method, path, body: (200, self.response(False, 4096, "YQ==" * 1024))
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            with self.assertRaisesRegex(ProtocolError, "byte limit"):
                read_dataset_blob_window(client, self.snapshot(), "payload", 9, offset=0, length=1)
        self.assertEqual(len(fixture.requests), 1)
