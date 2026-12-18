"""Public retained Blob reads on the actual SDK HTTP transport."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import unittest
from unittest.mock import patch

from pangrova import Client, PangrovaError, ProtocolError
from pangrova.dataset import DatasetSourceVersion, SnapshotDatasetManifest
from pangrova.dataset_blob import (DatasetBlobCell, _decode_flight, read_dataset_blob_window,
                                   read_dataset_blob_window_flight)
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

    def test_invalid_flight_receipt_closes_original_read_without_rest_fallback(self):
        fixture = CoordinatorFixture()
        snapshot = self.snapshot()
        fixture.override = lambda method, path, body: (
            (204, None) if method == "DELETE" else
            (200, {"readId": "fixture-blob", "manifestSha256": self.source}))
        with coordinator(fixture) as url, Client(url, token="fixture", allow_insecure=True) as client:
            with self.assertRaisesRegex(ProtocolError, "immutable manifest"):
                read_dataset_blob_window_flight(client, snapshot, "payload", 9, offset=0, length=1)
        self.assertEqual([(method, path) for method, path, _, _ in fixture.requests], [
            ("POST", "/v1/training-datasets/lake/training/samples/versions/7/blob-flight"),
            ("DELETE", "/v1/training-datasets/reads/fixture-blob"),
        ])

    def test_binary_decoder_checks_exact_window_and_distinguishes_null_from_empty(self):
        digest, source = bytes.fromhex(self.manifest), bytes.fromhex(self.source)
        self.assertIsNone(_decode_flight(digest, source, None, None, self.manifest, 0, 0).data)
        self.assertEqual(_decode_flight(digest, source, 0, b"", self.manifest, 0, 0).data, b"")
        for facts in ((source, source, 1, b"x"), (digest, b"", 1, b"x"),
                      (digest, source, None, None), (digest, source, 0, b"x"),
                      (digest, source, 1, b"xy")):
            with self.subTest(facts=facts), self.assertRaisesRegex(ProtocolError, "admitted window"):
                _decode_flight(*facts, self.manifest, 0, 1)

    def test_original_flight_read_is_released_before_detached_result_is_returned(self):
        fixture = CoordinatorFixture()
        snapshot = self.snapshot()
        endpoint = {"host": "worker.local", "port": 1234, "ticket": "original-ticket", "protocol": "grpc+tls"}
        fixture.override = lambda method, path, body: (
            (204, None) if method == "DELETE" else
            (200, {"readId": "fixture-blob", "manifestSha256": self.manifest, "resultEndpoint": endpoint,
                   "admissionDeadlineEpochMs": snapshot.retention_until_epoch_ms - 1000}))
        marker = object()
        expected = DatasetBlobCell(self.source, 3, b"xy")

        @contextmanager
        def open_original(client, read_id, receipt_endpoint, expires, deadline):
            self.assertEqual((read_id, receipt_endpoint), ("fixture-blob", endpoint))
            self.assertLess(expires, snapshot.retention_until)
            yield marker
            self.assertEqual(len(fixture.requests), 1)

        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client, \
                patch("pangrova.dataset_blob._open_dataset_query_stream", open_original), \
                patch("pangrova.dataset_blob._consume_flight_window", return_value=expected) as consume:
            result = read_dataset_blob_window_flight(client, snapshot, "payload", 9, offset=1, length=2, timeout=8)
        self.assertEqual(result, expected)
        consume.assert_called_once_with(marker, self.manifest, 1, 2)
        self.assertEqual([method for method, _, _, _ in fixture.requests], ["POST", "DELETE"])

    def test_real_flight_window_validates_schema_cardinality_terminal_and_close(self):
        try:
            import pyarrow as pa
            import pyarrow.flight as flight
        except ImportError:
            self.skipTest("requires PyArrow Flight")

        canonical = pa.schema([
            pa.field("manifest_sha256", pa.binary(), nullable=False),
            pa.field("source_manifest_sha256", pa.binary(), nullable=False),
            pa.field("size_bytes", pa.int64()), pa.field("data", pa.binary()),
        ])
        cases = (
            ("binary", canonical, 1, 3, b"xy", "FINISHED", 204, None),
            ("null", canonical, 1, None, None, "FINISHED", 204, None),
            ("empty", canonical, 1, 0, b"", "FINISHED", 204, None),
            ("bad-schema", canonical.set(0, canonical.field(0).with_nullable(True)),
             1, 3, b"xy", "FINISHED", 204, "binary schema"),
            ("too-many", canonical, 2, 3, b"xy", "FINISHED", 204, "exactly one"),
            ("failed", canonical, 1, 3, b"xy", "FAILED", 204, "FAILED"),
            ("failed-close", canonical, 1, 3, b"xy", "FINISHED", 503, "read close failed"),
        )
        for name, schema, count, size, payload, state, close_status, error in cases:
            with self.subTest(name=name):
                snapshot = self.snapshot()
                fixture = CoordinatorFixture()
                row = [bytes.fromhex(self.manifest), bytes.fromhex(self.source), size, payload]
                arrays = [pa.array([value] * count, type=field.type) for value, field in zip(row, schema)]
                table = pa.Table.from_arrays(arrays, schema=schema)

                class WindowFlight(flight.FlightServerBase):
                    def do_get(self, context, ticket):
                        if ticket.ticket != b"original-window":
                            raise ValueError("expected original ticket")
                        return flight.RecordBatchStream(table)

                server = WindowFlight("grpc://127.0.0.1:0")
                endpoint = {"host": "127.0.0.1", "port": server.port, "ticket": "original-window",
                            "protocol": "grpc"}

                def respond(method, path, body):
                    if method == "POST":
                        return 200, {"readId": "fixture-blob", "manifestSha256": self.manifest,
                                     "admissionDeadlineEpochMs": snapshot.retention_until_epoch_ms - 1000,
                                     "resultEndpoint": endpoint}
                    if method == "DELETE":
                        return close_status, None if close_status == 204 else {"message": "read close failed"}
                    return 200, {"query_id": "fixture-blob", "state": state, "drained": True, "version": 1,
                                 "result_disposition": "STREAM" if state == "FINISHED" else "NONE",
                                 **({"result_endpoint": endpoint} if state == "FINISHED" else {})}

                fixture.override = respond
                try:
                    with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                        def read():
                            return read_dataset_blob_window_flight(
                                client, snapshot, "payload", 9, offset=0, length=len(payload or b""))

                        if error:
                            with self.assertRaisesRegex(PangrovaError, error):
                                read()
                        else:
                            result = read()
                            self.assertEqual((result.source_manifest_sha256, result.size_bytes, result.data),
                                             (self.source, size, payload))
                finally:
                    server.shutdown()
                self.assertEqual(fixture.requests[0][:2], (
                    "POST", "/v1/training-datasets/lake/training/samples/versions/7/blob-flight"))
                self.assertEqual(fixture.requests[-1][:2], ("DELETE", "/v1/training-datasets/reads/fixture-blob"))
                self.assertEqual([method for method, _, _, _ in fixture.requests].count("POST"), 1)
