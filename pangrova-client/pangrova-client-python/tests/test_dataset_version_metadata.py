"""Actual HTTPS Dataset version metadata contract, independent of Arrow."""

from dataclasses import FrozenInstanceError, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
import unittest
from unittest.mock import patch

from pangrova import Client, ProtocolError, RequestError
from pangrova.dataset import DatasetRangeExpired, DatasetRangeRequest, DatasetSourceVersion
from pangrova.dataset_client import (
    DatasetPage,
    get_dataset_version_status, get_materialized_dataset_manifest, get_snapshot_dataset_manifest, next_dataset_page,
)
from test_client import CoordinatorFixture, coordinator


def _version():
    return {
        "catalog": "lake", "schema": "training", "name": "samples", "version": 7,
        "state": "PUBLISHING", "generation": None, "manifestSha256": None,
        "schemaSha256": "a" * 64, "columns": ["id"], "splitRowCounts": None,
        "orderVersion": None, "epoch": None, "retentionUntilEpochMs": 1893456000000,
        "jobId": None, "readStrategy": "SNAPSHOT", "readCapability": "SNAPSHOT_SQL",
        "sourceVersions": [
            {"sourceId": "lake.raw.a", "format": "ICEBERG", "snapshot": "9007199254740993"},
            {"sourceId": "lance_schema.db.records", "format": "LANCE", "snapshot": "1"},
        ],
    }


class DatasetVersionMetadataTest(unittest.TestCase):
    def setUp(self):
        tls = Path(__file__).resolve().parents[3] / (
            "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls")
        self.cert = str(tls / "localhost-cert.pem")
        self.key = str(tls / "localhost-key.pem")

    def _fixture(self, payload, code=200):
        fixture = CoordinatorFixture()

        def response(method, path, body):
            self.assertEqual(method, "GET")
            self.assertEqual(path, "/v1/training-datasets/lake/training/samples/versions/7")
            self.assertIsNone(body)
            return code, payload

        fixture.override = response
        return fixture

    def _status(self, payload, code=200):
        fixture = self._fixture(payload, code)
        with coordinator(fixture, (self.cert, self.key)) as url:
            with Client(url, token="metadata-fixture-token", ca_file=self.cert) as client:
                return get_dataset_version_status(client, "lake", "training", "samples", 7)

    def test_exact_immutable_lineage_without_fabricated_read_admission(self):
        payload = _version()
        fixture = self._fixture(payload)
        with coordinator(fixture, (self.cert, self.key)) as url:
            with Client(url, token="metadata-fixture-token", ca_file=self.cert) as client:
                status = get_dataset_version_status(client, "lake", "training", "samples", 7)
                self.assertEqual(status.source_versions, (
                    DatasetSourceVersion("lake.raw.a", "ICEBERG", "9007199254740993"),
                    DatasetSourceVersion("lance_schema.db.records", "LANCE", "1"),
                ))
                self.assertEqual(status.state, "PUBLISHING")
                self.assertIsNone(status.manifest_sha256)
                self.assertEqual(status.retention_until, datetime(2030, 1, 1, tzinfo=timezone.utc))
                with self.assertRaises(FrozenInstanceError):
                    status.source_versions[0].snapshot = "2"
                copied = list(status.source_versions)
                derived = replace(status, source_versions=copied)
                copied.clear()
                self.assertEqual(derived.source_versions, status.source_versions)
                with self.assertRaises(ValueError):
                    replace(status, source_versions=(status.source_versions[0], status.source_versions[0]))
                with self.assertRaisesRegex(ProtocolError, "not published"):
                    get_snapshot_dataset_manifest(client, "lake", "training", "samples", 7)
        self.assertEqual(len(fixture.requests), 2)
        self.assertTrue(all(request[2]["Authorization"] == "Bearer metadata-fixture-token"
                            for request in fixture.requests))

    def test_published_singleton_exposes_existing_physical_read_descriptor(self):
        payload = _version()
        payload.update(
            state="PUBLISHED", manifestSha256="b" * 64, sourceVersions=payload["sourceVersions"][1:],
            physicalRead={"contractVersion": "source-occurrence-locator-v1",
                          "planSha256": "c" * 64, "maxPageRows": 64},
        )
        with coordinator(self._fixture(payload), (self.cert, self.key)) as url:
            with Client(url, token="metadata-fixture-token", ca_file=self.cert) as client:
                manifest = get_snapshot_dataset_manifest(client, "lake", "training", "samples", 7)
                self.assertEqual(manifest.source_versions, (
                    DatasetSourceVersion("lance_schema.db.records", "LANCE", "1"),))
                self.assertEqual(manifest.physical_read.plan_sha256, "c" * 64)

    def test_missing_lineage_cannot_be_treated_as_successful_current_metadata(self):
        payload = _version()
        payload.pop("sourceVersions")
        with self.assertRaises(ProtocolError):
            self._status(payload)

    def test_materialized_and_retired_metadata_preserve_enrolled_lineage(self):
        payload = _version()
        payload.update(state="PUBLISHED", generation="generation", manifestSha256="b" * 64,
                       splitRowCounts={"all": 3}, orderVersion="artifact-manifest-order-v1",
                       epoch=0, jobId="job", readStrategy="MATERIALIZED", readCapability="MATERIALIZED_RANGE",
                       sourceVersions=payload["sourceVersions"][:1])
        fixture = self._fixture(payload)
        with coordinator(fixture, (self.cert, self.key)) as url:
            with Client(url, token="metadata-fixture-token", ca_file=self.cert) as client:
                status = get_dataset_version_status(client, "lake", "training", "samples", 7)
                self.assertEqual(status.source_versions, (
                    DatasetSourceVersion("lake.raw.a", "ICEBERG", "9007199254740993"),))
                manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
                self.assertEqual(manifest.row_count, 3)
                self.assertEqual(manifest.manifest_sha256, "b" * 64)
                payload["state"] = "RETIRED"
                retired = get_dataset_version_status(client, "lake", "training", "samples", 7)
                self.assertEqual(retired.state, "RETIRED")
                self.assertEqual(retired.source_versions, status.source_versions)

    def test_public_page_deadline_also_bounds_exact_local_page_conversion(self):
        start = 9007199254740993
        stop = start + 5
        expires = datetime.now(timezone.utc) + timedelta(minutes=5)
        payload = _version()
        payload.update(state="PUBLISHED", generation="generation", manifestSha256="b" * 64,
                       splitRowCounts={"all": stop}, orderVersion="artifact-manifest-order-v1",
                       epoch=0, jobId="job", readStrategy="MATERIALIZED", readCapability="MATERIALIZED_RANGE",
                       retentionUntilEpochMs=int(expires.timestamp() * 1000))
        fixture = CoordinatorFixture()

        def respond(method, path, body):
            if method == "GET":
                self.assertEqual(path, "/v1/training-datasets/lake/training/samples/versions/7")
                return 200, payload
            self.assertEqual((method, path), ("POST", "/v1/training-datasets/next-page"))
            self.assertEqual((body.get("start"), body.get("stop")), (start, stop))
            return 200, {"range": body, "pageStop": start + 2, "fullObjectBytes": 4096, "objectCount": 1}

        fixture.override = respond
        now = 10.0
        converted = []

        def finish_page(*args):
            nonlocal now
            page = DatasetPage(*args)
            converted.append(page)
            # Advance only at the actual constructor boundary; the HTTP and exact wire validation succeed.
            now += 2.0
            return page

        with coordinator(fixture, (self.cert, self.key)) as url:
            with Client(url, token="metadata-fixture-token", ca_file=self.cert) as client:
                manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
                request = DatasetRangeRequest(manifest, start, stop, ("id",))
                with patch("pangrova.dataset_client.monotonic", lambda: now), patch(
                        "pangrova.dataset_client.DatasetPage", side_effect=finish_page):
                    with self.assertRaisesRegex(TimeoutError, "Dataset operation deadline exceeded"):
                        next_dataset_page(client, request, timeout=1.0)
                    unbounded = next_dataset_page(client, request)
        expected = DatasetPage(replace(request, stop=start + 2), 4096, 1)
        self.assertEqual(converted, [expected, expected])
        self.assertEqual(unbounded, expected)
        self.assertEqual([request[0] for request in fixture.requests], ["GET", "POST", "POST"])

    def test_public_materialized_vector_keeps_the_same_immutable_range_lineage(self):
        payload = _version()
        payload.update(state="PUBLISHED", generation="generation", manifestSha256="b" * 64,
                       splitRowCounts={"all": 3}, orderVersion="artifact-manifest-order-v1",
                       epoch=0, jobId="job", readStrategy="MATERIALIZED",
                       readCapability="MATERIALIZED_RANGE")
        fixture = self._fixture(payload)
        with coordinator(fixture, (self.cert, self.key)) as url:
            with Client(url, token="metadata-fixture-token", ca_file=self.cert) as client:
                status = get_dataset_version_status(client, "lake", "training", "samples", 7)
                manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
                self.assertEqual(status.source_versions, (
                    DatasetSourceVersion("lake.raw.a", "ICEBERG", "9007199254740993"),
                    DatasetSourceVersion("lance_schema.db.records", "LANCE", "1"),
                ))
                self.assertEqual(manifest.source_versions, status.source_versions)
                self.assertEqual(manifest.row_count, 3)
                self.assertIsNone(status.physical_read)

    def test_rejects_unbounded_ambiguous_or_physical_source_metadata(self):
        entries = _version()["sourceVersions"]
        cases = [
            None, [], list(reversed(entries)), [entries[0], entries[0]],
            [{"sourceId": f"lake.raw.t{i:02}", "format": "ICEBERG", "snapshot": "1"} for i in range(17)],
            [{**entries[0], "snapshot": 9007199254740993}],
            [{**entries[0], "sourceId": "unqualified"}],
            [{**entries[0], "format": "x" * 65}],
            [{**entries[0], "snapshot": "x" * 1025}],
            [{**entries[0], "sourceId": "a." + "b" * 2048 + ".c"}],
            [{**entries[0], "opaqueUri": "file:/not-lineage"}],
            [{**entries[0], "owner": "not-lineage"}],
        ]
        for malformed in cases:
            with self.subTest(malformed=type(malformed).__name__):
                payload = _version()
                payload["sourceVersions"] = malformed
                with self.assertRaises(ProtocolError):
                    self._status(payload)

    def test_status_is_metadata_even_when_retention_expired_or_access_denied(self):
        payload = _version()
        payload.update(state="PUBLISHED", manifestSha256="b" * 64, sourceVersions=payload["sourceVersions"][:1],
                       retentionUntilEpochMs=int((datetime.now(timezone.utc) - timedelta(days=1)).timestamp() * 1000))
        fixture = self._fixture(payload)
        with coordinator(fixture, (self.cert, self.key)) as url:
            with Client(url, token="metadata-fixture-token", ca_file=self.cert) as client:
                status = get_dataset_version_status(client, "lake", "training", "samples", 7)
                self.assertEqual(status.state, "PUBLISHED")
                self.assertLess(status.retention_until, datetime.now(timezone.utc))
                with self.assertRaises(DatasetRangeExpired):
                    get_snapshot_dataset_manifest(client, "lake", "training", "samples", 7)
        with self.assertRaises(RequestError):
            self._status({"error_code": "ACCESS_DENIED"}, 403)


if __name__ == "__main__":
    unittest.main()
