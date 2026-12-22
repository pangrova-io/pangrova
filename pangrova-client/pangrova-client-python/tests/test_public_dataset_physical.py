"""Ordinary public source-vector metadata and bounded member path, no alternate reader."""
import sqlite3
import sys
import unittest
from contextlib import closing, contextmanager
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from pangrova import Client
from pangrova.dataset import DatasetReadError
from pangrova.dataset_client import _snapshot_manifest, _version_status, get_snapshot_dataset_manifest
from pangrova.dataset_physical import iter_physical_dataset_members
from test_client import CoordinatorFixture, coordinator


class PhysicalSupplyTest(unittest.TestCase):
    def manifest(self, plan=None, qualified=True):
        metadata = {
            "catalog": "lake", "schema": "ml", "name": "sources", "version": 1,
            "state": "PUBLISHED", "readStrategy": "SNAPSHOT", "readCapability": "SNAPSHOT_SQL",
            "manifestSha256": "a" * 64, "schemaSha256": "b" * 64, "columns": ["id"],
            "retentionUntilEpochMs": int(datetime.now(timezone.utc).timestamp() * 1000) + 60000,
            "sourceVersions": [
                {"sourceId": "lake.raw.events", "format": "PAIMON", "snapshot": "42"},
                {"sourceId": "media.raw.events", "format": "LANCE", "snapshot": "7"},
            ],
        }
        if qualified:
            metadata["physicalRead"] = {"contractVersion": "source-occurrence-locator-v1",
                                        "planSha256": plan, "maxPageRows": 64}
        return _snapshot_manifest(_version_status("lake", "ml", "sources", 1, metadata))

    def test_public_planning_prepares_then_follows_immutable_member_order(self):
        manifest = self.manifest()
        plan = "c" * 64
        first, second = "d" * 64, "e" * 64
        calls = []
        class Client:
            def _request_json(self, method, path, *, body):
                calls.append((method, path, body))
                member = first if len(calls) == 1 else second
                return None, {
                    "manifestSha256": manifest.manifest_sha256, "planSha256": plan,
                    "checkpointTokens": [f"physical-locator-checkpoint-v1:{plan}:{member}:-1:0"],
                    "nextMemberId": first if member == first else None,
                }

        @contextmanager
        def factory():
            yield Client()

        pages = list(iter_physical_dataset_members(factory, manifest, limit=1))
        self.assertEqual([member.member_id for page in pages for member in page.starts], [first, second])
        self.assertTrue(all(call[1].endswith("/versions/1/physical-members") for call in calls))
        self.assertEqual(calls[0][2]["after"], None)
        self.assertEqual(calls[1][2]["after"], {"planSha256": plan, "lastMemberId": first})

    def test_example_dispatcher_reopens_its_owned_plan_after_version_metadata_reports_the_seal(self):
        repo = Path(__file__).resolve().parents[3]
        with patch.object(sys, "path", [str(repo / "examples/python"), *sys.path]):
            from physical_dataset_dispatch import PhysicalDatasetDispatch

        tls = repo / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
        cert, key = str(tls / "localhost-cert.pem"), str(tls / "localhost-key.pem")
        metadata = self.manifest()
        root = "/v1/training-datasets/lake/ml/sources/versions/1"
        plan, first, second = "c" * 64, "d" * 64, "e" * 64
        original_cursor = {"planSha256": plan, "lastMemberId": first}
        sealed = False
        fixture = CoordinatorFixture()

        def respond(method, path, body):
            nonlocal sealed
            if method == "GET":
                self.assertEqual(path, root)
                return 200, {
                    "catalog": "lake", "schema": "ml", "name": "sources", "version": 1,
                    "state": "PUBLISHED", "readStrategy": "SNAPSHOT", "readCapability": "SNAPSHOT_SQL",
                    "manifestSha256": metadata.manifest_sha256, "schemaSha256": metadata.schema_sha256,
                    "columns": ["id"], "retentionUntilEpochMs": metadata.retention_until_epoch_ms,
                    "sourceVersions": [
                        {"sourceId": "lake.raw.events", "format": "PAIMON", "snapshot": "42"},
                        {"sourceId": "media.raw.events", "format": "LANCE", "snapshot": "7"},
                    ],
                    "physicalRead": {"contractVersion": "source-occurrence-locator-v1",
                                     "planSha256": plan if sealed else None, "maxPageRows": 64},
                }
            self.assertEqual((method, path), ("POST", root + "/physical-members"))
            self.assertEqual(body, {"manifestSha256": metadata.manifest_sha256,
                                    "after": original_cursor if sealed else None, "limit": 1})
            member = second if sealed else first
            sealed = True
            return 200, {"manifestSha256": metadata.manifest_sha256, "planSha256": plan,
                         "checkpointTokens": [f"physical-locator-checkpoint-v1:{plan}:{member}:-1:0"],
                         "nextMemberId": first if member == first else None}

        fixture.override = respond
        # Metadata dispatch only hashes the already-enrolled schema bytes; no Arrow batch is opened here.
        wire_schema = SimpleNamespace(serialize=lambda: SimpleNamespace(to_pybytes=lambda: b"original schema"))
        with TemporaryDirectory() as directory, coordinator(fixture, (cert, key)) as url:
            def connect():
                return Client(url, token="same-training-consumer", ca_file=cert)

            def describe():
                with connect() as client:
                    return get_snapshot_dataset_manifest(client, "lake", "ml", "sources", 1)

            database = Path(directory) / "confirmed.sqlite"
            unconfirmed = Path(directory) / "unconfirmed.sqlite"
            before = describe()
            self.assertIsNone(before.physical_read.plan_sha256)
            dispatcher = PhysicalDatasetDispatch(database, before, wire_schema, 2)
            PhysicalDatasetDispatch(unconfirmed, before, wire_schema, 2)
            self.assertTrue(dispatcher.discover_page(connect, limit=1))
            with closing(sqlite3.connect(database)) as store:
                self.assertEqual(store.execute("SELECT plan, cursor FROM dispatch_metadata").fetchone(), (plan, first))
                prior_identity = store.execute("SELECT identity FROM dispatch_metadata").fetchone()
            with self.assertRaisesRegex(RuntimeError, "Finish member enumeration"):
                dispatcher.reassign(3)
            after = describe()
            self.assertEqual(after.physical_read.plan_sha256, plan)
            with self.assertRaisesRegex(ValueError, "different exact Dataset or worker layout"):
                PhysicalDatasetDispatch(unconfirmed, after, wire_schema, 2)
            for other in (replace(after, schema_sha256="f" * 64),
                          replace(after, physical_read=replace(after.physical_read, max_page_rows=32)),
                          replace(after, physical_read=replace(after.physical_read, plan_sha256="f" * 64))):
                with self.assertRaisesRegex(ValueError, "different exact Dataset or worker layout"):
                    PhysicalDatasetDispatch(database, other, wire_schema, 2)
            resumed = PhysicalDatasetDispatch(database, after, wire_schema, 2)
            self.assertTrue(resumed.discover_page(connect, limit=1))
            self.assertFalse(resumed.discover_page(connect, limit=1))
            self.assertFalse(resumed.complete())  # Member enumeration does not acknowledge application consumption.
            with closing(sqlite3.connect(database)) as store:
                self.assertEqual(store.execute("SELECT identity FROM dispatch_metadata").fetchone(), prior_identity)
                self.assertEqual(store.execute("SELECT member, worker FROM dispatch_members ORDER BY ordinal").fetchall(),
                                 [(first, 0), (second, 1)])
            with self.assertRaisesRegex(ValueError, "generation zero"):
                PhysicalDatasetDispatch(Path(directory) / "new.sqlite", after, wire_schema, 1, generation=1)
            with closing(sqlite3.connect(database)) as store:
                tokens = store.execute("SELECT token FROM dispatch_members ORDER BY ordinal").fetchall()
            self.assertEqual(resumed.reassign(1), 1)
            with self.assertRaisesRegex(RuntimeError, "generation changed"):
                dispatcher.discover_page(connect)
            current = PhysicalDatasetDispatch(database, after, wire_schema, 1, generation=1)
            with closing(sqlite3.connect(database)) as store:
                self.assertEqual(store.execute("SELECT worker FROM dispatch_members ORDER BY ordinal").fetchall(),
                                 [(0,), (0,)])
                self.assertEqual(store.execute("SELECT token FROM dispatch_members ORDER BY ordinal").fetchall(), tokens)
            self.assertEqual(current.reassign(2), 2)
            with self.assertRaisesRegex(RuntimeError, "generation changed"):
                resumed.reassign(2)
            with self.assertRaisesRegex(ValueError, "different exact Dataset"):
                PhysicalDatasetDispatch(database, after, wire_schema, 2)
            with self.assertRaisesRegex(RuntimeError, "generation changed"):
                resumed.consume_member(connect, 0, self.fail, max_rows=1, max_pages=1, max_bytes=4096)
            self.assertFalse(PhysicalDatasetDispatch(database, after, wire_schema, 2, generation=2).complete())
        self.assertEqual([request[0] for request in fixture.requests], ["GET", "POST", "GET", "POST"])
        self.assertTrue(all(request[2]["Authorization"] == "Bearer same-training-consumer"
                            for request in fixture.requests))

    def test_unqualified_snapshot_remains_ordinary_sql(self):
        manifest = self.manifest(qualified=False)
        self.assertIsNone(manifest.physical_read)
        with self.assertRaises(DatasetReadError):
            iter_physical_dataset_members(lambda: None, manifest)
