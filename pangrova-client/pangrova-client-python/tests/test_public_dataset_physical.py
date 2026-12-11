"""Ordinary public source-vector metadata and bounded member path, no alternate reader."""
import unittest
from contextlib import contextmanager
from datetime import datetime, timezone

from pangrova.dataset import DatasetReadError
from pangrova.dataset_client import _snapshot_manifest, _version_status
from pangrova.dataset_physical import iter_physical_dataset_members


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

    def test_unqualified_snapshot_remains_ordinary_sql(self):
        manifest = self.manifest(qualified=False)
        self.assertIsNone(manifest.physical_read)
        with self.assertRaises(DatasetReadError):
            iter_physical_dataset_members(lambda: None, manifest)
