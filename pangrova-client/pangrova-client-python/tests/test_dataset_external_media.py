"""Exact external media metadata and windows over the actual Python HTTP transport."""
from base64 import b64encode
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import unittest

from pangrova import Client, PangrovaError, ProtocolError
from pangrova.dataset import DatasetSourceVersion, SnapshotDatasetManifest
from pangrova.dataset_external_media import discover_external_media, read_external_media_window
from test_client import CoordinatorFixture, coordinator


class DatasetExternalMediaTest(unittest.TestCase):
    manifest = "a" * 64
    root = "b" * 64

    def snapshot(self):
        expires = datetime.now(timezone.utc) + timedelta(minutes=1)
        return SnapshotDatasetManifest(
            "lake", "training", "samples", 7, self.manifest, "c" * 64, ("sample_id",),
            int(expires.timestamp() * 1000), (DatasetSourceVersion("lake.raw.samples", "ICEBERG", "3"),),
        )

    def metadata(self):
        return {"manifestSha256": self.manifest, "mediaRootSha256": self.root,
                "members": [{"memberId": "cam-1", "offset": 55, "length": 10, "objectSha256": "d" * 64}]}

    def test_exact_discovery_window_and_rejected_range_before_network(self):
        fixture = CoordinatorFixture()
        payload = b"rgb"
        fixture.override = lambda method, path, body: (
            200, self.metadata() if method == "GET" else {
                "manifestSha256": self.manifest, "mediaRootSha256": self.root, "memberId": "cam-1",
                "offset": 57, "data": b64encode(payload).decode(), "windowSha256": sha256(payload).hexdigest()})
        with coordinator(fixture) as url, Client(url, token="fixture", allow_insecure=True) as client:
            retained = discover_external_media(client, self.snapshot())
            self.assertEqual(read_external_media_window(client, retained, "cam-1", offset=57, length=3), payload)
            with self.assertRaisesRegex(ValueError, "member interval"):
                read_external_media_window(client, retained, "cam-1", offset=54, length=3)
        self.assertEqual(len(fixture.requests), 2)
        self.assertEqual(fixture.requests[1][2]["Authorization"], "Bearer fixture")
        self.assertEqual(fixture.requests[1][3], {
            "manifestSha256": self.manifest, "mediaRootSha256": self.root, "memberId": "cam-1",
            "offset": 57, "length": 3})

    def test_discovery_accepts_the_bounded_multi_page_root_and_rejects_over_limit(self):
        fixture = CoordinatorFixture()
        response = self.metadata()
        response["members"] = [
            {"memberId": f"member-{index:03d}-" + "x" * 100, "offset": index,
             "length": 1, "objectSha256": "e" * 64}
            for index in range(128)
        ]
        fixture.override = lambda method, path, body: (200, response)
        with coordinator(fixture) as url, Client(url, token="fixture", allow_insecure=True) as client:
            self.assertEqual(len(discover_external_media(client, self.snapshot()).members), 128)
            response["members"].append({"memberId": "over-limit", "offset": 0, "length": 1,
                                        "objectSha256": "e" * 64})
            with self.assertRaisesRegex(ProtocolError, "authorized external Dataset media manifest"):
                discover_external_media(client, self.snapshot())

    def test_wrong_root_and_revocation_do_not_deliver_bytes_or_retry(self):
        fixture = CoordinatorFixture()
        responses = iter((
            (200, self.metadata()),
            (200, {"manifestSha256": self.manifest, "mediaRootSha256": "0" * 64, "memberId": "cam-1",
                   "offset": 57, "data": "YQ==", "windowSha256": sha256(b"a").hexdigest()}),
            (403, {"error": "revoked"}),
        ))
        fixture.override = lambda method, path, body: next(responses)
        with coordinator(fixture) as url, Client(url, token="fixture", allow_insecure=True) as client:
            retained = discover_external_media(client, self.snapshot())
            with self.assertRaisesRegex(ProtocolError, "immutable window"):
                read_external_media_window(client, retained, "cam-1", offset=57, length=1)
            with self.assertRaises(PangrovaError):
                read_external_media_window(client, retained, "cam-1", offset=57, length=1)
        self.assertEqual(len(fixture.requests), 3)
