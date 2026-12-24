"""B5 original public SDK boundaries: retained local bytes are not an authorization grant."""
from base64 import b64encode
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from time import perf_counter
import unittest

from pangrova import Client, ProtocolError, RequestError
from pangrova.dataset import DatasetSourceVersion, SnapshotDatasetManifest
from pangrova.dataset_blob import read_dataset_blob_window
from pangrova.dataset_external_media import discover_external_media, read_external_media_window
from pangrova.files import FileClient, FileLocation, VerifiedFileRangeRequest
from test_client import CoordinatorFixture, coordinator
from test_files import FileFixture


class StorageAccelerationAuthorityTest(unittest.TestCase):
    def snapshot(self, column="id"):
        return SnapshotDatasetManifest(
            "lake", "training", "samples", 1, "a" * 64, "b" * 64, (column,),
            int((datetime.now(timezone.utc) + timedelta(minutes=2)).timestamp() * 1000),
            (DatasetSourceVersion("lake.raw.samples", "LANCE", "3"),))

    def test_file_warm_bytes_do_not_replace_fresh_exact_read_or_independent_digest(self):
        fixture = FileFixture(65536)
        location = FileLocation("stages", "lake", "data", "incoming", "images/item.png")
        block = b"x" * 65536
        with fixture.worker() as origin:
            coord = fixture.coord(origin)
            origin_response = coord.override
            denied = False

            def reply(method, path, body):
                if denied and body["operation"] == "read":
                    return 403, {"error": "current read revoked"}
                return origin_response(method, path, body)

            coord.override = reply
            with coordinator(coord) as url, Client(url, token="owner", allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                version = files.stat(location)
                self.assertNotIn("tenant", version.to_dict())
                self.assertNotIn("principal", version.to_dict())
                request = VerifiedFileRangeRequest("slice", version, 0, len(block), sha256(block).hexdigest())
                elapsed = []
                for _ in range(2):
                    started = perf_counter()
                    result = next(files.iter_verified_ranges([request], byte_budget=len(block)))
                    elapsed.append(perf_counter() - started)
                    self.assertEqual(result.data, block)
                self.assertEqual([r[3]["operation"] for r in coord.requests], ["head", "read", "read"])
                gets = [r for r in fixture.requests if r[0] == "GET"]
                self.assertEqual(len(gets), 2)
                self.assertEqual([r[2]["Range"] for r in gets], ["bytes=0-65535"] * 2)
                print("FILE exact baseline cold/warm provider requests=1/1 bytes=65536/65536 "
                      f"seconds={elapsed[0]:.6f}/{elapsed[1]:.6f}")
                # The original head operation may still be authorized. No locally retained
                # bytes or stat may grant a subsequently denied range to another subject.
                denied = True
                self.assertEqual(files.stat(location), version)
                with self.assertRaises(RequestError):
                    next(files.iter_verified_ranges([request]))
                with Client(url, token="other-subject", allow_insecure=True) as other:
                    other_files = FileClient(other, worker_origins=[origin], allow_insecure=True)
                    with self.assertRaises(RequestError):
                        next(other_files.iter_verified_ranges([request]))
                self.assertEqual(sum(r[0] == "GET" for r in fixture.requests), 2)
                denied = False
                poisoned = VerifiedFileRangeRequest("poisoned", version, 0, len(block), "0" * 64)
                with self.assertRaisesRegex(ProtocolError, "digest and length"):
                    next(files.iter_verified_ranges([poisoned]))
                fixture.version = "new-version"
                with self.assertRaises(RequestError):
                    next(files.iter_verified_ranges([request]))
                self.assertIn("version=provider-version-42", fixture.requests[-1][1])

    def test_media_discovery_whole_digest_is_not_current_exact_window_authority(self):
        fixture = CoordinatorFixture()
        snapshot = self.snapshot()
        block = b"data"
        root = "c" * 64
        metadata = {"manifestSha256": snapshot.manifest_sha256, "mediaRootSha256": root,
                    "page": 0, "nextPage": None, "members": [
                        {"memberId": "clip", "offset": 3, "length": len(block),
                         "objectSha256": sha256(b"prefix" + block).hexdigest()}]}
        mode = "ok"

        def reply(method, path, body):
            if method == "GET":
                return 200, metadata
            if mode == "denied":
                return 403, {"error": "current window revoked"}
            return 200, {"manifestSha256": snapshot.manifest_sha256, "mediaRootSha256": root,
                         "memberId": "clip", "offset": 3,
                         "data": b64encode(block if mode == "ok" else b"oops").decode(),
                         "windowSha256": sha256(block).hexdigest()}

        fixture.override = reply
        with coordinator(fixture) as url, Client(url, token="owner", allow_insecure=True) as client:
            selection = discover_external_media(client, snapshot)
            self.assertNotEqual(selection.members[0].object_sha256, sha256(block).hexdigest())
            for _ in range(2):
                self.assertEqual(read_external_media_window(client, selection, "clip",
                                                            offset=3, length=len(block)), block)
            self.assertEqual(sum(method == "POST" for method, *_ in fixture.requests), 2)
            print("MEDIA SDK exact baseline cold/warm HTTP windows=1/1 bytes=4/4")
            mode = "poisoned"
            with self.assertRaises(ProtocolError):
                read_external_media_window(client, selection, "clip", offset=3, length=len(block))
            mode = "denied"
            # Discovery/manifest is not a raw byte ticket, even if bytes were previously read.
            self.assertEqual(discover_external_media(client, snapshot), selection)
            with self.assertRaises(RequestError):
                read_external_media_window(client, selection, "clip", offset=3, length=len(block))
            with Client(url, token="other-subject", allow_insecure=True) as other:
                with self.assertRaises(RequestError):
                    read_external_media_window(other, selection, "clip", offset=3, length=len(block))

    def test_blob_manifest_and_size_alone_do_not_prove_independent_window_content(self):
        fixture = CoordinatorFixture()
        snapshot = self.snapshot("payload")
        source = "d" * 64
        payload = b"abc"
        denied = False

        def reply(method, path, body):
            if denied:
                return 403, {"error": "current Blob access revoked"}
            return 200, {"manifestSha256": snapshot.manifest_sha256, "sourceManifestSha256": source,
                         "isNull": False, "sizeBytes": 3, "dataBase64": b64encode(payload).decode()}

        fixture.override = reply
        with coordinator(fixture) as url, Client(url, token="owner", allow_insecure=True) as client:
            first = read_dataset_blob_window(client, snapshot, "payload", 1, offset=0, length=3)
            payload = b"xyz"
            second = read_dataset_blob_window(client, snapshot, "payload", 1, offset=0, length=3)
            self.assertEqual(first.source_manifest_sha256, second.source_manifest_sha256)
            self.assertEqual(first.size_bytes, second.size_bytes)
            self.assertNotEqual(first.data, second.data)
            # This is the trusted-server HTTP response grammar, not an independent
            # content proof suitable for detached local Blob-cache delivery.
            denied = True
            with self.assertRaises(RequestError):
                read_dataset_blob_window(client, snapshot, "payload", 1, offset=0, length=3)
            self.assertEqual(len(fixture.requests), 3)


if __name__ == "__main__":
    unittest.main()
