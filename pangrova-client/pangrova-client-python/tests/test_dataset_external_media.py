"""Exact external media metadata and windows over the actual Python HTTP transport."""
from base64 import b64encode
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from urllib.parse import parse_qs, urlparse
import json
import unittest

from pangrova import Client, PangrovaError, ProtocolError
from pangrova.dataset import DatasetSourceVersion, SnapshotDatasetManifest
from pangrova.dataset_external_media import (
    ExternalMediaPageCheckpoint, ExternalMediaWindowRequest, discover_external_media, get_external_media_quality, iter_external_media_pages,
    read_external_media_members,
    read_external_media_window,
    read_external_media_windows,
)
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
                "page": 0, "nextPage": None, "members": [{"memberId": "cam-1", "offset": 55, "length": 10, "objectSha256": "d" * 64}]}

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

    def test_multi_source_metadata_and_exact_windows_reject_missing_foreign_owner(self):
        from dataclasses import replace
        snapshot = replace(self.snapshot(), source_versions=(
            DatasetSourceVersion("lake.raw.samples", "ICEBERG", "3"),
            DatasetSourceVersion("other.raw.labels", "LANCE", "7"),
        ))
        fixture = CoordinatorFixture()
        metadata = self.metadata()
        metadata["members"][0]["sourceId"] = "lake.raw.samples"
        metadata["members"].append({"memberId": "cam-2", "offset": 0, "length": 3,
                                    "objectSha256": "e" * 64, "sourceId": "other.raw.labels"})
        payload = b"rgb"
        fixture.override = lambda method, path, body: (200, metadata if method == "GET" else {
            "manifestSha256": self.manifest, "mediaRootSha256": self.root,
            "memberId": body["memberId"], "offset": body["offset"], "data": b64encode(payload).decode(),
            "windowSha256": sha256(payload).hexdigest()})
        with coordinator(fixture) as url, Client(url, token="fixture", allow_insecure=True) as client:
            retained = discover_external_media(client, snapshot)
            self.assertEqual([m.source_id for m in retained.members],
                             ["lake.raw.samples", "other.raw.labels"])
            self.assertEqual(read_external_media_window(client, retained, "cam-2", offset=0, length=3), payload)
            metadata["members"][1]["sourceId"] = "absent.raw.labels"
            with self.assertRaises(ProtocolError):
                discover_external_media(client, snapshot)
            del metadata["members"][1]["sourceId"]
            with self.assertRaises(ProtocolError):
                discover_external_media(client, snapshot)

    def test_paged_multi_source_metadata_requires_each_member_source_in_original_vector(self):
        from dataclasses import replace
        snapshot = replace(self.snapshot(), source_versions=(
            DatasetSourceVersion("lake.raw.samples", "ICEBERG", "3"),
            DatasetSourceVersion("other.raw.labels", "LANCE", "7"),
        ))
        fixture = CoordinatorFixture()
        members = [{"memberId": f"cam-{i:02}", "offset": 0, "length": 1, "objectSha256": "d" * 64,
                    "sourceId": "lake.raw.samples" if i < 8 else "other.raw.labels"} for i in range(9)]
        def reply(method, path, body):
            page = int(parse_qs(urlparse(path).query)["page"][0])
            return 200, {"manifestSha256": self.manifest, "mediaRootSha256": self.root,
                         "page": page, "nextPage": 1 if page == 0 else None,
                         "proofFormat": "dataset-proof-external-s3-v2", "memberCount": 9,
                         "members": members[page * 8:(page + 1) * 8]}
        fixture.override = reply
        with coordinator(fixture) as url, Client(url, token="fixture", allow_insecure=True) as client:
            retained = discover_external_media(client, snapshot)
            self.assertEqual(len(retained.members), 9)
            self.assertEqual(retained.members[-1].source_id, "other.raw.labels")
            members[-1]["sourceId"] = "absent.raw.labels"
            with self.assertRaises(ProtocolError):
                discover_external_media(client, snapshot)
            del members[-1]["sourceId"]
            with self.assertRaises(ProtocolError):
                discover_external_media(client, snapshot)

    def test_page_chain_pins_the_root_and_rejects_switches_and_over_limit(self):
        fixture = CoordinatorFixture()
        mode = "complete"
        expected_members = [
            {"memberId": f"member-{index:03d}-" + "x" * 100, "offset": index,
             "length": 1, "objectSha256": "e" * 64}
            for index in range(256)
        ]

        def reply(method, path, body):
            query = parse_qs(urlparse(path).query)
            page = int(query["page"][0])
            if page:
                self.assertEqual(query["mediaRootSha256"], [self.root])
            root = self.root if mode != "wrong-root" or not page else "f" * 64
            if mode == "revoked" and page == 16:
                return 403, {"error": "revoked"}
            members = expected_members[page * 8:(page + 1) * 8]
            if mode == "duplicate" and page == 16:
                members = [expected_members[127], *members[1:]]
            return 200, {"manifestSha256": self.manifest, "mediaRootSha256": root,
                         "page": page + 1 if mode == "wrong-ordinal" and page == 16 else page,
                         "nextPage": page + 1 if page < 31 or mode == "over-limit" else None,
                         "members": members}

        fixture.override = reply
        with coordinator(fixture) as url, Client(url, token="fixture", allow_insecure=True) as client:
            self.assertEqual(len(discover_external_media(client, self.snapshot()).members), 256)
            pages = iter_external_media_pages(client, self.snapshot())
            root, first = next(pages)
            self.assertEqual(root, self.root)
            self.assertEqual(len(first), 8)
            self.assertEqual(sum(len(members) for _, members in pages), 248)
            mode = "wrong-root"
            with self.assertRaisesRegex(ProtocolError, "manifest page"):
                discover_external_media(client, self.snapshot())
            for mode in ("duplicate", "wrong-ordinal"):
                with self.assertRaisesRegex(ProtocolError, "manifest page"):
                    discover_external_media(client, self.snapshot())
            mode = "revoked"
            with self.assertRaises(PangrovaError):
                discover_external_media(client, self.snapshot())
            mode = "over-limit"
            with self.assertRaisesRegex(ProtocolError, "page chain exceeds"):
                discover_external_media(client, self.snapshot())

    def test_resume_revalidates_prior_authorized_page_before_yielding_new_members(self):
        fixture = CoordinatorFixture()
        trace = []
        revoked = False
        changed = False

        def reply(method, path, body):
            query = parse_qs(urlparse(path).query)
            page = int(query["page"][0])
            trace.append(page)
            if page:
                self.assertEqual(query["mediaRootSha256"], [self.root])
            if revoked:
                return 403, {"error": "revoked"}
            members = [{"memberId": f"clip-{index:03d}", "offset": index, "length": 1,
                        "objectSha256": "d" * 64} for index in range(page * 8, min(page * 8 + 8, 129))]
            if changed and page == 15:
                members[-1]["memberId"] = "clip-127-different"
            return 200, {"manifestSha256": self.manifest, "mediaRootSha256": self.root, "page": page,
                         "nextPage": page + 1 if page < 16 else None, "members": members}

        fixture.override = reply
        frozen = self.snapshot()
        with coordinator(fixture) as url:
            with Client(url, token="fixture", allow_insecure=True) as client:
                pages = iter_external_media_pages(client, frozen)
                for ordinal in range(16):
                    root, members = next(pages)
                pages.close()
                checkpoint = ExternalMediaPageCheckpoint(
                    frozen.manifest_sha256, root, ordinal + 1, members[-1].member_id)
            trace.clear()
            with Client(url, token="fixture", allow_insecure=True) as client:
                resumed = list(iter_external_media_pages(client, frozen, resume_after=checkpoint))
                self.assertEqual([member.member_id for _, page in resumed for member in page], ["clip-128"])
                self.assertEqual(trace, [15, 16])
                trace.clear()
                changed = True
                with self.assertRaisesRegex(ProtocolError, "authorized prior page"):
                    next(iter_external_media_pages(client, frozen, resume_after=checkpoint))
                self.assertEqual(trace, [15])
                trace.clear()
                revoked = True
                with self.assertRaises(PangrovaError):
                    next(iter_external_media_pages(client, frozen, resume_after=checkpoint))
                self.assertEqual(trace, [15])
                trace.clear()
                foreign = ExternalMediaPageCheckpoint("f" * 64, self.root, 16, "clip-127")
                with self.assertRaisesRegex(ValueError, "immutable Dataset manifest"):
                    next(iter_external_media_pages(client, frozen, resume_after=foreign))
                self.assertEqual(trace, [])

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

    def test_batch_one_post_order_integrity_and_no_partial_results(self):
        fixture = CoordinatorFixture()
        requested = (ExternalMediaWindowRequest("tail", 58, 2), ExternalMediaWindowRequest("head", 57, 1))
        identity = {"manifestSha256": self.manifest, "mediaRootSha256": self.root}
        data = (b"\x00\xff", b"\r")
        parts = [{"memberId": "cam-1", "requestId": item.request_id, "offset": item.offset, "length": item.length,
                  "status": "complete", "windowSha256": sha256(chunk).hexdigest()}
                 for item, chunk in zip(requested, data)]

        def envelope(ordered, payload=b"".join(data)):
            receipt = json.dumps({**identity, "windows": ordered}).encode("utf-8")
            return b"PGMW0001" + len(receipt).to_bytes(4, "big") + receipt + payload

        fixture.binary_content_type = "application/vnd.pangrova.dataset-media-windows"
        answers = iter((envelope(parts), envelope(list(reversed(parts))),
                        envelope([parts[0], {**parts[1], "windowSha256": "0" * 64}]),
                        envelope([parts[0], {**parts[1], "status": "partial"}]),
                        envelope(parts)[:-1], envelope(parts) + b"unexpected"))
        fixture.override = lambda method, path, body: (
            200, self.metadata() if method == "GET" else next(answers))
        with coordinator(fixture) as url, Client(url, token="fixture", allow_insecure=True) as client:
            retained = discover_external_media(client, self.snapshot())
            self.assertEqual(read_external_media_windows(client, retained, "cam-1", requested), data)
            with self.assertRaisesRegex(ValueError, "authorized extent"):
                read_external_media_windows(client, retained, "cam-1",
                                            (*requested, ExternalMediaWindowRequest("poison", 54, 1)))
            with self.assertRaisesRegex(ValueError, "authorized extent"):
                read_external_media_windows(client, retained, "cam-1", (requested[0], requested[0]))
            for _ in range(5):
                with self.assertRaisesRegex(ProtocolError, "immutable windows"):
                    read_external_media_windows(client, retained, "cam-1", requested)
        self.assertEqual(len(fixture.requests), 7)
        self.assertTrue(fixture.requests[1][1].endswith("/external-media/windows"))
        self.assertEqual(fixture.requests[1][2]["Accept"], fixture.binary_content_type)
        self.assertEqual(fixture.requests[1][2]["Authorization"], "Bearer fixture")
        self.assertEqual(fixture.requests[1][3], {**identity, "windows": [
            {"memberId": "cam-1", "requestId": "tail", "offset": 58, "length": 2},
            {"memberId": "cam-1", "requestId": "head", "offset": 57, "length": 1}]})

    def test_multiple_members_are_explicit_and_server_cannot_substitute_member_at_same_offset(self):
        fixture = CoordinatorFixture()
        metadata = self.metadata()
        metadata["members"].append({**metadata["members"][0], "memberId": "cam-2"})
        requested = (("cam-2", ExternalMediaWindowRequest("second-first", 55, 1)),
                     ("cam-1", ExternalMediaWindowRequest("first-second", 55, 1)))
        data = (b"x", b"y")
        parts = [{"memberId": member, "requestId": item.request_id, "offset": item.offset, "length": item.length,
                  "status": "complete", "windowSha256": sha256(chunk).hexdigest()}
                 for (member, item), chunk in zip(requested, data)]
        identity = {"manifestSha256": self.manifest, "mediaRootSha256": self.root}

        def envelope(ordered):
            receipt = json.dumps({**identity, "windows": ordered}).encode("utf-8")
            return b"PGMW0001" + len(receipt).to_bytes(4, "big") + receipt + b"".join(data)

        fixture.binary_content_type = "application/vnd.pangrova.dataset-media-windows"
        answers = iter((envelope(parts), envelope([{**parts[0], "memberId": "cam-1"}, parts[1]])))
        fixture.override = lambda method, path, body: (200, metadata if method == "GET" else next(answers))
        with coordinator(fixture) as url, Client(url, token="fixture", allow_insecure=True) as client:
            retained = discover_external_media(client, self.snapshot())
            self.assertEqual(read_external_media_members(client, retained, requested), data)
            with self.assertRaisesRegex(ValueError, "authorized extent"):
                read_external_media_members(client, retained,
                                            (requested[0], ("cam-1", ExternalMediaWindowRequest("poison", 1, 1))))
            with self.assertRaisesRegex(ProtocolError, "immutable windows"):
                read_external_media_members(client, retained, requested)
        self.assertEqual(len(fixture.requests), 3)
        self.assertEqual([part["memberId"] for part in fixture.requests[1][3]["windows"]], ["cam-2", "cam-1"])

    def test_quality_read_never_accepts_a_different_root_policy_shape_or_member_count(self):
        fixture = CoordinatorFixture()
        accepted = {"algorithm": "dataset-media-exact-v1", "definitionSha256": "d" * 64,
                    "proofRootSha256": self.root, "policySha256": "e" * 64,
                    "allowedUses": ["TRAINING"], "splitCounts": {"TRAIN": 1}}
        evidence = {"modelSha256": "c" * 64, "reportSha256": "d" * 64, "indexGeneration": "qualified-1",
                    "metric": "COSINE_DISTANCE_PPM", "threshold": 250000, "modalities": ["AUDIO", "TEXT"]}
        bound = {**evidence, "sourceBindingSha256": "2" * 64}
        replies = iter(((200, accepted), (200, {**accepted, "similarityEvidence": evidence, "sliceDigestsSha256": "1" * 64}),
                        (200, {**accepted, "similarityEvidence": bound, "sliceDigestsSha256": "1" * 64}),
                        (200, {**accepted, "similarityEvidence": bound}),
                        (200, {**accepted, "similarityEvidence": {**bound, "sourceBindingSha256": None}}),
                        (200, {**accepted, "sliceDigestsSha256": "not-a-digest"}),
                        (200, {**accepted, "similarityEvidence": {**evidence, "threshold": True}}),
                        (200, {**accepted, "proofRootSha256": "a" * 64}),
                        (200, {**accepted, "splitCounts": {"TRAIN": 2}}),
                        (200, {**accepted, "objectKey": "private-coordinate"}),
                        (404, {"error": "unqualified"})))

        def reply(method, path, body):
            if not urlparse(path).path.endswith("/quality"):
                return 200, self.metadata()
            self.assertEqual(parse_qs(urlparse(path).query),
                             {"manifestSha256": [self.manifest], "mediaRootSha256": [self.root]})
            status, decision = next(replies)
            return status, {"manifestSha256": self.manifest, "decision": decision} if status == 200 else decision

        fixture.override = reply
        with coordinator(fixture) as url, Client(url, token="fixture", allow_insecure=True) as client:
            retained = discover_external_media(client, self.snapshot())
            quality = get_external_media_quality(client, retained)
            self.assertEqual(quality.policy_sha256, "e" * 64)
            self.assertEqual(quality.allowed_uses, ("TRAINING",))
            self.assertEqual(quality.split_counts, (("TRAIN", 1),))
            self.assertIsNone(quality.similarity_evidence)
            self.assertIsNone(quality.slice_digests_sha256)
            qualified = get_external_media_quality(client, retained)
            self.assertEqual(qualified.slice_digests_sha256, "1" * 64)
            review = qualified.similarity_evidence
            self.assertEqual(review.modalities, ("AUDIO", "TEXT"))
            self.assertIsNone(review.source_binding_sha256)
            bound_quality = get_external_media_quality(client, retained)
            self.assertEqual(bound_quality.similarity_evidence.source_binding_sha256, "2" * 64)
            self.assertEqual(bound_quality.slice_digests_sha256, "1" * 64)
            for _ in range(2):
                with self.assertRaises(ProtocolError):
                    get_external_media_quality(client, retained)
            self.assertEqual(review.model_sha256, "c" * 64)
            self.assertEqual(review.threshold, 250000)
            for _ in range(5):
                with self.assertRaisesRegex(ProtocolError, "original immutable proof"):
                    get_external_media_quality(client, retained)
            with self.assertRaises(PangrovaError):
                get_external_media_quality(client, retained)
        self.assertEqual(len(fixture.requests), 12)
