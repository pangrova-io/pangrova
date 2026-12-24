from base64 import b64encode
from hashlib import sha256
import unittest
from unittest.mock import Mock
from urllib.parse import parse_qs, urlsplit

import test_dataset_external_media
from pangrova.dataset_external_media import (
    ExternalMediaPageCheckpoint, discover_external_media, get_external_media_quality, iter_external_media_pages,
    iter_external_media_selections, read_external_media_window,
)
from pangrova.errors import ProtocolError


class DatasetPagedMediaReadTest(unittest.TestCase):
    def setUp(self):
        self.dataset = test_dataset_external_media.DatasetExternalMediaTest().snapshot()
        self.root = "b" * 64
        self.client = Mock()
        self.client._request_json.side_effect = self.response

    def response(self, method, path, **kwargs):
        if method == "POST":
            body = kwargs["body"]
            return 200, {**{key: body[key] for key in ("manifestSha256", "mediaRootSha256", "memberId", "offset")},
                         "data": b64encode(b"x").decode(), "windowSha256": sha256(b"x").hexdigest()}
        page = int(parse_qs(urlsplit(path).query)["page"][0])
        count = 257
        members = [{"memberId": f"sample-{ordinal:06d}", "offset": 0, "length": 1, "objectSha256": "a" * 64}
                   for ordinal in range(page * 8, min(count, (page + 1) * 8))]
        return 200, {"manifestSha256": self.dataset.manifest_sha256, "mediaRootSha256": self.root,
                     "page": page, "nextPage": page + 1 if (page + 1) * 8 < count else None,
                     "proofFormat": "dataset-proof-external-s3-v2", "memberCount": count, "members": members}

    def test_large_pages_and_tail_resume_are_bounded_original_window_selections(self):
        pages = list(iter_external_media_pages(self.client, self.dataset))
        self.assertEqual(len(pages), 33)
        self.assertEqual(sum(len(page) for _, page in pages), 257)
        checkpoint = ExternalMediaPageCheckpoint(self.dataset.manifest_sha256, self.root, 32, "sample-000255",
                                                  "dataset-proof-external-s3-v2", 257)
        tail = list(iter_external_media_selections(self.client, self.dataset, resume_after=checkpoint))
        self.assertEqual(len(tail), 1)
        self.assertEqual(tail[0].members[0].member_id, "sample-000256")
        self.assertEqual(read_external_media_window(self.client, tail[0], "sample-000256", offset=0, length=1), b"x")
        with self.assertRaises(ValueError):
            read_external_media_window(self.client, tail[0], "sample-000000", offset=0, length=1)
        with self.assertRaisesRegex(ValueError, "bounded page"):
            discover_external_media(self.client, self.dataset)

    def test_changed_v2_cardinality_or_short_terminal_page_does_not_escape(self):
        def changed(method, path, **kwargs):
            status, result = self.response(method, path, **kwargs)
            if result.get("page") == 1:
                result["memberCount"] = 258
            return status, result
        self.client._request_json.side_effect = changed
        pages = iter_external_media_pages(self.client, self.dataset)
        next(pages)
        with self.assertRaises(ProtocolError):
            next(pages)

        def premature(method, path, **kwargs):
            status, result = self.response(method, path, **kwargs)
            if result.get("page") == 0:
                result["nextPage"] = None
            return status, result
        self.client._request_json.side_effect = premature
        with self.assertRaises(ProtocolError):
            next(iter_external_media_pages(self.client, self.dataset))

    def test_original_quality_reauth_reads_bounded_progress_and_complete_cardinality(self):
        selected = next(iter_external_media_selections(self.client, self.dataset))
        self.assertEqual(selected.member_count, 257)
        self.assertEqual(len(selected.members), 8)
        receipt = {"algorithm": "dataset-media-exact-v2", "definitionSha256": "d" * 64,
                   "proofRootSha256": self.root, "policySha256": "e" * 64,
                   "allowedUses": ["TRAINING"], "splitCounts": {"TRAIN": 257},
                   "sliceDigestsSha256": "f" * 64}
        pending = {"manifestSha256": self.dataset.manifest_sha256, "authorizationGeneration": 2,
                   "authorizationCheckedPages": 1, "totalPages": 33}
        self.client._request_json.side_effect = [(202, pending), (202, {**pending, "authorizationCheckedPages": 2}),
                (200, {"manifestSha256": self.dataset.manifest_sha256, "decision": receipt})]
        self.assertEqual(get_external_media_quality(self.client, selected).split_counts, (("TRAIN", 257),))
        reviewed = {"modelSha256": "a" * 64, "reportSha256": "b" * 64, "indexGeneration": "generation-1",
                    "metric": "COSINE_DISTANCE_PPM", "threshold": 100000, "modalities": ["IMAGE", "TEXT"],
                    "sourceBindingSha256": "c" * 64}
        self.client._request_json.side_effect = [(200, {"manifestSha256": self.dataset.manifest_sha256,
                                                       "decision": {**receipt, "similarityEvidence": reviewed}})]
        self.assertEqual(get_external_media_quality(self.client, selected).similarity_evidence.index_generation,
                         "generation-1")
        self.client._request_json.side_effect = [(200, {"manifestSha256": self.dataset.manifest_sha256,
                "decision": {**receipt, "similarityEvidence": {k: v for k, v in reviewed.items()
                                                              if k != "sourceBindingSha256"}}})]
        with self.assertRaises(ProtocolError):
            get_external_media_quality(self.client, selected)

        self.client._request_json.side_effect = [(202, pending), (202, pending)]
        with self.assertRaisesRegex(ProtocolError, "did not advance"):
            get_external_media_quality(self.client, selected)
        self.client._request_json.side_effect = [(200, {"manifestSha256": self.dataset.manifest_sha256,
                "decision": {**receipt, "splitCounts": {"TRAIN": 8}}})]
        with self.assertRaises(ProtocolError):
            get_external_media_quality(self.client, selected)
