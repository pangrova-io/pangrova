import unittest
from unittest.mock import Mock

from pangrova.dataset_media_declaration import FORMAT, append_media_declaration, build_media_declaration, leaf_sha256, publish_paged_media


class DatasetMediaDeclarationTest(unittest.TestCase):
    def test_java_postgres_golden_and_exact_original_put(self):
        declaration = {'members': [{'memberId': 'clip-a',
                      'stageId': '58970be2-1392-412c-86a1-3d6d3d961a24',
                      'stageRevision': '2031-01-01T00:00:00Z',
                      'profileName': 'media',
                      'profileIncarnation': '9b4efa82-b028-4acc-872a-2f7a4ad35e8c',
                      'profileRevision': 7,
                      'path': 'media.bin',
                      'object': {'provider': 'S3',
                                 'scopeSha256': 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb',
                                 'objectKey': 'stage/media.bin',
                                 'versionId': 'old',
                                 'sizeBytes': 100},
                      'objectSha256': 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
                      'offset': 11,
                      'length': 31}]}
        header = {"format": FORMAT, "memberCount": 1, "rootSha256": "2cb318e15fe1fdeae79ad162506bf810d9b83cf7c9c2690cb18d905f5f223ffa"}
        self.assertEqual(leaf_sha256(0, declaration), header["rootSha256"])
        client = Mock()
        client._request_json.return_value = (200, header)
        self.assertEqual(append_media_declaration(client, "lake", "ml", "large", 1,
                                                 header, 0, declaration, ()), header)
        self.assertEqual(client._request_json.call_args.args[:2],
                         ("PUT", "/v1/training-datasets/lake/ml/large/versions/1/external-media/declaration/0"))
        with self.assertRaises(ValueError):
            append_media_declaration(client, "lake", "ml", "large", 1,
                                     dict(header, rootSha256="0" * 64), 0, declaration, ())
        self.assertEqual(client._request_json.call_count, 1)


    def test_publish_continues_original_pages_without_restarting_or_changing_header(self):
        header = {"format": FORMAT, "memberCount": 17, "rootSha256": "a" * 64}
        client = Mock()
        client._request_json.side_effect = [
            (200, {"header": header, "declaredPages": 3, "verifiedPages": 0, "state": "DEFINED"}),
            (200, {"header": header, "declaredPages": 3, "verifiedPages": 1, "state": "PUBLISHING"}),
            (200, {"header": header, "declaredPages": 3, "verifiedPages": 2, "state": "PUBLISHING"}),
            (200, {"header": header, "declaredPages": 3, "verifiedPages": 3, "state": "PUBLISHED"}),
        ]
        result = publish_paged_media(client, "lake", "ml", "large", 1, header)
        self.assertEqual(result["verifiedPages"], 3)
        self.assertEqual(client.execute_update.call_count, 3)
        self.assertEqual(client.execute_update.call_args.args[0],
                         'PUBLISH TRAINING DATASET "lake"."ml"."large" VERSION 1')


    def test_disk_backed_builder_produces_33_independently_admissible_ordered_pages(self):
        def member(index):
            return {"memberId": f"sample-{index:06d}",
                    "stageId": "58970be2-1392-412c-86a1-3d6d3d961a24",
                    "stageRevision": "2031-01-01T00:00:00Z", "profileName": "media",
                    "profileIncarnation": "9b4efa82-b028-4acc-872a-2f7a4ad35e8c", "profileRevision": 7,
                    "path": "media.bin", "object": {"provider": "S3", "scopeSha256": "b" * 64,
                    "objectKey": "stage/media.bin", "versionId": "old", "sizeBytes": 100},
                    "objectSha256": "a" * 64, "offset": 11, "length": 31}

        def pages():
            for start in range(0, 257, 8):
                yield {"members": [member(index) for index in range(start, min(start + 8, 257))]}

        with build_media_declaration(pages()) as original:
            header = original.header
            self.assertEqual(header["memberCount"], 257)
            client = Mock()
            client._request_json.return_value = (200, header)
            for ordinal, page, proof in original.pages():
                append_media_declaration(client, "lake", "ml", "large", 1, header, ordinal, page, proof)
            self.assertEqual(client._request_json.call_count, 33)
        with self.assertRaises(ValueError):
            with build_media_declaration(({"members": [member(0)]}, {"members": [member(1)]})):
                self.fail("nonterminal short page must not be committed")
