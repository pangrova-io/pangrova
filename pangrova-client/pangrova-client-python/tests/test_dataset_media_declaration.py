import hashlib
import copy
import unittest
from unittest.mock import Mock

from pangrova.errors import ProtocolError
from pangrova.dataset_media_declaration import (
    FORMAT, QUALITY_FORMAT, append_media_declaration, build_media_declaration, build_quality_declaration,
    canonical_declaration, leaf_sha256, publish_paged_media, quality_leaf_sha256,
)


_NO_DERIVED = {"generation": 0, "inputPages": 0, "predecessorPages": 0,
               "inputCheckedPages": 0, "predecessorCheckedPages": 0}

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
        # Independent canonical leaf also verified by the original Java Merkle owner.
        mapped = dict(declaration, sourceAssociations={"clip-a": "cat.raw.a"})
        self.assertEqual(leaf_sha256(0, mapped),
                         "cd3be09e484db10657a3cfc09180a5d3632eccdfbe24257de10759579cb13b98")
        changed = dict(mapped, sourceAssociations={"clip-a": "cat.raw.b"})
        self.assertNotEqual(leaf_sha256(0, mapped), leaf_sha256(0, changed))
        for mapping in ({"wrong": "cat.raw.a"}, {"clip-a": "cat.raw.a", "extra": "cat.raw.b"}):
            with self.assertRaisesRegex(ValueError, "cover every ordinary member"):
                leaf_sha256(0, dict(declaration, sourceAssociations=mapping))
        with self.assertRaisesRegex(ValueError, "cover every ordinary member"):
            leaf_sha256(0, dict(mapped, managedPublications={"clip-a": declaration["members"][0]["stageId"]}))
        with build_media_declaration([mapped]) as expanded:
            self.assertEqual(expanded.header["rootSha256"], leaf_sha256(0, mapped))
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


    def test_java_instant_utc_precision_is_preserved_and_calendar_stays_strict(self):
        member = {
            "memberId": "clip-a",
            "stageId": "58970be2-1392-412c-86a1-3d6d3d961a24",
            "profileName": "media",
            "profileIncarnation": "9b4efa82-b028-4acc-872a-2f7a4ad35e8c",
            "profileRevision": 7,
            "path": "media.bin",
            "object": {"provider": "S3", "scopeSha256": "b" * 64, "objectKey": "stage/media.bin",
                       "versionId": "old", "sizeBytes": 100},
            "objectSha256": "a" * 64,
            "offset": 11,
            "length": 31,
        }
        for instant in ("2032-02-29T00:00:00Z", "2032-02-29T00:00:00.123Z",
                        "2032-02-29T00:00:00.123456Z", "2032-02-29T00:00:00.123456789Z"):
            with self.subTest(instant=instant):
                declaration = {"members": [dict(member, stageRevision=instant)]}
                self.assertIn(instant.encode("ascii"), canonical_declaration(declaration))
        for instant in ("2031-02-29T00:00:00Z", "2032-02-29T24:00:00Z",
                        "2032-02-29T00:00:00+00:00", "2032-02-29T00:00:00.12Z",
                        "2032-02-29T00:00:00.123000Z", "2032-02-29T00:00:00.123456000Z"):
            with self.subTest(instant=instant), self.assertRaisesRegex(ValueError, "declared Stage member"):
                canonical_declaration({"members": [dict(member, stageRevision=instant)]})

    def test_original_java_utf16_keys_and_control_escaping_keep_the_same_root(self):
        stage = "58970be2-1392-412c-86a1-3d6d3d961a24"
        profile = "9b4efa82-b028-4acc-872a-2f7a4ad35e8c"
        first, second = chr(0xe000), chr(0x10000)
        member = {"memberId": first, "stageId": stage, "stageRevision": "2031-01-01T00:00:00Z",
                  "profileName": "media", "profileIncarnation": profile, "profileRevision": 7,
                  "path": "x" + chr(11) + r"\u000b", "object": {"provider": "S3", "scopeSha256": "b" * 64,
                  "objectKey": "stage/media.bin", "versionId": "old", "sizeBytes": 100},
                  "objectSha256": "a" * 64, "offset": 11, "length": 31}
        other = copy.deepcopy(member)
        other.update(memberId=second, path="media.bin")
        declaration = {"members": [other, member], "managedPublications": {first: stage, second: profile}}
        header = {"format": FORMAT, "memberCount": 2,
                  "rootSha256": "ddf7f59b7a12ebe96aa01e416b6697aa3d5a99a8accaded0cbc85c8c7c5b9874"}
        self.assertEqual(leaf_sha256(0, declaration), header["rootSha256"])
        client = Mock()
        client._request_json.return_value = (200, header)
        with build_media_declaration([declaration]) as original:
            self.assertEqual(original.header, header)
            for ordinal, page, siblings in original.pages():
                self.assertEqual(append_media_declaration(client, "lake", "ml", "unicode", 1,
                                                         header, ordinal, page, siblings), header)
        self.assertEqual(client._request_json.call_count, 1)

    def test_publish_continues_original_pages_without_restarting_or_changing_header(self):
        header = {"format": FORMAT, "memberCount": 17, "rootSha256": "a" * 64}
        client = Mock()
        client._request_json.side_effect = [
            (200, {"header": header, "declaredPages": 3, "verifiedPages": 0, "state": "DEFINED", "authorityGeneration": 0, "authorityCheckedPages": 0, "qualityProofPages": 0, "qualityRequired": False, "qualityScannedMembers": 0, "derivedAuthority": _NO_DERIVED}),
            (200, {"header": header, "declaredPages": 3, "verifiedPages": 1, "state": "PUBLISHING", "authorityGeneration": 1, "authorityCheckedPages": 1, "qualityProofPages": 0, "qualityRequired": False, "qualityScannedMembers": 0, "derivedAuthority": _NO_DERIVED}),
            (200, {"header": header, "declaredPages": 3, "verifiedPages": 2, "state": "PUBLISHING", "authorityGeneration": 1, "authorityCheckedPages": 2, "qualityProofPages": 0, "qualityRequired": False, "qualityScannedMembers": 0, "derivedAuthority": _NO_DERIVED}),
            (200, {"header": header, "declaredPages": 3, "verifiedPages": 3, "state": "PUBLISHED", "authorityGeneration": 1, "authorityCheckedPages": 3, "qualityProofPages": 0, "qualityRequired": False, "qualityScannedMembers": 0, "derivedAuthority": _NO_DERIVED}),
        ]
        result = publish_paged_media(client, "lake", "ml", "large", 1, header)
        self.assertEqual(result["verifiedPages"], 3)
        self.assertEqual(client.execute_update.call_count, 3)
        self.assertEqual(client.execute_update.call_args.args[0],
                         'PUBLISH TRAINING DATASET "lake"."ml"."large" VERSION 1')


    def test_authority_generation_rechecks_existing_proofs_without_false_progress(self):
        header = {"format": FORMAT, "memberCount": 9, "rootSha256": "a" * 64}
        client = Mock()
        def progress(verified, generation, checked, state="PUBLISHING"):
            return 200, {"header": header, "declaredPages": 2, "verifiedPages": verified, "state": state,
                         "authorityGeneration": generation, "authorityCheckedPages": checked, "qualityProofPages": 0, "qualityRequired": False, "qualityScannedMembers": 0, "derivedAuthority": _NO_DERIVED}
        client._request_json.side_effect = [progress(1, 1, 1), progress(1, 2, 0), progress(1, 2, 1),
                                            progress(2, 2, 2, "PUBLISHED")]
        self.assertEqual(publish_paged_media(client, "lake", "ml", "large", 1, header)["authorityCheckedPages"], 2)
        self.assertEqual(client.execute_update.call_count, 3)
        client.reset_mock()
        client._request_json.side_effect = [progress(1, 2, 1), progress(1, 2, 0)]
        with self.assertRaises(ProtocolError):
            publish_paged_media(client, "lake", "ml", "large", 1, header)
        self.assertEqual(client.execute_update.call_count, 1)

    def test_original_quality_proof_progress_is_independent_and_incomplete_cannot_publish(self):
        header = {"format": FORMAT, "memberCount": 9, "rootSha256": "a" * 64}
        client = Mock()
        def progress(quality, state="PUBLISHING"):
            return 200, {"header": header, "declaredPages": 2, "verifiedPages": 2, "state": state,
                         "authorityGeneration": 1, "authorityCheckedPages": 2,
                         "qualityProofPages": quality, "qualityRequired": True, "qualityScannedMembers": header["memberCount"] if state == "PUBLISHED" else 0, "derivedAuthority": _NO_DERIVED}
        client._request_json.side_effect = [progress(0), progress(1), progress(2, "PUBLISHED")]
        self.assertEqual(publish_paged_media(client, "lake", "ml", "quality", 1, header)["qualityProofPages"], 2)
        self.assertEqual(client.execute_update.call_count, 2)
        client.reset_mock()
        client._request_json.side_effect = [progress(1, "PUBLISHED")]
        with self.assertRaises(ProtocolError):
            publish_paged_media(client, "lake", "ml", "quality", 1, header)
        self.assertEqual(client.execute_update.call_count, 0)

    def test_derived_input_and_predecessor_progress_can_outnumber_output_pages(self):
        header = {"format": FORMAT, "memberCount": 1, "rootSha256": "c" * 64}
        client = Mock()
        def progress(input_checked, prior_checked, generation=1, state="PUBLISHING", verified=0):
            return 200, {"header": header, "declaredPages": 1, "verifiedPages": verified, "state": state,
                         "authorityGeneration": 1 if verified else 0, "authorityCheckedPages": verified,
                         "qualityProofPages": 0, "qualityRequired": False, "qualityScannedMembers": 0,
                         "derivedAuthority": {"generation": generation, "inputPages": 5, "predecessorPages": 2,
                                              "inputCheckedPages": input_checked, "predecessorCheckedPages": prior_checked}}
        client._request_json.side_effect = [progress(0, 0, 0), progress(1, 0), progress(2, 0), progress(0, 0, 2)]
        client._request_json.side_effect = list(client._request_json.side_effect) + [
            progress(i, 0, 2) for i in range(1, 6)] + [progress(5, i, 2) for i in range(1, 3)] + [
            progress(5, 2, 2, "PUBLISHED", 1)]
        result = publish_paged_media(client, "lake", "ml", "derived", 1, header)
        self.assertEqual(result["derivedAuthority"]["predecessorCheckedPages"], 2)
        self.assertEqual(client.execute_update.call_count, 11)
        client.reset_mock()
        client._request_json.side_effect = [progress(1, 0), progress(1, 0)]
        with self.assertRaises(ProtocolError):
            publish_paged_media(client, "lake", "ml", "derived", 1, header)
        self.assertEqual(client.execute_update.call_count, 1)
        client.reset_mock()
        client._request_json.side_effect = [progress(3, 1)]
        with self.assertRaises(ProtocolError):
            publish_paged_media(client, "lake", "ml", "derived", 1, header)
        self.assertEqual(client.execute_update.call_count, 0)

    def test_original_quality_commitment_is_atomic_aligned_and_not_a_media_proof(self):
        self.assertEqual(quality_leaf_sha256(0, {"assignments": [
            {"memberId": "clip-a", "groupId": "scene", "split": "TRAIN"}]}),
            "20035685310d198521835a5ec72c02aaa5d79838e3fc7587e22d6d78d43cd262")
        def member(index):
            return {"memberId": f"sample-{index:06d}", "stageId": "58970be2-1392-412c-86a1-3d6d3d961a24",
                    "stageRevision": "2031-01-01T00:00:00Z", "profileName": "media",
                    "profileIncarnation": "9b4efa82-b028-4acc-872a-2f7a4ad35e8c", "profileRevision": 7,
                    "path": "media.bin", "object": {"provider": "S3", "scopeSha256": "b" * 64,
                    "objectKey": "stage/media.bin", "versionId": "old", "sizeBytes": 100},
                    "objectSha256": "a" * 64, "offset": 11, "length": 31}
        media_pages = [{"members": [member(index) for index in range(start, min(start + 8, 17))]}
                       for start in range(0, 17, 8)]
        quality_pages = [{"assignments": [{"memberId": item["memberId"], "groupId": item["memberId"],
                                           "split": "TRAIN"} for item in page["members"]]}
                         for page in media_pages]
        with build_media_declaration(media_pages) as media, build_quality_declaration(
                quality_pages, revision="original", allowed_uses=["TRAINING"], minimum_counts={"TRAIN": 1}
        ) as quality:
            self.assertEqual(quality.header["format"], QUALITY_FORMAT)
            self.assertEqual(quality.header["memberCount"], media.header["memberCount"])
            client = Mock()
            client._request_json.return_value = (200, media.header)
            quality_rows = list(quality.pages())
            for ordinal, page, siblings in media.pages():
                qordinal, qpage, qsiblings = quality_rows[ordinal]
                self.assertEqual(ordinal, qordinal)
                append_media_declaration(client, "lake", "ml", "qualitypages", 1, media.header, ordinal,
                                         page, siblings, quality_header=quality.header, quality_page=qpage,
                                         quality_siblings=qsiblings)
                self.assertEqual(client._request_json.call_args.kwargs["body"]["quality"]["assignments"],
                                 qpage["assignments"])
            ordinal, page, siblings = next(media.pages())
            _, foreign, wrong_siblings = quality_rows[1]
            with self.assertRaisesRegex(ValueError, "exact original media page"):
                append_media_declaration(client, "lake", "ml", "qualitypages", 1, media.header, ordinal,
                                         page, siblings, quality_header=quality.header, quality_page=foreign,
                                         quality_siblings=wrong_siblings)
            self.assertEqual(client._request_json.call_count, 3)

    def test_paged_similarity_actual_byte_roster_golden_no_eager_collection(self):
        from pangrova.dataset_media_declaration import build_paged_similarity_source_binding, build_quality_declaration
        review = {"modelSha256": "a" * 64, "reportSha256": "b" * 64, "indexGeneration": "generation-1",
                  "metric": "COSINE_DISTANCE_PPM", "threshold": 100000, "modalities": ["IMAGE", "TEXT"]}
        def selected_pages():
            for page in range(17):
                yield {f"sample-{i:06d}": hashlib.sha256(bytes([i])).hexdigest()
                       for i in range(page * 8, min(129, (page + 1) * 8))}
        fingerprint = build_paged_similarity_source_binding(review, selected_pages())
        self.assertEqual(fingerprint, "54590439b56e4962d45f5cf82f3f0e023ac81375938417dd5a5cb8bab05ff42d")
        self.assertNotEqual(build_paged_similarity_source_binding({**review, "indexGeneration": "generation-2"},
                                                               selected_pages()), fingerprint)
        self.assertNotEqual(build_paged_similarity_source_binding({**review, "modelSha256": "c" * 64},
                                                               selected_pages()), fingerprint)
        with self.assertRaises(ValueError):
            build_paged_similarity_source_binding(review, [{"b": "a" * 64}, {"a": "b" * 64}])
        with self.assertRaises(ValueError):
            build_paged_similarity_source_binding(review, [])
        page = {"assignments": [{"memberId": "member", "groupId": "group", "split": "TRAIN"}]}
        with build_quality_declaration([page], revision="quality", allowed_uses=["TRAINING"],
                                       minimum_counts={"TRAIN": 1},
                                       similarity_evidence={**review, "sourceBindingSha256": fingerprint}) as built:
            self.assertEqual(built.header["similarityEvidence"]["sourceBindingSha256"], fingerprint)
        with self.assertRaises(ValueError):
            with build_quality_declaration([page], revision="quality", allowed_uses=["TRAINING"],
                                           minimum_counts={"TRAIN": 1}, similarity_evidence=review):
                pass

    def test_time_quality_page_commitment_and_exact_event_evidence(self):
        thresholds = dict(minimumMemberRequiredPpm=1000000, minimumRequiredPpm=1000000,
                          maximumMemberMissingSensorPpm=0, maximumMissingSensorPpm=0,
                          maximumClockDeviationNanos=0, minimumCategories=0, minimumSources=0,
                          minimumRegions=0, minimumScenes=0,
                          timeCoverage=dict(windowStartEpochMillis=1000, windowEndEpochMillis=4000,
                                            bucketMillis=1000, minimumBuckets=1))
        plan = dict(producerIdentitySha256="2" * 64, validatorArtifactSha256="3" * 64, thresholds=thresholds)
        observed = dict(memberId="clip-a", sliceSha256="1" * 64, mediaValid=True, sourceAllowed=True,
                        labelConsistent=True, requiredFields=1, presentFields=1, expectedSensors=0,
                        missingSensors=0, clockDeviationNanos=0, category="c", source="s", region="r", scene="sc",
                        eventTime=dict(epochMillis=1000, evidenceSliceSha256="1" * 64))
        page = {"assignments": [dict(memberId="clip-a", groupId="scene", split="TRAIN",
                                      validatorObservation=observed)]}
        with build_quality_declaration([page], revision="original", allowed_uses=["TRAINING"],
                                       minimum_counts={"TRAIN": 1}, validator_plan=plan) as result:
            self.assertEqual(result.header["rootSha256"],
                             "000f87eadec95b9ceb1cfeb5aa2e990d6b74559726ae43c82eec35f7c98ff82b")
        for epoch in (4000, 999, 1 << 63):
            bad = copy.deepcopy(page)
            bad["assignments"][0]["validatorObservation"]["eventTime"]["epochMillis"] = epoch
            with self.assertRaises(ValueError):
                with build_quality_declaration([bad], revision="original", allowed_uses=["TRAINING"],
                                               minimum_counts={"TRAIN": 1}, validator_plan=plan):
                    self.fail("Invalid event passed")
        del observed["eventTime"]
        with self.assertRaises(ValueError):
            with build_quality_declaration([page], revision="original", allowed_uses=["TRAINING"],
                                           minimum_counts={"TRAIN": 1}, validator_plan=plan):
                self.fail("Missing event passed")

    def test_producer_validator_page_plan_binds_exact_observations(self):
        from pangrova.dataset_media_declaration import canonical_quality_declaration, build_quality_declaration
        plan = {"producerIdentitySha256": "a" * 64, "validatorArtifactSha256": "b" * 64,
                "thresholds": {"minimumMemberRequiredPpm": 800000, "minimumRequiredPpm": 900000,
                               "maximumMemberMissingSensorPpm": 500000, "maximumMissingSensorPpm": 250000,
                               "maximumClockDeviationNanos": 5, "minimumCategories": 1, "minimumSources": 1,
                               "minimumRegions": 1, "minimumScenes": 1}}
        observation = {"memberId": "member", "sliceSha256": "c" * 64, "mediaValid": True,
                       "sourceAllowed": True, "labelConsistent": True, "requiredFields": 10, "presentFields": 9,
                       "expectedSensors": 2, "missingSensors": 0, "clockDeviationNanos": 1,
                       "category": "a", "source": "s", "region": "r", "scene": "s"}
        page = {"assignments": [{"memberId": "member", "groupId": "group", "split": "TRAIN",
                                 "validatorObservation": observation}]}
        with build_quality_declaration([page], revision="quality", allowed_uses=["TRAINING"],
                                       minimum_counts={"TRAIN": 1}, validator_plan=plan) as built:
            self.assertEqual(built.header["validatorPlan"], plan)
            self.assertEqual(built.header["memberCount"], 1)
        with self.assertRaises(ValueError):
            with build_quality_declaration([page], revision="quality", allowed_uses=["TRAINING"],
                                           minimum_counts={"TRAIN": 1}):
                pass
        for changed in ({**observation, "memberId": "other"}, {**observation, "presentFields": True},
                        {**observation, "sliceSha256": "BAD"}):
            with self.assertRaises(ValueError):
                canonical_quality_declaration({"assignments": [{**page["assignments"][0],
                                                                  "validatorObservation": changed}]})

    def test_original_overlapping_cohort_commitment_is_bounded_and_order_independent(self):
        from pangrova.dataset_media_declaration import canonical_quality_declaration
        document = {"id": "document", "kind": "DOCUMENT", "evidenceSha256": "a" * 64}
        episode = {"id": "episode", "kind": "EPISODE", "evidenceSha256": "b" * 64}
        assignment = {"memberId": "sample-000000", "groupId": "group", "split": "TRAIN"}
        first = {"assignments": [{**assignment, "cohorts": [episode, document]}]}
        second = {"assignments": [{**assignment, "cohorts": [document, episode]}]}
        self.assertEqual(canonical_quality_declaration(first), canonical_quality_declaration(second))
        self.assertNotEqual(canonical_quality_declaration(first), canonical_quality_declaration({"assignments": [assignment]}))
        for cohorts in ([document, document], [], [{**document, "kind": "FAKE"}]):
            with self.assertRaises(ValueError):
                canonical_quality_declaration({"assignments": [{**assignment, "cohorts": cohorts}]})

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
