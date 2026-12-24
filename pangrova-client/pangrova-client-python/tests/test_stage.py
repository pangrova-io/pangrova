"""Actual HTTP Stage job contract fixture, not a deployed importer."""

import unittest
from uuid import uuid4

from pangrova import Client, ProtocolError
from pangrova.stage import (StageClient, StageDiscoveryFailureCode, StageImportRequest, StageImportSourcePage, StageSelectionMode,
                            StageSource, StageSourceSelection)
from pangrova.files import FileEntry, FileLocation
from test_client import CoordinatorFixture, coordinator


class StageClientTest(unittest.TestCase):
    def test_request_sha256_cross_language_and_exact_get_recovery(self):
        request = StageImportRequest.expected_exact(
            "11111111-1111-1111-1111-111111111111",
            "22222222-2222-2222-2222-222222222222",
            "33333333-3333-3333-3333-333333333333",
            (StageSource("\ue000.txt", "ver-private", 0),
             StageSource("\U0001f600.jpg", "ver-emoji", 9007199254740993)))
        self.assertEqual(request.request_sha256(),
                         "b3cfa6e34fbc20f931565b6aeebc9810c907a5429c9a92885544b43ac607bd90")
        self.assertEqual(StageImportRequest.discover_current(
            request.import_id, request.stage_id, request.destination_table_id, ("z", "a")
        ).request_sha256(), "5d5164fab7c1840afe13b14fcd6e3a17be28bd88d1890190af5d20f91fe76c59")
        self.assertNotEqual(StageImportRequest.expected_exact(
            request.import_id, request.stage_id, str(uuid4()), request.selection.sources
        ).request_sha256(), request.request_sha256())

        fixture = CoordinatorFixture()
        status = {"importId": request.import_id, "state": "DISCOVERING",
                  "requestedSources": 2, "discoveredSources": 0, "manifestSha256": None}
        reply = dict(status, requestSha256=request.request_sha256())
        calls = []
        def response(method, path, body):
            calls.append(method)
            self.assertEqual(path, "/v1/stage-imports/" + request.import_id)
            self.assertIsNone(body)
            return 200, dict(reply)
        fixture.override = response
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            stage = StageClient(client)
            self.assertEqual(stage.status_for(request).request_sha256, request.request_sha256())
            for wrong in ("b" * 64, "G" * 64, None):
                reply["requestSha256"] = wrong
                with self.assertRaises(ProtocolError):
                    stage.status_for(request)
            # Old status remains readable; it cannot prove a lost submission.
            self.assertIsNone(stage.status(request.import_id).request_sha256)
        self.assertEqual(calls, ["GET"] * 5)

    def test_exact_request_and_status_and_cancel(self):
        request = StageImportRequest.discover_current(str(uuid4()), str(uuid4()), str(uuid4()), ("a.png", "folder/b.pdf"))
        fixture = CoordinatorFixture()
        calls = []

        def response(method, path, body):
            calls.append((method, path, body))
            current = {"importId": request.import_id, "requestedSources": 2, "discoveredSources": 1,
                       "state": "DISCOVERING", "manifestSha256": None}
            if method == "POST":
                return 202, current
            if method == "GET":
                return 200, current | {"state": "PUBLISHED", "discoveredSources": 2, "manifestSha256": "a" * 64}
            return 202, current | {"state": "CANCEL_REQUESTED"}

        fixture.override = response
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            stage = StageClient(client)
            self.assertEqual(stage.submit_import(request).state, "DISCOVERING")
            self.assertEqual(stage.wait(request.import_id).manifest_sha256, "a" * 64)
            self.assertFalse(stage.cancel(request.import_id).terminal)
            self.assertEqual(stage.submit_import(request).state, "DISCOVERING")
        self.assertEqual(calls[0], ("POST", "/v1/stage-imports", request.to_wire()))
        self.assertEqual(calls[0], calls[-1])
        self.assertEqual(calls[1][1], "/v1/stage-imports/" + request.import_id)

    def test_failed_child_is_terminal_with_bounded_failure_code(self):
        request = StageImportRequest.discover_current(str(uuid4()), str(uuid4()), str(uuid4()), ("a.png",))
        fixture = CoordinatorFixture()
        fixture.override = lambda *_: (200, {"importId": request.import_id, "state": "FAILED",
                                             "requestedSources": 1, "discoveredSources": 1,
                                             "manifestSha256": None, "failureCode": "STAGE_CHILD_WRITE_FAILED"})
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            result = StageClient(client).wait(request.import_id)
            self.assertTrue(result.terminal)
            self.assertEqual(result.failure_code, "STAGE_CHILD_WRITE_FAILED")

    def test_incomplete_publication_not_success(self):
        request = StageImportRequest.discover_current(str(uuid4()), str(uuid4()), str(uuid4()), ("a.png",))
        fixture = CoordinatorFixture()
        fixture.override = lambda *_: (202, {"importId": request.import_id, "requestedSources": 1,
                                             "discoveredSources": 0, "state": "PUBLISHED", "manifestSha256": None})
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            with self.assertRaisesRegex(ProtocolError, "complete source evidence"):
                StageClient(client).submit_import(request)

    def test_malformed_structured_state_is_protocol_error(self):
        request = StageImportRequest.discover_current(str(uuid4()), str(uuid4()), str(uuid4()), ("a.png",))
        fixture = CoordinatorFixture()
        fixture.override = lambda *_: (202, {"importId": request.import_id, "state": []})
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            with self.assertRaises(ProtocolError):
                StageClient(client).submit_import(request)

    def test_source_pages_report_live_positive_checkpoints_without_payload_requests(self):
        request = StageImportRequest.discover_current(str(uuid4()), str(uuid4()), str(uuid4()), ("a.png", "b.pdf", "c.txt"))
        fixture = CoordinatorFixture()
        base = "/v1/stage-imports/" + request.import_id + "/sources"
        calls = []

        def response(method, path, body):
            calls.append((method, path, body))
            status = {"importId": request.import_id, "requestedSources": 3, "state": "DISCOVERING",
                      "discoveredSources": 1, "manifestSha256": None}
            first = _observation(0, "a.png", "DISCOVERED")
            if path == base + "?offset=0&limit=2":
                return 200, {"status": status, "offset": 0, "nextOffset": 2,
                             "sources": [first, _observation(1, "b.pdf", "DISCOVERY_PENDING")]}
            self.assertEqual(path, base + "?offset=2&limit=2")
            return 200, {"status": status | {"state": "PUBLISHED", "discoveredSources": 3,
                                             "manifestSha256": "a" * 64},
                         "offset": 2, "nextOffset": None, "sources": [_observation(2, "c.txt", "PUBLISHED")]}

        fixture.override = response
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            sources = list(StageClient(client).iter_sources(request.import_id, page_size=2))
            self.assertEqual([(row.ordinal, row.relative_path, row.phase) for row in sources],
                             [(0, "a.png", "DISCOVERED"), (1, "b.pdf", "DISCOVERY_PENDING"),
                              (2, "c.txt", "PUBLISHED")])
            self.assertIsNone(sources[0].content_sha256)
            self.assertIsNone(sources[1].size_bytes)
            self.assertEqual(sources[2].content_sha256, "c" * 64)
        self.assertEqual(calls, [("GET", base + "?offset=0&limit=2", None),
                                 ("GET", base + "?offset=2&limit=2", None)])

    def test_source_pages_reject_inconsistent_evidence(self):
        import_id = str(uuid4())
        valid = {"status": {"importId": import_id, "state": "PREPARING", "requestedSources": 2,
                            "discoveredSources": 2, "manifestSha256": "a" * 64},
                 "offset": 0, "nextOffset": 1, "sources": [_observation(0, "a.png", "PREPARED")]}
        self.assertEqual(StageImportSourcePage.from_wire(valid, import_id, 0, 1).sources[0].phase, "PREPARED")
        changes = [
            valid | {"nextOffset": 0},
            valid | {"sources": []},
            valid | {"sources": [_observation(1, "a.png", "PREPARED")]},
            valid | {"sources": [_observation(0, "../a.png", "PREPARED")]},
            valid | {"sources": [_observation(0, "a.png", "PUBLISHED")]},
            valid | {"sources": [_observation(0, "a.png", "PREPARED") | {"contentSha256": "c" * 64}]},
            valid | {"sources": [_observation(0, "a.png", "VERIFIED") | {"mimeType": None}]},
            valid | {"sources": [_observation(0, "a.png", "DISCOVERED") | {"sizeBytes": True}]},
            valid | {"status": valid["status"] | {"discoveredSources": 0}},
        ]
        for payload in changes:
            with self.subTest(payload=payload), self.assertRaises(ProtocolError):
                StageImportSourcePage.from_wire(payload, import_id, 0, 1)

    def test_source_page_uses_canonical_java_unicode_order(self):
        import_id = str(uuid4())
        valid = {"status": {"importId": import_id, "state": "DISCOVERING", "requestedSources": 3,
                            "discoveredSources": 0, "manifestSha256": None},
                 "offset": 0, "nextOffset": None,
                 "sources": [_observation(0, "\u00a0", "DISCOVERY_PENDING"),
                             _observation(1, "\U0001f600", "DISCOVERY_PENDING"),
                             _observation(2, "\ue000", "DISCOVERY_PENDING")]}
        self.assertEqual(tuple(row.relative_path for row in
                               StageImportSourcePage.from_wire(valid, import_id, 0, 3).sources),
                         ("\u00a0", "\U0001f600", "\ue000"))
        invalid = valid | {"sources": [_observation(0, "\u00a0", "DISCOVERY_PENDING"),
                                      _observation(1, "\ue000", "DISCOVERY_PENDING"),
                                      _observation(2, "\U0001f600", "DISCOVERY_PENDING")]}
        with self.assertRaises(ProtocolError):
            StageImportSourcePage.from_wire(invalid, import_id, 0, 3)

    def test_source_iterator_rejects_manifest_or_ordinal_order_drift(self):
        import_id = str(uuid4())
        for second_manifest, second_path in (("b" * 64, "b.png"), ("a" * 64, "a.png")):
            fixture = CoordinatorFixture()

            def response(method, path, body):
                first = "?offset=0&" in path
                return 200, {
                    "status": {"importId": import_id, "state": "PREPARING", "requestedSources": 2,
                               "discoveredSources": 2, "manifestSha256": "a" * 64 if first else second_manifest},
                    "offset": 0 if first else 1, "nextOffset": 1 if first else None,
                    "sources": [_observation(0 if first else 1, "a.png" if first else second_path, "DISCOVERED")],
                }

            fixture.override = response
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                with self.assertRaises(ProtocolError):
                    list(StageClient(client).iter_sources(import_id, page_size=1))
                for offset, limit in ((-1, 1), (0, 0), (0, 129), (True, 1)):
                    with self.assertRaises(ValueError):
                        StageClient(client).source_page(import_id, offset=offset, limit=limit)

    def test_exact_source_selection_uses_only_immutable_head_and_one_wire_contract(self):
        location = FileLocation("stages", "lake", "raw", "incoming", "a.png")
        body = {"path": "a.png", "size": 7, "lastModified": "2026-01-01T00:00:00Z",
                "providerVersion": "version-one", "immutableVersionId": "version-one",
                "etag": "etag", "contentType": "image/png"}
        with self.assertRaises(ValueError):
            StageSource.from_entry(FileEntry.from_wire(location, body))
        with self.assertRaises(ValueError):
            StageSource.from_entry(FileEntry.from_wire(location, body | {"immutableVersionId": None}, head_observed=True))
        with self.assertRaises(ProtocolError):
            FileEntry.from_wire(location, body | {"immutableVersionId": "other"}, head_observed=True)
        source = StageSource.from_entry(FileEntry.from_wire(location, body, head_observed=True))
        request = StageImportRequest.expected_exact(str(uuid4()), str(uuid4()), str(uuid4()), (source,))
        restored = StageImportRequest.from_wire(request.to_wire())
        self.assertEqual(restored, request)
        fixture = CoordinatorFixture()
        observed = []
        def response(method, path, payload):
            observed.append(payload)
            return 202, {"importId": request.import_id, "state": "FAILED", "requestedSources": 1,
                         "discoveredSources": 0, "manifestSha256": None,
                         "failureCode": "STAGE_SOURCE_VERSION_CHANGED"}
        fixture.override = response
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            status = StageClient(client).submit_import(restored)
            self.assertTrue(status.terminal)
            self.assertEqual(status.failure_code, "STAGE_SOURCE_VERSION_CHANGED")
        self.assertEqual(observed, [{"importId": request.import_id, "stageId": request.stage_id,
            "destinationTableId": request.destination_table_id, "selection": {
                "mode": "EXPECTED_EXACT", "sources": [{"relativePath": "a.png",
                    "immutableVersionId": "version-one", "sizeBytes": 7}]}}])
        current = StageImportRequest.discover_current(request.import_id, request.stage_id,
                                                     request.destination_table_id, ("a.png",))
        self.assertEqual(current.to_wire()["selection"], {"mode": "DISCOVER_CURRENT", "sources": [
            {"relativePath": "a.png", "immutableVersionId": None, "sizeBytes": None}]})
        self.assertEqual(StageImportRequest.from_wire(current.to_wire()), current)
        for mode, entries in ((StageSelectionMode.DISCOVER_CURRENT, (source,)),
                              (StageSelectionMode.EXPECTED_EXACT, (StageSource("b.pdf"),)),
                              (StageSelectionMode.EXPECTED_EXACT, (source, source))):
            with self.assertRaises(ValueError):
                StageSourceSelection(mode, entries)
        for bad in (("null", 0), ("version", -1), ("version", True), ("version", 1 << 63), ("version", None)):
            with self.assertRaises(ValueError):
                StageSource("a.png", *bad)

    def test_stage_request_restore_validates_complete_canonical_shape(self):
        request = StageImportRequest.expected_exact(str(uuid4()), str(uuid4()), str(uuid4()), (
            StageSource("b.pdf", "v2", 23), StageSource("a.png", "v1", 19)))
        wire = request.to_wire()
        expected = wire["selection"]
        for malformed in (
                wire | {"paths": ["a.png"]}, wire | {"importId": None}, wire | {"selection": None},
                wire | {"selection": expected | {"mode": "CURRENT"}},
                wire | {"selection": expected | {"sources": []}},
                wire | {"selection": expected | {"sources": [expected["sources"][0]] * 2}},
                wire | {"selection": expected | {"sources": [{"relativePath": "a.png", "sizeBytes": 19}]}},
                wire | {"selection": expected | {"sources": [expected["sources"][0] | {"sizeBytes": True}]}},
                wire | {"selection": expected | {"sources": [expected["sources"][0] | {"sizeBytes": "19"}]}},
                wire | {"selection": expected | {"mode": "DISCOVER_CURRENT"}}):
            with self.subTest(malformed=malformed), self.assertRaises(ValueError):
                StageImportRequest.from_wire(malformed)

    def test_observed_rejection_is_distinct_from_unattempted_sources(self):
        job = str(uuid4())
        code = StageDiscoveryFailureCode.STAGE_SOURCE_VERSION_CHANGED
        status = {"importId": job, "requestedSources": 2, "discoveredSources": 0, "state": "FAILED",
                  "manifestSha256": None, "failureCode": code.value}
        pending = _observation(0, "a.png", "DISCOVERY_PENDING")
        rejected = _observation(1, "b.png", "DISCOVERY_PENDING") | {"discoveryFailureCode": code.value}
        valid = {"status": status, "offset": 0, "nextOffset": None, "sources": [pending, rejected]}
        page = StageImportSourcePage.from_wire(valid, job, 0, 2)
        self.assertIsNone(page.sources[0].discovery_failure_code)
        self.assertIs(page.sources[1].discovery_failure_code, code)
        self.assertIsNone(page.sources[1].source_sha256)
        self.assertIsNone(page.sources[1].size_bytes)
        malformed = (
            valid | {"sources": [pending, rejected | {"discoveryFailureCode": None}]},
            valid | {"sources": [pending | {"discoveryFailureCode": code.value}, rejected]},
            valid | {"sources": [pending, rejected | {"discoveryFailureCode": "UNKNOWN"}]},
            valid | {"sources": [pending, {k: v for k, v in rejected.items() if k != "discoveryFailureCode"}]},
            valid | {"sources": [pending, rejected | {"discoveryFailureCode": "STAGE_SOURCE_SIZE_MISMATCH"}]},
            valid | {"status": status | {"state": "DISCOVERING", "failureCode": None}},
            valid | {"status": status | {"manifestSha256": "a" * 64}},
            valid | {"sources": [pending, _observation(1, "b.png", "DISCOVERED")
                                | {"discoveryFailureCode": code.value}],
                     "status": status | {"discoveredSources": 1}},
        )
        for body in malformed:
            with self.subTest(body=body), self.assertRaises(ProtocolError):
                StageImportSourcePage.from_wire(body, job, 0, 2)

    def test_missing_immutable_version_is_a_distinct_positive_rejection(self):
        job = str(uuid4())
        code = StageDiscoveryFailureCode.STAGE_SOURCE_IMMUTABLE_VERSION_UNAVAILABLE
        status = {"importId": job, "requestedSources": 2, "discoveredSources": 0, "state": "FAILED",
                  "manifestSha256": None, "failureCode": code.value}
        rejected = _observation(0, "a.png", "DISCOVERY_PENDING") | {"discoveryFailureCode": code.value}
        pending = _observation(1, "b.png", "DISCOVERY_PENDING")
        page = {"status": status, "offset": 0, "nextOffset": None, "sources": [rejected, pending]}
        decoded = StageImportSourcePage.from_wire(page, job, 0, 2)
        self.assertIs(decoded.sources[0].discovery_failure_code, code)
        self.assertIsNone(decoded.sources[0].source_sha256)
        self.assertIsNone(decoded.sources[0].size_bytes)
        self.assertIsNone(decoded.sources[1].discovery_failure_code)
        with self.assertRaises(ProtocolError):
            StageImportSourcePage.from_wire(page | {"status": status | {"manifestSha256": "a" * 64}}, job, 0, 2)

    def test_terminal_rejection_enumeration_is_exact_across_all_4096_paths(self):
        job = str(uuid4())
        code = StageDiscoveryFailureCode.STAGE_SOURCE_SIZE_MISMATCH
        fixture = CoordinatorFixture()
        calls = []
        status = {"importId": job, "requestedSources": 4096, "discoveredSources": 0, "state": "FAILED",
                  "manifestSha256": None, "failureCode": code.value}
        rejected_ordinals = {257}

        def response(method, path, body):
            self.assertEqual(method, "GET")
            self.assertIsNone(body)
            from urllib.parse import parse_qs, urlsplit
            query = parse_qs(urlsplit(path).query)
            offset, limit = int(query["offset"][0]), int(query["limit"][0])
            calls.append((offset, limit))
            rows = []
            for ordinal in range(offset, min(offset + limit, 4096)):
                row = _observation(ordinal, f"media/{ordinal:04d}", "DISCOVERY_PENDING")
                if ordinal in rejected_ordinals:
                    row["discoveryFailureCode"] = code.value
                rows.append(row)
            return 200, {"status": status, "offset": offset,
                         "nextOffset": offset + limit if offset + limit < 4096 else None, "sources": rows}

        fixture.override = response
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            stage = StageClient(client)
            rows = list(stage.iter_sources(job, page_size=128))
            self.assertEqual(len(rows), 4096)
            self.assertEqual([(r.ordinal, r.discovery_failure_code) for r in rows if r.discovery_failure_code],
                             [(257, code)])
            self.assertEqual(calls, [(offset, 128) for offset in range(0, 4096, 128)])
            rejected_ordinals.clear()
            with self.assertRaisesRegex(ProtocolError, "single observed rejection"):
                list(stage.iter_sources(job, page_size=128))
            rejected_ordinals.update({257, 512})
            with self.assertRaisesRegex(ProtocolError, "more than one"):
                list(stage.iter_sources(job, page_size=128))

    def test_live_rejection_may_be_in_an_already_consumed_page(self):
        job = str(uuid4())
        code = StageDiscoveryFailureCode.STAGE_SOURCE_VERSION_CHANGED.value
        fixture = CoordinatorFixture()
        calls = []

        def response(method, path, body):
            first = "offset=0" in path
            calls.append(path)
            status = {"importId": job, "requestedSources": 2, "discoveredSources": 0,
                      "state": "DISCOVERING" if first else "FAILED", "manifestSha256": None,
                      "failureCode": None if first else code}
            return 200, {"status": status, "offset": 0 if first else 1,
                         "nextOffset": 1 if first else None, "sources": [
                             _observation(0 if first else 1, "a.png" if first else "b.png", "DISCOVERY_PENDING")]}

        fixture.override = response
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            rows = list(StageClient(client).iter_sources(job, page_size=1))
            self.assertEqual([r.relative_path for r in rows], ["a.png", "b.png"])
            self.assertTrue(all(r.discovery_failure_code is None for r in rows))
            self.assertEqual(len(calls), 2)  # No implicit re-read of already consumed pages.

    def test_exact_stage_paths_match_canonical_signed_head_admission(self):
        stable = ("folder/a b.png", "\u00a0", "tail\u00a0", "emoji/\U0001f600.png")
        selection = StageSourceSelection.discover_current(stable)
        self.assertEqual({source.relative_path for source in selection.sources}, set(stable))
        for path in (" leading.png", "trailing.png ", " ", "\u2003", "\ud800",
                     "a\udfff", "a\u0085", "foo//bar", "foo/../bar", "a%20b"):
            with self.subTest(path=repr(path)), self.assertRaises(ValueError):
                StageSource(path)
        for version in ("\ud800", "invalid\udfff", "bad\u0085"):
            with self.subTest(version=repr(version)), self.assertRaises(ValueError):
                StageSource("a.png", version, 1)

    def test_invalid_paths_or_ids_rejected_locally(self):
        ids = [str(uuid4()) for _ in range(3)]
        for paths in ((), ("a", "a"), ("../file",), ("/absolute",), (["nested"],), "string", iter(["a.png"]), ["a.png"] * 4097):
            with self.subTest(paths=paths), self.assertRaises(ValueError):
                StageImportRequest.discover_current(*ids, paths)
        with self.assertRaises(ValueError):
            StageImportRequest.discover_current("not-id", ids[1], ids[2], ("a",))


def _observation(ordinal, path, phase):
    result = {"ordinal": ordinal, "relativePath": path, "phase": phase, "discoveryFailureCode": None}
    if phase != "DISCOVERY_PENDING":
        result.update(sourceSha256="d" * 64, sizeBytes=7)
    if phase in ("VERIFIED", "JOINED", "PUBLISHED"):
        result.update(contentSha256="c" * 64, mimeType="image/png")
    return result
