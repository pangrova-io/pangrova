"""Actual HTTP Stage job contract fixture, not a deployed importer."""

import unittest
from uuid import uuid4

from pangrova import Client, ProtocolError
from pangrova.stage import StageClient, StageImportRequest
from test_client import CoordinatorFixture, coordinator


class StageClientTest(unittest.TestCase):
    def test_exact_request_and_status_and_cancel(self):
        request = StageImportRequest(str(uuid4()), str(uuid4()), str(uuid4()), ("a.png", "folder/b.pdf"))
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
        request = StageImportRequest(str(uuid4()), str(uuid4()), str(uuid4()), ("a.png",))
        fixture = CoordinatorFixture()
        fixture.override = lambda *_: (200, {"importId": request.import_id, "state": "FAILED",
                                             "requestedSources": 1, "discoveredSources": 1,
                                             "manifestSha256": None, "failureCode": "STAGE_CHILD_WRITE_FAILED"})
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            result = StageClient(client).wait(request.import_id)
            self.assertTrue(result.terminal)
            self.assertEqual(result.failure_code, "STAGE_CHILD_WRITE_FAILED")

    def test_incomplete_publication_not_success(self):
        request = StageImportRequest(str(uuid4()), str(uuid4()), str(uuid4()), ("a.png",))
        fixture = CoordinatorFixture()
        fixture.override = lambda *_: (202, {"importId": request.import_id, "requestedSources": 1,
                                             "discoveredSources": 0, "state": "PUBLISHED", "manifestSha256": None})
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            with self.assertRaisesRegex(ProtocolError, "complete source evidence"):
                StageClient(client).submit_import(request)

    def test_malformed_structured_state_is_protocol_error(self):
        request = StageImportRequest(str(uuid4()), str(uuid4()), str(uuid4()), ("a.png",))
        fixture = CoordinatorFixture()
        fixture.override = lambda *_: (202, {"importId": request.import_id, "state": []})
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            with self.assertRaises(ProtocolError):
                StageClient(client).submit_import(request)

    def test_invalid_paths_or_ids_rejected_locally(self):
        ids = [str(uuid4()) for _ in range(3)]
        for paths in ((), ("a", "a"), ("../file",), ("/absolute",), (["nested"],), "string"):
            with self.subTest(paths=paths), self.assertRaises(ValueError):
                StageImportRequest(*ids, paths)
        with self.assertRaises(ValueError):
            StageImportRequest("not-id", ids[1], ids[2], ("a",))
