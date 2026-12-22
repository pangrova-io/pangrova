"""One-shot merge admission and observation over the real Python HTTP transport."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone
import unittest

from pangrova import Client, ProtocolError, Query, RequestError
from pangrova.dataset import DatasetRangeExpired
from pangrova.dataset_history import RetainedHistory, submit_retained_history_base_merge
from test_client import CoordinatorFixture, coordinator


class MergeFixture(CoordinatorFixture):
    def __init__(self):
        super().__init__()
        self.query_id = "e9010842-988a-4fe4-b440-36e52b29d73b"
        self.accepted = self.receipt({}) | {"result_endpoint": None}
        self.code = 202
        self.applied_preferences = ("respond-async",)
        self.state = "FINISHED"
        self.drained = True

    def response(self, method, path, body):
        if path.endswith("/merge-base"):
            return self.code, self.accepted
        if path.endswith("/receipt-recovery"):
            return 200, {"query_id": self.query_id, "state": "FINISHED",
                         "result_disposition": "NONE", "drained": True}
        return super().response(method, path, body)


class BackgroundMergeTest(unittest.TestCase):
    def setUp(self):
        self.history = RetainedHistory("lake", "raw", "orders", 1, "a" * 64, ("event_id",),
                                       "b" * 64, datetime.now(timezone.utc) + timedelta(minutes=5), 2)
        self.fixture = MergeFixture()

    def test_acceptance_is_bound_to_the_original_ingress_and_recovery_never_resubmits(self):
        fixture = self.fixture
        with coordinator(fixture) as url:
            with Client(url, allow_insecure=True) as client:
                query = submit_retained_history_base_merge(client, self.history, idempotency_key="merge-1")
                self.assertIsInstance(query, Query)
                self.assertEqual(query.query_id, fixture.query_id)
                self.assertNotIn("test-route", repr(query))
                saved = query.receipt
                self.assertEqual(saved, fixture.accepted)
            self.assertEqual(len(fixture.requests), 1)
            method, path, headers, body = fixture.requests[0]
            self.assertEqual((method, path), ("POST",
                "/v1/training-datasets/lake/raw/orders/versions/1/retained-history/merge-base"))
            self.assertEqual(headers["Prefer"], "respond-async")
            self.assertEqual(headers["Idempotency-Key"], "merge-1")
            self.assertNotIn("X-Pangrova-Query-Route", headers)
            self.assertEqual(body, {"manifestSha256": self.history.manifest_sha256})
            fixture.recovery = True
            with Client(url, allow_insecure=True) as client:
                resumed = client.resume_query(saved)
                status = resumed.wait("DRAINED", timeout=5)
                self.assertEqual((status.query_id, status.state, status.disposition, status.drained),
                                 (fixture.query_id, "FINISHED", "NONE", True))
            self.assertEqual([request[0] for request in fixture.requests], ["POST", "GET", "GET"])
            self.assertEqual(fixture.requests[-1][1], "/v1/query/" + fixture.query_id + "/receipt-recovery")
            for _, _, headers, _ in fixture.requests[1:]:
                self.assertEqual(headers["X-Pangrova-Query-Route"], "test-route")

    def test_missing_wrong_or_duplicate_async_confirmation_never_replays(self):
        with coordinator(self.fixture) as url, Client(url, allow_insecure=True, max_retries=5) as client:
            for values in ((), ("return=minimal",), ("respond-async", "respond-async")):
                self.fixture.applied_preferences = values
                with self.assertRaises(ProtocolError):
                    submit_retained_history_base_merge(client, self.history, idempotency_key="merge-1")
            self.assertEqual(len(self.fixture.requests), 3)

    def test_unconfirmed_submission_has_no_automatic_replay(self):
        fixture = self.fixture
        with coordinator(fixture) as url, Client(url, allow_insecure=True, max_retries=5) as client:
            for status in (200, 503):
                fixture.code = status
                with self.assertRaises(RequestError) as problem:
                    submit_retained_history_base_merge(client, self.history, idempotency_key="key")
                self.assertEqual(problem.exception.status, status)
                self.assertNotIn("test-route", str(problem.exception))
            self.assertEqual(len(fixture.requests), 2)

    def test_reject_contradictory_or_unsigned_receipts_before_observing(self):
        fixture = self.fixture
        original = fixture.accepted
        owner = original["owner_endpoint"]
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            for change in ({"owner_endpoint": None}, {"owner_endpoint": owner | {"route_ticket": None}},
                           {"owner_endpoint": owner | {"route_ticket": "token bad"}},
                           {"owner_endpoint": owner | {"route_ticket": "a" * 4097}},
                           {"query_id": "not-a-query-id"}, {"state": "RUNNING"},
                           {"result_disposition": "NONE"}, {"result_endpoint": {}},
                           {"column_names": ["id"]}, {"unexpected": "field"}):
                fixture.accepted = original | change
                with self.assertRaises(ProtocolError) as problem:
                    submit_retained_history_base_merge(client, self.history, idempotency_key="key")
                self.assertNotIn("test-route", str(problem.exception))
            self.assertTrue(all(request[0] == "POST" for request in fixture.requests))

    def test_invalid_keys_or_ineligible_history_never_submit(self):
        with coordinator(self.fixture) as url, Client(url, allow_insecure=True) as client:
            for key in (None, "", " ", "a,b", "x" * 257, "a\nb"):
                with self.assertRaises(ValueError):
                    submit_retained_history_base_merge(client, self.history, idempotency_key=key)
            with self.assertRaises(ValueError):
                submit_retained_history_base_merge(client, replace(self.history, base_snapshot_id=3),
                                                   idempotency_key="key")
            expired = replace(self.history, retention_until=datetime.now(timezone.utc))
            with self.assertRaises(DatasetRangeExpired):
                submit_retained_history_base_merge(client, expired, idempotency_key="key")
            self.assertEqual(self.fixture.requests, [])
