"""Ordinary snapshot completion lifecycle without the optional Arrow runtime."""

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit

from pangrova import Client
from pangrova.dataset import DatasetRangeExpired, DatasetSourceVersion, SnapshotDatasetManifest, _check_expiry
from pangrova.dataset_client import open_snapshot_dataset
from pangrova.errors import ProtocolError
from pangrova.models import QueryStatus, ResultEndpoint
from test_client import CoordinatorFixture, coordinator


class SnapshotCloseLifecycleTest(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2030, 1, 1, tzinfo=timezone.utc)
        self.expiry = self.now + timedelta(minutes=1)
        self.manifest = SnapshotDatasetManifest("lake", "training", "samples", 7, "a" * 64, "b" * 64,
            ("id",), int((self.now + timedelta(hours=1)).timestamp() * 1000),
            (DatasetSourceVersion("lake.raw.samples", "iceberg", "3"),))
        self.events = []
        self.observed = []
        self.finished = True
        self.advance_on_close = False
        self.query_timeout = 60
        self.endpoint = {"host": "localhost", "port": 9876, "protocol": "grpc+tls", "ticket": "fixture-first"}
        self.terminal_endpoint = self.endpoint
        self.flight_closes = 0

    def _request_json(self, method, path, **kwargs):
        self.events.append(method)
        if method == "POST":
            return 200, {"readId": "original-read", "manifestSha256": self.manifest.manifest_sha256,
                "admissionDeadlineEpochMs": int(self.expiry.timestamp() * 1000), "resultEndpoint": self.endpoint}
        self.assertEqual(path, "/v1/training-datasets/reads/original-read")
        self.assertEqual(kwargs["accepted"], (204,))
        if self.advance_on_close:
            self.now = self.expiry
        return 204, {}

    @contextmanager
    def stream(self, client, read_id, endpoint, expiry, deadline):
        self.assertEqual(read_id, "original-read")
        yield SimpleNamespace(schema=SimpleNamespace(names=["id"]),
            terminal_status=SimpleNamespace(state="FINISHED") if self.finished else None)

    def check(self, expiry):
        self.observed.append((expiry, tuple(self.events)))
        _check_expiry(expiry, lambda: self.now)

    def read(self):
        with patch("pangrova.dataset_client._open_dataset_query_stream", self.stream), \
                patch("pangrova.dataset_client._check_expiry", self.check):
            with open_snapshot_dataset(self, self.manifest, timeout=60):
                pass

    def _resume_dataset_query(self, read_id, endpoint_wire):
        self.assertEqual(read_id, "original-read")
        self.assertEqual(endpoint_wire, self.endpoint)
        return SimpleNamespace(query_id="original-read", _wait_deadline=self.terminal)

    def terminal(self, target, deadline):
        self.assertEqual(target, "TERMINAL")
        endpoint = self.terminal_endpoint
        return QueryStatus.from_wire({"query_id": "original-read", "state": "FINISHED",
            "result_disposition": "NONE" if endpoint is None else "STREAM",
            "result_endpoint": endpoint, "version": 3, "drained": True})

    class EmptyFlight:
        schema = SimpleNamespace(names=["id"])

        def __next__(self):
            raise StopIteration

    @contextmanager
    def open_result(self, endpoint, *, timeout):
        self.assertEqual(endpoint, ResultEndpoint.from_wire(self.endpoint))
        self.assertGreater(timeout, 0)
        try:
            yield self.EmptyFlight()
        finally:
            self.flight_closes += 1

    def test_exact_live_flight_completion_is_required_before_publishing_terminal_status(self):
        for endpoint in (self.endpoint, self.endpoint | {"ticket": "fixture-second"}, None):
            with self.subTest(matches=endpoint == self.endpoint):
                self.events.clear()
                before = self.flight_closes
                self.terminal_endpoint = endpoint
                with patch("pangrova.dataset_client._check_expiry", self.check):
                    with open_snapshot_dataset(self, self.manifest, timeout=60) as stream:
                        if endpoint == self.endpoint:
                            with self.assertRaises(StopIteration):
                                next(stream)
                            self.assertEqual(stream.terminal_status.version, 3)
                        else:
                            with self.assertRaisesRegex(
                                    ProtocolError, "completion differs from its admitted Flight result"):
                                next(stream)
                            self.assertIsNone(stream.terminal_status)
                self.assertEqual(self.flight_closes, before + 1)
                self.assertEqual(self.events, ["POST", "DELETE"])

    def test_live_dataset_completion_preserves_session_and_releases_original_read(self):
        fixture = CoordinatorFixture()
        fixture.query_id = "original-read"
        fixture.state = "FINISHED"
        fixture.disposition = "STREAM"
        fixture.version = 3
        fixture.drained = True
        open_path = "/v1/training-datasets/lake/training/samples/versions/7/open-snapshot"
        state_path = "/v1/query/original-read/state"
        close_path = "/v1/training-datasets/reads/original-read"
        self.expiry = datetime.now(timezone.utc) + timedelta(minutes=1)
        admission = {"readId": fixture.query_id, "manifestSha256": self.manifest.manifest_sha256,
            "admissionDeadlineEpochMs": int(self.expiry.timestamp() * 1000), "resultEndpoint": self.endpoint}

        def respond(method, path, body):
            route = urlsplit(path).path
            if method == "POST" and route == open_path:
                return 200, admission
            if method == "GET" and route == state_path:
                return 200, fixture.status() | {"result_endpoint": self.endpoint}
            if method == "DELETE" and route == close_path:
                return 204, None
            return 404, {"message": "unknown route"}

        fixture.override = respond
        with coordinator(fixture) as url, Client(url, allow_insecure=True, catalog="lake") as client, \
                patch.object(client, "open_result", self.open_result):
            with open_snapshot_dataset(client, self.manifest, timeout=60) as stream:
                self.assertIsNone(stream.terminal_status)
                with self.assertRaises(StopIteration):
                    next(stream)
                self.assertEqual(stream.terminal_status.endpoint, ResultEndpoint.from_wire(self.endpoint))
            self.assertEqual(client.session_properties, {"catalog": "lake"})
        self.assertEqual(self.flight_closes, 1)
        self.assertEqual([(method, urlsplit(path).path) for method, path, _, _ in fixture.requests],
                         [("POST", open_path), ("GET", state_path), ("DELETE", close_path)])

    def test_successful_eof_checks_original_expiry_after_exact_close(self):
        self.read()
        self.assertEqual(self.events, ["POST", "DELETE"])
        self.assertEqual(self.observed[-1], (self.expiry, ("POST", "DELETE")))

    def test_completed_snapshot_reports_normal_expiry_during_close(self):
        self.advance_on_close = True
        with self.assertRaises(DatasetRangeExpired):
            self.read()
        self.assertEqual(self.events, ["POST", "DELETE"])

    def test_early_exit_preserves_ordinary_close_without_claiming_completion(self):
        self.finished = False
        self.advance_on_close = True
        self.read()
        self.assertEqual(self.events, ["POST", "DELETE"])
        self.assertEqual(len(self.observed), 1)


if __name__ == "__main__":
    unittest.main()
