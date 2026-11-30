"""Real local HTTP/Flight protocol fixture; not a Pangrova server acceptance test."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Thread
from time import sleep
import unittest

import pyarrow as pa
import pyarrow.flight as flight

from pangrova.client import Client
from pangrova.errors import ProtocolError, RequestError
from pangrova.training import TrainingCheckpoint, TrainingRangeExpired, TrainingReadError, TrainingReadRequest, TrainingSpec, iter_training_shard
from pangrova.training_client import TrainingClientReader, get_training_manifest, open_training_range


class FixtureFlight(flight.FlightServerBase):
    def __init__(self):
        super().__init__(location="grpc://127.0.0.1:0")
        self.calls = 0
        self.rows = [0, 1, 2]
        self.extra_rows = []

    def do_get(self, context, ticket):
        self.calls += 1
        prefix, start, stop = ticket.ticket.decode().split(":")
        if prefix != "fixture-range-ticket":
            raise ValueError("unexpected fixture ticket")
        values = self.rows[int(start):int(stop)] + self.extra_rows
        batches = [pa.record_batch({"id": values[index:index + 2]}) for index in range(0, len(values), 2)]
        return flight.RecordBatchStream(pa.Table.from_batches(batches))


class FixtureRest:
    def __init__(self, flight_server):
        self.flight_server = flight_server
        self.events = []
        self.authorizations = []
        self.opened = 0
        self.segments = [(0, 3, 1024)]
        self.plan_changes = {}
        self.plan_echo_changes = {}
        now = datetime.now(timezone.utc)
        self.retention = int((now + timedelta(minutes=10)).timestamp() * 1000)
        self.read_expiry = int((now + timedelta(minutes=2)).timestamp() * 1000)
        self.read_expiry_overrides = {}
        self.manifest = {
            "catalog": "lake", "schema": "training", "name": "samples", "version": 7,
            "state": "PUBLISHED", "manifestSha256": "a" * 64, "schemaSha256": "b" * 64,
            "columns": ["id", "label"], "splitRowCounts": {"all": 3},
            "orderVersion": "artifact-manifest-order-v1", "epoch": 0,
            "retentionUntilEpochMs": self.retention,
        }
        self.echo_changes = {}
        self.close_status = 204
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass

            def _send(self, code, value=None):
                data = b"" if value is None else json.dumps(value).encode()
                self.send_response(code)
                self.send_header("Content-Length", str(len(data)))
                if data:
                    self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self):
                owner.events.append(("GET", self.path))
                if self.path != "/v1/training-datasets/lake/training/samples/versions/7":
                    self._send(404, {"code": "NOT_FOUND"})
                else:
                    self._send(200, owner.manifest)

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                owner.events.append(("POST", self.path, body))
                owner.authorizations.append((self.path, self.headers.get("Authorization")))
                if self.path == "/v1/training-datasets/next-page":
                    start, stop = body["start"], body["stop"]
                    page_stop, full_bytes, count = start, 0, 0
                    for segment_start, segment_stop, size in owner.segments:
                        if segment_stop <= start or segment_start >= stop:
                            continue
                        if full_bytes + size > 64 * 1024 * 1024 or count >= 256:
                            break
                        full_bytes += size
                        count += 1
                        page_stop = min(stop, segment_stop)
                    self._send(200, {"range": dict(body) | owner.plan_echo_changes,
                                     "pageStop": page_stop, "fullObjectBytes": full_bytes,
                                     "objectCount": count} | owner.plan_changes)
                    return
                if self.path != "/v1/training-datasets/open-range":
                    self._send(404, {"code": "NOT_FOUND"})
                    return
                owner.opened += 1
                ticket = f'fixture-range-ticket:{body["start"]}:{body["stop"]}'
                self._send(200, {"range": dict(body) | owner.echo_changes, "readId": f"fixture-read-{owner.opened}",
                                 "expiresAtEpochMs": owner.read_expiry_overrides.get(owner.opened, owner.read_expiry),
                                 "resultEndpoint": {"host": "127.0.0.1", "port": owner.flight_server.port,
                                                    "ticket": ticket, "protocol": "grpc"}})

            def do_DELETE(self):
                owner.events.append(("DELETE", self.path))
                owner.authorizations.append((self.path, self.headers.get("Authorization")))
                if self.path.startswith("/v1/training-datasets/reads/fixture-read-"):
                    self._send(owner.close_status, None if owner.close_status == 204 else {"code": "CLOSE_FAILED"})
                else:
                    self._send(404, {"code": "NOT_FOUND"})

        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = Thread(target=self.http.serve_forever)
        self.thread.start()

    def close(self):
        self.http.shutdown()
        self.http.server_close()
        self.thread.join()

    def client(self, token=None):
        return Client(f"http://127.0.0.1:{self.http.server_port}", token=token, allow_insecure=True)


class TrainingClientTest(unittest.TestCase):
    def setUp(self):
        self.flight_server = FixtureFlight()
        self.flight_thread = Thread(target=self.flight_server.serve)
        self.flight_thread.start()
        self.addCleanup(self._close_flight)
        self.rest = FixtureRest(self.flight_server)
        self.addCleanup(self.rest.close)

    def _close_flight(self):
        self.flight_server.shutdown()
        self.flight_thread.join()

    def _spec(self):
        with self.rest.client() as client:
            manifest = get_training_manifest(client, "lake", "training", "samples", 7)
        return TrainingSpec(manifest, "all", ("id",))

    def test_exact_manifest_read_and_close_intent_via_real_http_flight(self):
        spec = self._spec()
        checkpoint = TrainingCheckpoint.initial(spec)
        reader = TrainingClientReader(self.rest.client)
        batches = list(iter_training_shard(spec, checkpoint, 0, 0, reader, prefetch_batches=0))
        self.assertEqual([x for b in batches for x in b.payload.column("id").to_pylist()], [0, 1, 2])
        for batch in batches:
            checkpoint = checkpoint.acknowledge(batch.cursor)
        self.assertEqual(checkpoint.positions, (3,))
        self.assertEqual(self.flight_server.calls, 1)
        self.assertEqual([x[0] for x in self.rest.events], ["GET", "POST", "POST", "DELETE"])
        body = self.rest.events[1][2]
        self.assertEqual(body, {"catalog": "lake", "schema": "training", "name": "samples", "version": 7,
                               "manifestSha256": "a" * 64, "split": "all", "epoch": 0,
                               "orderVersion": "artifact-manifest-order-v1", "start": 0, "stop": 3,
                               "columns": ["id"]})

    def test_direct_range_rejects_short_stream_and_closes_exact_read(self):
        spec = self._spec()
        self.flight_server.rows = [0, 1]
        request = TrainingReadRequest(spec.manifest, "all", 0, 0, 3, ("id",))
        with self.rest.client() as client:
            with self.assertRaisesRegex(TrainingReadError, "ended before the exact requested range"):
                with open_training_range(client, request) as session:
                    # Already delivered prefix is not recalled; incomplete page
                    # cannot pass clean EOF as successful completion.
                    stream = iter(session.batches)
                    self.assertEqual(next(stream).column("id").to_pylist(), [0, 1])
                    next(stream)
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-1"))

    def test_direct_range_withholds_final_batch_when_flight_has_extra_rows(self):
        spec = self._spec()
        self.flight_server.extra_rows = [999]
        request = TrainingReadRequest(spec.manifest, "all", 0, 0, 2, ("id",))
        with self.rest.client() as client:
            with self.assertRaisesRegex(TrainingReadError, "contains extra rows"):
                with open_training_range(client, request) as session:
                    # First matching-size final batch must not be exposed if
                    # its exact EOF probe discovers an unexpected next batch.
                    next(session.batches)
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-1"))

    def test_direct_range_rejects_expiry_before_batch_delivery(self):
        spec = self._spec()
        self.rest.read_expiry = int((datetime.now(timezone.utc) + timedelta(seconds=2)).timestamp() * 1000)
        request = TrainingReadRequest(spec.manifest, "all", 0, 0, 3, ("id",))
        with self.rest.client() as client:
            with self.assertRaises(TrainingRangeExpired):
                with open_training_range(client, request) as session:
                    remaining = (session.expires_at - datetime.now(timezone.utc)).total_seconds()
                    sleep(max(0, remaining) + 0.02)
                    next(session.batches)
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-1"))

    def test_interrupted_flight_read_closes_exact_read_id(self):
        spec = self._spec()
        checkpoint = TrainingCheckpoint.initial(spec)
        stream = iter_training_shard(spec, checkpoint, 0, 0, TrainingClientReader(self.rest.client), prefetch_batches=0)
        batch = next(stream)
        self.assertEqual(batch.payload.column("id").to_pylist(), [0, 1])
        stream.close()
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-1"))
        self.assertEqual(checkpoint.positions, (0,))

    def test_mismatched_echo_and_expiry_fail_before_flight_and_still_close_read(self):
        spec = self._spec()
        checkpoint = TrainingCheckpoint.initial(spec)
        reader = TrainingClientReader(self.rest.client)
        self.rest.echo_changes = {"manifestSha256": "f" * 64}
        with self.assertRaisesRegex(ProtocolError, "exact immutable range"):
            list(iter_training_shard(spec, checkpoint, 0, 0, reader))
        self.assertEqual(self.rest.events[-1][0], "DELETE")
        self.assertEqual(self.flight_server.calls, 0)
        self.rest.echo_changes = {}
        self.rest.read_expiry = int((datetime.now(timezone.utc) - timedelta(seconds=1)).timestamp() * 1000)
        with self.assertRaises(TrainingRangeExpired):
            list(iter_training_shard(spec, checkpoint, 0, 0, reader))
        self.assertEqual(self.rest.events[-1][0], "DELETE")
        self.assertEqual(self.flight_server.calls, 0)
        self.assertEqual(checkpoint.positions, (0,))
        self.rest.read_expiry = self.rest.retention + 1
        with self.assertRaisesRegex(ProtocolError, "retention"):
            list(iter_training_shard(spec, checkpoint, 0, 0, reader))
        self.assertEqual(self.rest.events[-1][0], "DELETE")

    def test_failed_close_preserves_diagnostic_without_retry_or_false_success(self):
        spec = self._spec()
        checkpoint = TrainingCheckpoint.initial(spec)
        reader = TrainingClientReader(self.rest.client)
        self.rest.close_status = 503
        stream = iter_training_shard(spec, checkpoint, 0, 0, reader, prefetch_batches=0)
        next(stream)
        with self.assertRaises(RequestError) as failure:
            stream.close()
        self.assertEqual(failure.exception.status, 503)
        self.assertEqual([x[0] for x in self.rest.events], ["GET", "POST", "POST", "DELETE"])
        self.assertEqual(checkpoint.positions, (0,))

        self.rest.echo_changes = {"manifestSha256": "f" * 64}
        with self.assertRaisesRegex(ProtocolError, "exact immutable range") as primary:
            list(iter_training_shard(spec, checkpoint, 0, 0, reader))
        self.assertIsInstance(primary.exception.__cause__, RequestError)
        self.assertEqual(primary.exception.__cause__.status, 503)
        self.assertEqual([x[0] for x in self.rest.events], ["GET", "POST", "POST", "DELETE", "POST", "POST", "DELETE"])

    def _configure_segments(self, rows, segments):
        self.flight_server.rows = list(range(rows))
        self.rest.manifest["splitRowCounts"] = {"all": rows}
        self.rest.segments = segments

    def test_uneven_manifest_pages_close_before_next_and_refresh_credentials(self):
        mib = 1024 * 1024
        self._configure_segments(11, [(0, 2, 40 * mib), (2, 5, 30 * mib),
                                      (5, 6, 20 * mib), (6, 11, 50 * mib)])
        spec = self._spec()
        checkpoint = TrainingCheckpoint.initial(spec)
        factories = []
        def connect():
            token = f"page-token-{len(factories) + 1}"
            factories.append(token)
            return self.rest.client(token=token)
        batches = list(iter_training_shard(spec, checkpoint, 0, 0,
                                           TrainingClientReader(connect), prefetch_batches=1))
        self.assertEqual([row for batch in batches for row in batch.payload.column("id").to_pylist()],
                         list(range(11)))
        for batch in batches:
            checkpoint = checkpoint.acknowledge(batch.cursor)
        self.assertEqual(checkpoint.positions, (11,))
        plans = [event[2] for event in self.rest.events if event[1] == "/v1/training-datasets/next-page"]
        opens = [event[2] for event in self.rest.events if event[1] == "/v1/training-datasets/open-range"]
        self.assertEqual([(p["start"], p["stop"]) for p in plans], [(0, 11), (2, 11), (6, 11)])
        self.assertEqual([(p["start"], p["stop"]) for p in opens], [(0, 2), (2, 6), (6, 11)])
        self.assertEqual([e[0] for e in self.rest.events], ["GET"] + ["POST", "POST", "DELETE"] * 3)
        self.assertEqual(factories, ["page-token-1", "page-token-2", "page-token-3"])
        self.assertEqual([token for _, token in self.rest.authorizations],
                         [f"Bearer page-token-{i}" for i in range(1, 4) for _ in range(3)])

    def test_interruption_inside_page_replans_from_durable_global_cursor(self):
        mib = 1024 * 1024
        self._configure_segments(9, [(0, 5, 50 * mib), (5, 9, 30 * mib)])
        spec = self._spec()
        checkpoint = TrainingCheckpoint.initial(spec)
        reader = TrainingClientReader(self.rest.client)
        stream = iter_training_shard(spec, checkpoint, 0, 0, reader, prefetch_batches=0)
        first = next(stream)
        self.assertEqual(first.payload.column("id").to_pylist(), [0, 1])
        checkpoint = checkpoint.acknowledge(first.cursor)
        stream.close()
        self.assertEqual(self.rest.events[-1][0], "DELETE")
        saved = TrainingCheckpoint.from_dict(checkpoint.to_dict())
        resumed = list(iter_training_shard(spec, saved, 0, 0, reader, prefetch_batches=0))
        self.assertEqual([row for batch in resumed for row in batch.payload.column("id").to_pylist()],
                         list(range(2, 9)))
        plans = [event[2] for event in self.rest.events if event[1] == "/v1/training-datasets/next-page"]
        opens = [event[2] for event in self.rest.events if event[1] == "/v1/training-datasets/open-range"]
        self.assertEqual([(p["start"], p["stop"]) for p in plans], [(0, 9), (2, 9), (5, 9)])
        self.assertEqual([(p["start"], p["stop"]) for p in opens], [(0, 5), (2, 5), (5, 9)])
        self.assertEqual(checkpoint.positions, (2,))  # no implicit acknowledgement

    def test_expired_later_page_is_closed_without_retry_then_resumes_acknowledged_cursor(self):
        mib = 1024 * 1024
        self._configure_segments(7, [(0, 2, 60 * mib), (2, 4, 60 * mib), (4, 7, 60 * mib)])
        spec = self._spec()
        checkpoint = TrainingCheckpoint.initial(spec)
        reader = TrainingClientReader(self.rest.client)
        self.rest.read_expiry_overrides[2] = int((datetime.now(timezone.utc) - timedelta(seconds=1)).timestamp() * 1000)
        stream = iter_training_shard(spec, checkpoint, 0, 0, reader, prefetch_batches=0)
        first = next(stream)
        self.assertEqual(first.payload.column("id").to_pylist(), [0, 1])
        checkpoint = checkpoint.acknowledge(first.cursor)
        with self.assertRaises(TrainingRangeExpired):
            next(stream)
        self.assertEqual(self.rest.opened, 2)
        self.assertEqual(self.flight_server.calls, 1)
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-2"))
        self.assertEqual(checkpoint.positions, (2,))
        self.rest.read_expiry_overrides.clear()
        resumed = list(iter_training_shard(spec, TrainingCheckpoint.from_dict(checkpoint.to_dict()),
                                            0, 0, reader, prefetch_batches=0))
        self.assertEqual([row for batch in resumed for row in batch.payload.column("id").to_pylist()],
                         list(range(2, 7)))
        self.assertEqual(self.flight_server.calls, 3)

    def test_invalid_page_echo_progress_or_bounds_never_opens_flight(self):
        spec = self._spec()
        checkpoint = TrainingCheckpoint.initial(spec)
        reader = TrainingClientReader(self.rest.client)
        for changes in ({"pageStop": 0}, {"pageStop": 4}, {"pageStop": True},
                        {"fullObjectBytes": 0}, {"fullObjectBytes": 64 * 1024 * 1024 + 1},
                        {"objectCount": 0}, {"objectCount": 257}, {"uri": "unexpected"}):
            with self.subTest(changes=changes):
                self.rest.plan_changes = changes
                with self.assertRaises(ProtocolError):
                    list(iter_training_shard(spec, checkpoint, 0, 0, reader))
                self.assertEqual(self.rest.events[-1][1], "/v1/training-datasets/next-page")
        self.rest.plan_changes = {}
        self.rest.plan_echo_changes = {"manifestSha256": "f" * 64}
        with self.assertRaisesRegex(ProtocolError, "exact immutable range"):
            list(iter_training_shard(spec, checkpoint, 0, 0, reader))
        self.assertEqual(self.rest.opened, 0)
        self.assertEqual(self.flight_server.calls, 0)

    def test_pending_or_changed_manifest_is_not_admitted(self):
        self.rest.manifest["state"] = "RETIRED"
        with self.assertRaisesRegex(ProtocolError, "not published"):
            self._spec()
        self.rest.manifest["state"] = "PUBLISHED"
        self.rest.manifest["version"] = 8
        with self.assertRaisesRegex(ProtocolError, "identity differs"):
            self._spec()
        self.assertEqual([x[0] for x in self.rest.events], ["GET", "GET"])


if __name__ == "__main__":
    unittest.main()
