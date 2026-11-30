"""Real local HTTP/Flight protocol fixture; not a Pangrova server acceptance test."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Thread
import unittest

import pyarrow as pa
import pyarrow.flight as flight

from pangrova.client import Client
from pangrova.errors import ProtocolError, RequestError
from pangrova.training import TrainingCheckpoint, TrainingRangeExpired, TrainingSpec, iter_training_shard
from pangrova.training_client import TrainingClientReader, get_training_manifest


class FixtureFlight(flight.FlightServerBase):
    def __init__(self):
        super().__init__(location="grpc://127.0.0.1:0")
        self.calls = 0
        self.rows = [0, 1, 2]

    def do_get(self, context, ticket):
        self.calls += 1
        if ticket.ticket != b"fixture-range-ticket":
            raise ValueError("unexpected fixture ticket")
        batches = [pa.record_batch({"id": self.rows[:2]}), pa.record_batch({"id": self.rows[2:]})]
        return flight.RecordBatchStream(pa.Table.from_batches(batches))


class FixtureRest:
    def __init__(self, flight_server):
        self.flight_server = flight_server
        self.events = []
        now = datetime.now(timezone.utc)
        self.retention = int((now + timedelta(minutes=10)).timestamp() * 1000)
        self.read_expiry = int((now + timedelta(minutes=2)).timestamp() * 1000)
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
                if self.path != "/v1/training-datasets/open-range":
                    self._send(404, {"code": "NOT_FOUND"})
                    return
                self._send(200, {"range": dict(body) | owner.echo_changes, "readId": "fixture-read-1",
                                 "expiresAtEpochMs": owner.read_expiry,
                                 "resultEndpoint": {"host": "127.0.0.1", "port": owner.flight_server.port,
                                                    "ticket": "fixture-range-ticket", "protocol": "grpc"}})

            def do_DELETE(self):
                owner.events.append(("DELETE", self.path))
                if self.path == "/v1/training-datasets/reads/fixture-read-1":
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

    def client(self):
        return Client(f"http://127.0.0.1:{self.http.server_port}", allow_insecure=True)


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
        self.assertEqual([x[0] for x in self.rest.events], ["GET", "POST", "DELETE"])
        body = self.rest.events[1][2]
        self.assertEqual(body, {"catalog": "lake", "schema": "training", "name": "samples", "version": 7,
                               "manifestSha256": "a" * 64, "split": "all", "epoch": 0,
                               "orderVersion": "artifact-manifest-order-v1", "start": 0, "stop": 3,
                               "columns": ["id"]})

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
        self.assertEqual([x[0] for x in self.rest.events], ["GET", "POST", "DELETE"])
        self.assertEqual(checkpoint.positions, (0,))

        self.rest.echo_changes = {"manifestSha256": "f" * 64}
        with self.assertRaisesRegex(ProtocolError, "exact immutable range") as primary:
            list(iter_training_shard(spec, checkpoint, 0, 0, reader))
        self.assertIsInstance(primary.exception.__cause__, RequestError)
        self.assertEqual(primary.exception.__cause__.status, 503)
        self.assertEqual([x[0] for x in self.rest.events], ["GET", "POST", "DELETE", "POST", "DELETE"])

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
