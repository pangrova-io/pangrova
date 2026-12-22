"""Ordinary SQL export over real TLS REST and Arrow Flight, not cluster acceptance."""

from hashlib import sha256
from io import BytesIO, RawIOBase
from pathlib import Path
from tempfile import TemporaryFile
import unittest

import pyarrow as pa

from pangrova import Client
from test_client import CoordinatorFixture, coordinator
from test_flight import result_server, streaming_status


class ShortSink(RawIOBase):
    def __init__(self, destination):
        super().__init__()
        self.destination = destination
        self.short_writes = 0

    def writable(self):
        return True

    def write(self, data):
        count = self.destination.write(memoryview(data)[:65536])
        if count < len(data):
            self.short_writes += 1
        return count


class StoppedSink(RawIOBase):
    """An application destination that cannot complete its ordinary next write."""

    def __init__(self):
        super().__init__()
        self.bytes_written = 0

    def writable(self):
        return True

    def write(self, data):
        if self.bytes_written >= 128:
            raise OSError("local destination stopped")
        count = min(len(data), 128 - self.bytes_written)
        self.bytes_written += count
        return count


class QueryExportTest(unittest.TestCase):
    def setUp(self):
        tls = Path(__file__).resolve().parents[3] / (
            "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls")
        self.cert = tls / "localhost-cert.pem"
        self.key = tls / "localhost-key.pem"
        self.flight_tls = (self.cert.read_bytes(), self.key.read_bytes())

    def client(self, url):
        return Client(url, token="query-export-token", ca_file=str(self.cert),
                      flight_ca_file=str(self.cert))

    @staticmethod
    def fixture(server):
        fixture = CoordinatorFixture()

        def response(method, path, body):
            if path == "/v1/query/submit":
                return 200, fixture.receipt(body)
            if path.endswith("/cancel"):
                return 202, {"query_id": fixture.query_id, "outcome": "CANCEL_ACCEPTED", "cancelled": True}
            status = streaming_status(fixture, server)
            status["result_endpoint"].update(host="localhost", protocol="grpc+tls")
            return 200, status

        fixture.override = response
        return fixture

    def test_large_binary_and_short_synchronous_sink_preserve_exact_batches(self):
        with result_server(self.flight_tls) as server:
            schema = pa.schema([pa.field("id", pa.int64()), pa.field("media", pa.binary(),
                               metadata={b"mime": b"application/octet-stream"})],
                               metadata={b"dataset": b"training"})
            server.schema = schema
            server.batches = [
                pa.record_batch([[2**53 + i], [bytes((i + 1,)) * (4 * 1024 * 1024)]], schema=schema)
                for i in range(3)
            ]
            expected = [(2**53 + i, sha256(bytes((i + 1,)) * (4 * 1024 * 1024)).digest())
                        for i in range(3)]
            fixture = self.fixture(server)
            with coordinator(fixture, (str(self.cert), str(self.key))) as url, self.client(url) as client:
                with client.submit("SELECT id, media FROM lake.training.samples") as query, TemporaryFile() as target:
                    sink = ShortSink(target)
                    self.assertEqual(query.export_arrow_ipc(sink, timeout=15), 3)
                    self.assertFalse(sink.closed)
                    self.assertFalse(target.closed)
                    self.assertGreater(sink.short_writes, 0)
                    target.flush()
                    target.seek(0)
                    actual = []
                    with pa.ipc.open_stream(target) as reader:
                        self.assertTrue(reader.schema.equals(schema, check_metadata=True))
                        for batch in reader:
                            self.assertEqual(batch.num_rows, 1)
                            actual.append((batch.column("id")[0].as_py(),
                                           sha256(batch.column("media")[0].as_buffer()).digest()))
                    self.assertEqual(actual, expected)
                self.assertEqual(client._streams, set())
            self.assertEqual(server.tickets, [b"opaque-ticket"])
            self.assertTrue(any("until=TERMINAL" in request[1] for request in fixture.requests))
            self.assertFalse(any(request[1].endswith("/cancel") for request in fixture.requests))

    def test_export_abandonment_requests_existing_query_cancel(self):
        with result_server(self.flight_tls) as server:
            fixture = self.fixture(server)
            with coordinator(fixture, (str(self.cert), str(self.key))) as url, self.client(url) as client:
                query = client.submit("SELECT id FROM lake.training.samples")
                sink = StoppedSink()
                with self.assertRaisesRegex(OSError, "local destination stopped"):
                    query.export_arrow_ipc(sink)
                self.assertFalse(sink.closed)
                self.assertEqual(client._streams, set())
                query.close()
            self.assertEqual(server.tickets, [b"opaque-ticket"])
            self.assertEqual(sum(r[1].endswith("/cancel") for r in fixture.requests), 1)

    def test_empty_stream_retains_schema_and_resultless_writes_no_stream(self):
        with result_server(self.flight_tls) as server:
            server.batches = []
            fixture = self.fixture(server)
            with coordinator(fixture, (str(self.cert), str(self.key))) as url, self.client(url) as client:
                output = BytesIO()
                with client.submit("SELECT id FROM lake.training.empty") as query:
                    self.assertEqual(query.export_arrow_ipc(output), 0)
                self.assertFalse(output.closed)
                output.seek(0)
                with pa.ipc.open_stream(output) as reader:
                    self.assertEqual(reader.schema, server.schema)
                    self.assertEqual(list(reader), [])
        fixture = CoordinatorFixture()
        fixture.state = "FINISHED"
        fixture.drained = True
        with coordinator(fixture, (str(self.cert), str(self.key))) as url, self.client(url) as client:
            output = BytesIO()
            with client.submit("CREATE TABLE scratch (id BIGINT)") as query:
                self.assertEqual(query.export_arrow_ipc(output), 0)
            self.assertFalse(output.closed)
            self.assertEqual(output.getvalue(), b"")


if __name__ == "__main__":
    unittest.main()
