"""Local wire-level HTTP + actual PyArrow Flight transport checks."""

from contextlib import contextmanager
from pathlib import Path
import threading
from time import sleep
import unittest

import pyarrow as pa
import pyarrow.flight as flight

from pangrova import Client, PangrovaError, ProtocolError, QueryError, ResultEndpoint
from test_client import CoordinatorFixture, coordinator


class FlightFixture(flight.FlightServerBase):
    def __init__(self, tls: tuple[bytes, bytes] | None = None):
        if tls is None:
            super().__init__("grpc://127.0.0.1:0")
        else:
            super().__init__("grpc+tls://127.0.0.1:0", tls_certificates=[tls])
        self.eof = threading.Event()
        self.tickets = []
        self.schema = pa.schema([("id", pa.int64())])
        self.batches = [pa.record_batch([pa.array([1, 2])], schema=self.schema),
                        pa.record_batch([pa.array([3])], schema=self.schema)]

    def do_get(self, context, ticket):
        self.tickets.append(ticket.ticket)
        def batches():
            yield from self.batches
            self.eof.set()
        return flight.GeneratorStream(self.schema, batches())


@contextmanager
def result_server(tls=None):
    server = FlightFixture(tls)
    try:
        yield server
    finally:
        server.shutdown()


def streaming_status(fixture, server, failed=False):
    status = fixture.status()
    status.update({"state": ("FAILED" if failed else "FINISHED") if server.eof.is_set() else "RUNNING",
                   "result_disposition": "STREAM",
                   "version": 2 if server.eof.is_set() else 1,
                   "drained": server.eof.is_set(),
                   "result_endpoint": {"host": "127.0.0.1", "port": server.port,
                                       "ticket": "opaque-ticket", "protocol": "grpc"}})
    if failed and server.eof.is_set():
        status["error"] = {"error_code": "QUERY_FAILED", "message": "fixture terminal failure"}
    return status


class FlightTest(unittest.TestCase):
    def test_query_stream_consumes_batches_then_confirms_terminal(self):
        fixture = CoordinatorFixture()
        with result_server() as server:
            def response(method, path, body):
                if path == "/v1/query/submit":
                    return 200, fixture.receipt(body)
                return 200, streaming_status(fixture, server)
            fixture.override = response
            with coordinator(fixture) as url, Client(url, token="token", allow_insecure=True) as client:
                query = client.submit("SELECT id FROM table")
                with query.batches() as batches:
                    self.assertEqual(batches.schema, server.schema)
                    self.assertEqual([b.column(0).to_pylist() for b in batches], [[1, 2], [3]])
                    self.assertEqual(batches.terminal_status.state, "FINISHED")
                self.assertEqual(server.tickets, [b"opaque-ticket"])
                self.assertEqual(client._streams, set())
                with self.assertRaises(PangrovaError):
                    query.batches()
        self.assertTrue(any("until=RESULT_OR_TERMINAL" in p for _, p, _, _ in fixture.requests))
        self.assertTrue(any("until=TERMINAL" in p for _, p, _, _ in fixture.requests))

    def test_terminal_failure_after_flight_eof_is_not_success(self):
        fixture = CoordinatorFixture()
        with result_server() as server:
            # Flight production can complete before the Coordinator sees the
            # completion. Publish terminal failure only when the client asks
            # for terminal status after reading the actual transport EOF.
            def response(method, path, body):
                if path == "/v1/query/submit":
                    return 200, fixture.receipt(body)
                if "until=TERMINAL" in path:
                    return 200, streaming_status(fixture, server, failed=True)
                status = streaming_status(fixture, server)
                status["state"] = "RUNNING"
                status["version"] = 1
                status["drained"] = False
                return 200, status
            fixture.override = response
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                query = client.submit("SELECT id FROM table")
                with query.batches() as stream:
                    self.assertEqual(next(stream).column(0).to_pylist(), [1, 2])
                    self.assertEqual(next(stream).column(0).to_pylist(), [3])
                    with self.assertRaises(QueryError) as ctx:
                        next(stream)
                    self.assertEqual(ctx.exception.state, "FAILED")
                    self.assertIsNone(stream.terminal_status)

    def test_early_close_never_claims_query_success(self):
        fixture = CoordinatorFixture()
        with result_server() as server:
            fixture.override = lambda method, path, body: (
                (200, fixture.receipt(body)) if path == "/v1/query/submit"
                else (200, streaming_status(fixture, server)))
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                query = client.submit("SELECT id FROM table")
                with query.batches() as stream:
                    self.assertEqual(next(stream).num_rows, 2)
                self.assertIsNone(stream.terminal_status)
                self.assertEqual(client._streams, set())
        self.assertFalse(any("until=TERMINAL" in p for _, p, _, _ in fixture.requests))

    def test_recovered_acceptance_stream_cannot_reopen_stale_ticket(self):
        fixture = CoordinatorFixture()
        with result_server() as server:
            receipt = fixture.receipt(None) | {"state": "RUNNING", "result_disposition": "STREAM",
                "result_endpoint": {"host": "127.0.0.1", "port": server.port,
                                    "ticket": "old-ticket", "protocol": "grpc"}}
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                query = client.resume_query(receipt)
                self.assertEqual(query.recover().disposition, "UNAVAILABLE")
                with self.assertRaisesRegex(PangrovaError, "unavailable"):
                    query.batches()
            self.assertEqual(server.tickets, [])

    def test_application_pause_obeys_query_deadline_and_closes(self):
        fixture = CoordinatorFixture()
        with result_server() as server:
            fixture.override = lambda method, path, body: (
                (200, fixture.receipt(body)) if path == "/v1/query/submit"
                else (200, streaming_status(fixture, server)))
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                with client.submit("SELECT id").batches(timeout=0.4) as stream:
                    next(stream)
                    sleep(0.45)
                    with self.assertRaises(TimeoutError):
                        next(stream)
                    self.assertIsNone(stream.terminal_status)
                    self.assertEqual(client._streams, set())

    def test_flight_receive_frame_and_batch_bounds(self):
        with result_server() as server:
            server.schema = pa.schema([("payload", pa.binary())])
            server.batches = [pa.record_batch([pa.array([b"x" * (256 * 1024)])], schema=server.schema)]
            endpoint = ResultEndpoint("127.0.0.1", server.port, "large-ticket", "grpc")
            with Client("http://127.0.0.1:1", allow_insecure=True, max_flight_message_bytes=32 * 1024) as client:
                with self.assertRaisesRegex(Exception, "(?i)(larger|size|limit|received message)"):
                    with client.open_result(endpoint) as stream:
                        next(stream)
                self.assertEqual(client._streams, set())
            with Client("http://127.0.0.1:1", allow_insecure=True, max_batch_bytes=1024) as client:
                with self.assertRaisesRegex(ProtocolError, "row or retained-byte limit"):
                    with client.open_result(endpoint) as stream:
                        next(stream)
                self.assertEqual(client._streams, set())

    def test_independent_range_transport_releases_client_resources(self):
        with result_server() as server:
            endpoint = ResultEndpoint("127.0.0.1", server.port, "range-ticket", "grpc")
            with Client("http://127.0.0.1:1", allow_insecure=True) as client:
                with client.open_result(endpoint) as stream:
                    self.assertEqual(sum(b.num_rows for b in stream), 3)
                    self.assertTrue(stream.eof)
            self.assertEqual(server.tickets, [b"range-ticket"])

    def test_flight_tls_uses_independent_trust_root(self):
        root = Path(__file__).resolve().parents[3]
        tls = root / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
        cert, key = tls / "localhost-cert.pem", tls / "localhost-key.pem"
        with result_server((cert.read_bytes(), key.read_bytes())) as server:
            endpoint = ResultEndpoint("localhost", server.port, "tls-ticket", "grpc+tls")
            with Client("https://localhost:1", flight_ca_file=str(cert)) as client:
                with client.open_result(endpoint) as stream:
                    self.assertEqual(sum(batch.num_rows for batch in stream), 3)
            self.assertEqual(server.tickets, [b"tls-ticket"])

    def test_catalog_metadata_uses_sql_and_real_flight(self):
        fixture = CoordinatorFixture()
        with result_server() as server:
            server.schema = pa.schema([("table_name", pa.string())])
            server.batches = [pa.record_batch([pa.array(["first", "second"])], schema=server.schema)]
            fixture.override = lambda method, path, body: (
                (200, fixture.receipt(body)) if path == "/v1/query/submit"
                else (200, streaming_status(fixture, server)))
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                self.assertEqual(client.list_tables(("warehouse", "analytics")),
                                 [(("warehouse", "analytics"), "first"), (("warehouse", "analytics"), "second")])
        self.assertEqual(fixture.requests[0][3]["query"], 'SHOW TABLES IN "warehouse"."analytics"')


class CloseFailure(RuntimeError):
    pass


class FailingClose:
    """Fault injection after the real Flight connection has been released."""

    def __init__(self, delegate):
        self.delegate = delegate

    def close(self):
        self.delegate.close()
        raise CloseFailure("injected close failure")


class CleanupOwnershipTest(unittest.TestCase):
    def test_transport_read_failure_outranks_close_failure(self):
        with result_server() as server:
            original = server.batches[0]

            def failing_batches():
                yield original
                raise flight.FlightInternalError("server read failed")

            server.batches = failing_batches()
            endpoint = ResultEndpoint("127.0.0.1", server.port, "read-failure", "grpc")
            with Client("http://127.0.0.1:1", allow_insecure=True) as client:
                with client.open_result(endpoint) as stream:
                    stream._client = FailingClose(stream._client)
                    self.assertEqual(next(stream).num_rows, 2)
                    with self.assertRaises(flight.FlightInternalError) as error:
                        next(stream)
                    self.assertIsInstance(error.exception.__cause__, CloseFailure)
                    self.assertEqual(client._streams, set())

    def test_flight_context_preserves_application_error(self):
        with result_server() as server:
            endpoint = ResultEndpoint("127.0.0.1", server.port, "context-failure", "grpc")
            primary = ValueError("caller failed")
            with Client("http://127.0.0.1:1", allow_insecure=True) as client:
                with self.assertRaises(ValueError) as error:
                    with client.open_result(endpoint) as stream:
                        stream._client = FailingClose(stream._client)
                        raise primary
                self.assertIs(error.exception, primary)
                self.assertIsInstance(primary.__cause__, CloseFailure)
                self.assertEqual(client._streams, set())

    def test_query_context_preserves_application_error(self):
        fixture = CoordinatorFixture()
        with result_server() as server:
            fixture.override = lambda method, path, body: (
                (200, fixture.receipt(body)) if path == "/v1/query/submit"
                else (200, streaming_status(fixture, server)))
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                primary = ValueError("caller failed")
                with self.assertRaises(ValueError) as error:
                    with client.submit("SELECT id FROM table").batches() as stream:
                        stream._stream._client = FailingClose(stream._stream._client)
                        raise primary
                self.assertIs(error.exception, primary)
                self.assertIsInstance(primary.__cause__, CloseFailure)
                self.assertIsNone(stream.terminal_status)
                self.assertEqual(client._streams, set())

    def test_client_context_preserves_application_error_and_releases_all_streams(self):
        with result_server() as server:
            endpoint = ResultEndpoint("127.0.0.1", server.port, "client-failure", "grpc")
            primary = ValueError("caller failed")
            with self.assertRaises(ValueError) as error:
                with Client("http://127.0.0.1:1", allow_insecure=True) as client:
                    first = client.open_result(endpoint)
                    second = client.open_result(endpoint)
                    first._client = FailingClose(first._client)
                    raise primary
            self.assertIs(error.exception, primary)
            self.assertIsInstance(primary.__cause__, PangrovaError)
            self.assertIsInstance(primary.__cause__.__cause__, CloseFailure)
            self.assertEqual(client._streams, set())
            with self.assertRaises(PangrovaError):
                next(second)

    def test_no_primary_failure_cleanup_error_propagates(self):
        with result_server() as server:
            endpoint = ResultEndpoint("127.0.0.1", server.port, "close-failure", "grpc")
            with Client("http://127.0.0.1:1", allow_insecure=True) as client:
                with self.assertRaises(CloseFailure):
                    with client.open_result(endpoint) as stream:
                        stream._client = FailingClose(stream._client)
                self.assertEqual(client._streams, set())
