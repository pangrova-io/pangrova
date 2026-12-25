"""Wire contract tests over real loopback HTTP, not a Pangrova cluster."""

import base64
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
import time
import ssl
import socket
from pathlib import Path
import unittest
from unittest.mock import patch
from urllib.error import URLError
from urllib.parse import parse_qs, urlsplit

from pangrova import Client, ConnectionError, PangrovaError, ProtocolError, RequestError, SqlArray


class CoordinatorFixture:
    def __init__(self):
        self.requests = []
        self.query_id = "query-123"
        self.state = "RUNNING"
        self.disposition = "NONE"
        self.version = 1
        self.drained = False
        self.override = None
        self.recovery = False
        self.cancel_outcome = (202, True, "CANCEL_ACCEPTED")

    def receipt(self, body):
        return {"query_id": self.query_id, "state": "QUEUED",
                "result_disposition": "PENDING", "column_names": [],
                "owner_endpoint": {"coordinator_id": "owner", "incarnation": "incarnation",
                                   "host": "localhost", "port": 1234, "route_ticket": "test-route"}}

    def status(self):
        return {"query_id": self.query_id, "state": self.state,
                "result_disposition": self.disposition, "version": self.version, "drained": self.drained}

    def response(self, method, path, body):
        if self.override is not None:
            return self.override(method, path, body)
        route = urlsplit(path).path
        if route == "/v1/health":
            return 200, {"ready": True, "nodeType": "COORDINATOR"}
        if route == "/v1/health/live":
            return 200, {"live": True}
        if route == "/v1/server/info":
            return 200, {"api_version": 2, "min_api_version": 2}
        if route == "/v1/query/submit":
            return 200, self.receipt(body)
        if route.endswith("/state"):
            if "history=true" in path:
                return 200, {"query_id": self.query_id, "state": "FINISHED"}
            if self.recovery:
                return 503, {"error_code": "QUERY_OWNER_UNAVAILABLE", "message": "owner retired"}
            return 200, self.status()
        if route.endswith("/receipt-recovery"):
            return 200, {"query_id": self.query_id, "state": "FINISHED",
                         "result_disposition": "UNAVAILABLE", "drained": True}
        if route.endswith("/cancel"):
            status, cancelled, outcome = self.cancel_outcome
            return status, {"query_id": self.query_id, "cancelled": cancelled, "outcome": outcome}
        if route.endswith("/json"):
            return 200, {"queryId": self.query_id, "attempts": [{"taskId": "attempt-1"}]}
        if route.startswith("/v1/query/profile/"):
            return 200, b'<svg xmlns="http://www.w3.org/2000/svg"/>'
        return 404, {"message": "unknown route"}


@contextmanager
def coordinator(fixture, tls: tuple[str, str] | None = None):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.handle_request()
        def do_POST(self):
            self.handle_request()
        def do_DELETE(self):
            self.handle_request()
        def log_message(self, *args):
            pass
        def handle_request(self):
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            body = json.loads(raw) if raw else None
            fixture.requests.append((self.command, self.path, dict(self.headers), body))
            status, payload = fixture.response(self.command, self.path, body)
            contents = (payload if isinstance(payload, bytes)
                        else b"" if payload is None else json.dumps(payload).encode("utf-8"))
            self.send_response(status)
            self.send_header("Content-Type", getattr(fixture, "binary_content_type", "image/svg+xml")
                             if isinstance(payload, bytes) else "application/json")
            self.send_header("Content-Length", str(len(contents)))
            for value in getattr(fixture, "applied_preferences", ()):
                self.send_header("Preference-Applied", value)
            self.end_headers()
            self.wfile.write(contents)
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    if tls is not None:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(*tls)
        server.socket = context.wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        yield (f"https://localhost:{server.server_port}" if tls is not None
               else f"http://127.0.0.1:{server.server_port}")
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


class ClientTest(unittest.TestCase):
    def test_typed_training_array_parameters_reach_the_ordinary_http_submit(self):
        fixture = CoordinatorFixture()
        fixture.state = "FINISHED"
        fixture.drained = True
        original_status = fixture.status
        fixture.status = lambda: original_status() | {"stats": {"affected_rows": 1}}
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            count = client.execute_update("INSERT INTO training VALUES (?, ?, ?)", [
                SqlArray("VARCHAR", ["lake", None, "river "]),
                SqlArray("ARRAY(BIGINT)", [[10, 20], None, []]),
                SqlArray("VARBINARY", [b"\x00\xff", b"", None]),
            ])
        self.assertEqual(count, 1)
        submissions = [request[3]["query"] for request in fixture.requests
                       if urlsplit(request[1]).path == "/v1/query/submit"]
        self.assertEqual(submissions, [
            "INSERT INTO training VALUES ( ARRAY[CAST('lake' AS VARCHAR),CAST(NULL AS VARCHAR),"
            "CAST('river ' AS VARCHAR)] ,  ARRAY[ARRAY[CAST(10 AS BIGINT),CAST(20 AS BIGINT)],"
            "CAST(NULL AS ARRAY(BIGINT)),CAST(ARRAY[] AS ARRAY(BIGINT))] , "
            " ARRAY[CAST(X'00ff' AS VARBINARY),CAST(X'' AS VARBINARY),CAST(NULL AS VARBINARY)] )",
        ])

    def test_slow_response_body_cannot_exceed_the_absolute_deadline(self):
        payload = json.dumps({"ready": True}).encode("utf-8")

        class SlowHandler(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                for byte in payload:
                    self.wfile.write(bytes([byte]))
                    self.wfile.flush()
                    time.sleep(0.02)

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), SlowHandler)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            with Client(f"http://127.0.0.1:{server.server_port}",
                        allow_insecure=True, timeout=0.05) as client:
                with self.assertRaises(ConnectionError):
                    client.health()
        finally:
            server.shutdown()
            thread.join()
            server.server_close()

    def test_owner_read_tls_handshake_timeout_reports_deadline_without_retry(self):
        from pangrova._http import RestTransport

        accepted = threading.Event()
        release = threading.Event()
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            listener.settimeout(3)

            def stalled_handshake():
                try:
                    connection, _ = listener.accept()
                    with connection:
                        accepted.set()
                        release.wait(3)
                except OSError:
                    return

            thread = threading.Thread(target=stalled_handshake)
            thread.start()
            try:
                origin = f"https://127.0.0.1:{listener.getsockname()[1]}"
                transport = RestTransport(origin, None, None, None, None, False, 1024)
                with self.assertRaisesRegex(ConnectionError, "deadline") as failure:
                    transport.request("GET", "/v1/query/q/state", None, 0.15)
                self.assertTrue(accepted.is_set())
                reason = failure.exception.__cause__
                self.assertIsInstance(reason.reason if isinstance(reason, URLError) else reason, TimeoutError)
            finally:
                release.set()
                thread.join(4)
            self.assertFalse(thread.is_alive())

    def test_early_wrapped_timeout_distinguishes_elapsed_deadline(self):
        from pangrova._http import RestTransport

        transport = RestTransport("http://127.0.0.1:1", None, None, None, None, True, 1024)
        with patch.object(transport._opener, "open", side_effect=URLError(TimeoutError("early timeout"))) as opening:
            with self.assertRaisesRegex(ConnectionError, "timed out before its request deadline"):
                transport.request("GET", "/v1/query/q/state", None, 10)
        opening.assert_called_once()

    def test_early_transport_error_is_not_mislabeled_as_elapsed_deadline(self):
        from pangrova._http import RestTransport

        transport = RestTransport("http://127.0.0.1:1", None, None, None, None, True, 1024)
        with patch.object(transport._opener, "open", side_effect=URLError(OSError("unavailable"))) as opening:
            with self.assertRaisesRegex(ConnectionError, "could not complete"):
                transport.request("GET", "/v1/query/q/state", None, 10)
        opening.assert_called_once()

    def test_next_version_observation_uses_real_owner_window_and_distinguishes_drain(self):
        fixture = CoordinatorFixture()
        observations = []
        observed = threading.Event()
        release = threading.Event()

        def response(method, path, body):
            route = urlsplit(path)
            if route.path == "/v1/query/submit":
                return 200, fixture.receipt(body)
            self.assertTrue(route.path.endswith("/state"))
            options = parse_qs(route.query)
            observations.append(options)
            if len(observations) == 2:
                observed.set()
                if not release.wait(3):
                    raise AssertionError("Timed out awaiting test state transition")
            return 200, fixture.status()

        fixture.override = response
        with coordinator(fixture) as url, Client(url, allow_insecure=True, timeout=2) as client:
            query = client.submit("SELECT 1")
            initial = query.wait("NEXT_VERSION")
            self.assertEqual(initial.version, 1)
            self.assertEqual(observations[0], {"afterVersion": ["0"], "waitMs": ["0"],
                                               "until": ["NEXT_VERSION"]})

            results = []
            def observe():
                results.append(query.wait("NEXT_VERSION"))

            waiter = threading.Thread(target=observe)
            waiter.start()
            try:
                self.assertTrue(observed.wait(2))
                self.assertTrue(waiter.is_alive())
                fixture.state, fixture.version = "FINISHED", 2
            finally:
                release.set()
                waiter.join(3)
            self.assertFalse(waiter.is_alive())
            self.assertEqual(len(results), 1)
            finished = results[0]
            self.assertTrue(finished.terminal)
            self.assertFalse(finished.drained)
            self.assertEqual(finished.version, 2)
            self.assertEqual(observations[1]["afterVersion"], ["1"])
            self.assertEqual(observations[1]["until"], ["NEXT_VERSION"])
            self.assertGreater(int(observations[1]["waitMs"][0]), 0)
            self.assertLessEqual(int(observations[1]["waitMs"][0]), 5000)

            # A bounded observation may report no change. This must issue
            # exactly one request, not retry until terminal or a deadline.
            self.assertEqual(query.wait("NEXT_VERSION"), finished)
            self.assertEqual(len(observations), 3)
            self.assertEqual(observations[2]["afterVersion"], ["2"])
            fixture.drained, fixture.version = True, 3
            drained = query.wait("NEXT_VERSION")
            self.assertTrue(drained.drained)
            self.assertEqual(drained.version, 3)
            self.assertEqual(observations[3]["afterVersion"], ["2"])
            observers = {request[2]["X-Pangrova-Query-Observer"]
                         for request in fixture.requests[1:]}
            self.assertEqual(len(observers), 1)
            self.assertEqual(len(observers.pop()), 36)

    def test_next_version_reuses_status_baseline_and_rejects_regression(self):
        fixture = CoordinatorFixture()
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            query = client.submit("SELECT 1")
            self.assertEqual(query.status().version, 1)
            fixture.version = 2
            self.assertEqual(query.wait("NEXT_VERSION", timeout=1).version, 2)
            options = parse_qs(urlsplit(fixture.requests[-1][1]).query)
            self.assertEqual(options["afterVersion"], ["1"])
            self.assertGreater(int(options["waitMs"][0]), 0)
            self.assertLessEqual(int(options["waitMs"][0]), 500)
            fixture.version = 1
            with self.assertRaises(ProtocolError):
                query.wait("NEXT_VERSION", timeout=1)

    def test_next_version_recovers_only_exact_durable_terminal_receipt(self):
        fixture = CoordinatorFixture()
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            query = client.submit("SELECT 1")
            self.assertEqual(query.wait("NEXT_VERSION").version, 1)
            fixture.recovery = True
            recovered = query.wait("NEXT_VERSION")
            self.assertTrue(recovered.drained)
            self.assertIsNone(recovered.version)
            self.assertEqual(recovered.disposition, "UNAVAILABLE")
            self.assertEqual(fixture.requests[-1][1], "/v1/query/query-123/receipt-recovery")
            self.assertEqual(fixture.requests[-1][2]["X-Pangrova-Query-Route"], "test-route")
            count = len(fixture.requests)
            self.assertEqual(query.wait("NEXT_VERSION"), recovered)
            self.assertEqual(len(fixture.requests), count)

    def test_explicit_signed_receipt_read_failover_and_no_submission_replay(self):
        fixture = CoordinatorFixture()
        with coordinator(fixture) as alternate, Client("http://127.0.0.1:1", token="token",
                allow_insecure=True, failover_urls=[alternate], timeout=1) as client:
            query = client.resume_query(fixture.receipt(None))
            self.assertEqual(query.status().state, "RUNNING")
            self.assertEqual(fixture.requests[-1][2]["Authorization"], "Bearer token")
            self.assertEqual(fixture.requests[-1][2]["X-Pangrova-Query-Route"], "test-route")
            self.assertEqual(query.cancel(), "CANCEL_ACCEPTED")
            self.assertEqual(fixture.requests[-1][1], "/v1/query/query-123/cancel")
            observed = len(fixture.requests)
            with self.assertRaises(ConnectionError):
                client.submit("SELECT 1")
            self.assertEqual(len(fixture.requests), observed)

    def test_unsigned_query_or_invalid_alternate_never_failovers(self):
        fixture = CoordinatorFixture()
        with coordinator(fixture) as alternate, Client("http://127.0.0.1:1", allow_insecure=True,
                                                        failover_urls=[alternate], timeout=1) as client:
            receipt = fixture.receipt(None)
            receipt.pop("owner_endpoint")
            with self.assertRaises(ConnectionError):
                client.resume_query(receipt).status()
            self.assertEqual(fixture.requests, [])
        with self.assertRaises(ValueError):
            Client("https://localhost:1", allow_insecure=True, failover_urls=["http://localhost:2"])
        with self.assertRaises(ValueError):
            Client("https://localhost:1", failover_urls=["https://localhost:1"])

    def test_tls_verification_failure_never_failovers(self):
        fixture = CoordinatorFixture()
        root = Path(__file__).resolve().parents[3]
        tls = root / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
        cert, key = str(tls / "localhost-cert.pem"), str(tls / "localhost-key.pem")
        with coordinator(fixture, (cert, key)) as primary, coordinator(fixture, (cert, key)) as alternate:
            # Trust the same fixture CA, but the certificate is for localhost
            # and the primary is deliberately addressed by its IP. The
            # alternate would complete if the client incorrectly failed over.
            with Client(primary.replace("localhost", "127.0.0.1"), failover_urls=[alternate],
                        ca_file=cert, timeout=1) as client:
                with self.assertRaises(ConnectionError):
                    client.resume_query(fixture.receipt(None)).status()
        self.assertEqual(fixture.requests, [])

    def test_alternate_owner_unavailable_observes_only_exact_recovered_receipt(self):
        fixture = CoordinatorFixture()
        fixture.recovery = True
        with coordinator(fixture) as alternate, Client("http://127.0.0.1:1", allow_insecure=True,
                                                        failover_urls=[alternate], timeout=1) as client:
            query = client.resume_query(fixture.receipt(None))
            status = query.wait("DRAINED", timeout=3)
            self.assertTrue(status.drained)
            self.assertEqual(status.disposition, "UNAVAILABLE")
        self.assertEqual([path.split("?")[0] for _, path, _, _ in fixture.requests],
                         ["/v1/query/query-123/state", "/v1/query/query-123/receipt-recovery"])
        self.assertTrue(all(headers["X-Pangrova-Query-Route"] == "test-route"
                            for _, _, headers, _ in fixture.requests))

    def test_health_direct_query_control_and_owner_profile(self):
        fixture = CoordinatorFixture()
        with coordinator(fixture) as url, Client(url, token="token", allow_insecure=True) as client:
            self.assertTrue(client.ping())
            self.assertTrue(client.liveness())
            self.assertEqual(client.query_status(fixture.query_id).state, "RUNNING")
            history = client.query_history(fixture.query_id)
            self.assertEqual(history.state, "FINISHED")
            self.assertFalse(hasattr(history, "drained"))
            self.assertEqual(client.cancel_query(fixture.query_id), "CANCEL_ACCEPTED")
            self.assertEqual(client.query_profile(fixture.query_id)["queryId"], fixture.query_id)
            self.assertTrue(client.query_profile_svg(fixture.query_id).startswith(b"<svg"))
            with client.submit("SELECT 1") as query:
                self.assertTrue(query.profile_svg().startswith(b"<svg"))
            self.assertEqual(fixture.requests[-1][2]["X-Pangrova-Query-Route"], "test-route")
        self.assertEqual(sum(path.endswith("/cancel") for _, path, _, _ in fixture.requests), 2)

    def test_session_defaults_and_server_confirmed_branch_routing(self):
        fixture = CoordinatorFixture()
        fixture.state = "FINISHED"
        fixture.drained = True
        selected = {"table": "lake.raw.table", "branch": "research"}
        def response(method, path, body):
            if path == "/v1/query/submit":
                return 200, fixture.receipt(body)
            return 200, fixture.status() | {"branch_selection": selected}
        fixture.override = response
        with coordinator(fixture) as url, Client(url, allow_insecure=True, catalog="lake", schema="raw",
                                                session_properties={"timezone": "UTC"}) as client:
            query = client.submit("USE BRANCH research ON table")
            self.assertNotIn("branch.routing.lake.raw.table", client.session_properties)
            query.wait()
            self.assertEqual(client.session_properties["branch.routing.lake.raw.table"], "research")
            client.submit("SELECT * FROM table", session_properties={"schema": "other"})
            self.assertEqual(fixture.requests[-1][3]["session_properties"],
                             {"catalog": "lake", "schema": "other", "timezone": "UTC",
                              "branch.routing.lake.raw.table": "research"})
            selected["branch"] = None
            client.submit("USE BRANCH MAIN ON table").wait()
            self.assertNotIn("branch.routing.lake.raw.table", client.session_properties)
            # Reobservation of the already applied first receipt must not
            # overwrite the observed current branch.
            selected["branch"] = "research"
            query.wait()
            self.assertNotIn("branch.routing.lake.raw.table", client.session_properties)
            with Client(url, allow_insecure=True) as independent:
                self.assertEqual(independent.session_properties, {})

    def test_update_count_resultless_and_no_fabricated_transaction(self):
        fixture = CoordinatorFixture()
        fixture.state = "FINISHED"
        fixture.drained = True
        fixture.override = lambda method, path, body: (
            (200, fixture.receipt(body)) if path == "/v1/query/submit"
            else (200, fixture.status() | {"stats": {"affected_rows": 7}}))
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            self.assertEqual(client.execute_update("DELETE FROM table WHERE id = ?", [1]), 7)
            fixture.override = None
            self.assertIsNone(client.execute_update("CREATE TABLE example"))
        self.assertEqual(sum(path.endswith("/cancel") for _, path, _, _ in fixture.requests), 0)

    def test_update_count_never_borrows_a_written_or_delivered_count(self):
        fixture = CoordinatorFixture()
        fixture.state = "FINISHED"
        fixture.drained = True
        fixture.override = lambda method, path, body: (
            (200, fixture.receipt(body)) if path == "/v1/query/submit"
            else (200, fixture.status() | {"stats": {"rows_returned": 9, "rows_written": 64,
                                                     "affected_rows": None}}))
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            # A rewrite-shaped commit publishes survivors and rebuilt rows, which says nothing about how many
            # rows left the table. Reporting 64 (or 9) would let a caller act on a number the engine never proved.
            self.assertIsNone(client.execute_update("DELETE FROM table WHERE id = ?", [1]))

    def test_update_count_reports_a_proven_empty_write_as_zero(self):
        fixture = CoordinatorFixture()
        fixture.state = "FINISHED"
        fixture.drained = True
        fixture.override = lambda method, path, body: (
            (200, fixture.receipt(body)) if path == "/v1/query/submit"
            else (200, fixture.status() | {"stats": {"rows_written": 0, "affected_rows": 0}}))
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            # Zero is a measurement, not the absence of one.
            self.assertEqual(client.execute_update("INSERT INTO table VALUES (?)", [1]), 0)

    def test_update_count_rejects_a_non_integer_affected_count(self):
        fixture = CoordinatorFixture()
        fixture.state = "FINISHED"
        fixture.drained = True
        fixture.override = lambda method, path, body: (
            (200, fixture.receipt(body)) if path == "/v1/query/submit"
            else (200, fixture.status() | {"stats": {"affected_rows": "7"}}))
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            with self.assertRaisesRegex(ProtocolError, "affected row count"):
                client.execute_update("INSERT INTO table VALUES (?)", [1])

    def test_execute_update_invalid_timeout_never_submits(self):
        with Client("http://127.0.0.1:1", allow_insecure=True) as client:
            with patch.object(client._rest, "request") as request:
                for timeout in (False, 0, -1, float("nan"), float("inf"), "1"):
                    with self.subTest(timeout=timeout), self.assertRaisesRegex(ValueError, "timeout"):
                        client.execute_update("CREATE TABLE example", timeout=timeout)
                request.assert_not_called()

    def test_execute_update_accounts_for_submission_in_one_deadline(self):
        fixture = CoordinatorFixture()
        fixture.state = "FINISHED"
        fixture.drained = True
        fixture_time = [100.0]
        requests = []

        def request(method, path, body, timeout, headers, accepted):
            requests.append((method, path, timeout))
            if path == "/v1/query/submit":
                fixture_time[0] += 6.0
                return 200, fixture.receipt(body)
            self.assertTrue(urlsplit(path).path.endswith("/state"))
            return 200, fixture.status() | {"stats": {"affected_rows": 7}}

        with Client("http://127.0.0.1:1", allow_insecure=True, timeout=30, query_timeout=10) as client:
            with patch("pangrova.client.monotonic", side_effect=lambda: fixture_time[0]), \
                    patch.object(client._rest, "request", side_effect=request):
                self.assertEqual(client.execute_update("DELETE FROM table WHERE id = ?", [1]), 7)
        self.assertEqual(len(requests), 2)
        self.assertEqual(requests[0], ("POST", "/v1/query/submit", 10.0))
        self.assertEqual(requests[1][2], 4.0)

    def test_execute_update_exhausted_submit_budget_still_cancels_exact_query(self):
        fixture = CoordinatorFixture()
        fixture_time = [100.0]
        requests = []

        def request(method, path, body, timeout, headers, accepted):
            requests.append((method, path, timeout))
            if path == "/v1/query/submit":
                fixture_time[0] += 10.0
                return 200, fixture.receipt(body)
            self.assertEqual(path, "/v1/query/" + fixture.query_id + "/cancel")
            return fixture.response(method, path, body)

        with Client("http://127.0.0.1:1", allow_insecure=True, timeout=30) as client:
            with patch("pangrova.client.monotonic", side_effect=lambda: fixture_time[0]), \
                    patch.object(client._rest, "request", side_effect=request):
                with self.assertRaisesRegex(TimeoutError, "status deadline exceeded"):
                    client.execute_update("CREATE TABLE example", timeout=10)
        self.assertEqual(requests, [
            ("POST", "/v1/query/submit", 10.0),
            ("POST", "/v1/query/" + fixture.query_id + "/cancel", 30.0),
        ])

    def test_execute_update_exhausted_local_binding_budget_does_not_submit(self):
        fixture_time = [100.0]

        def render(*args):
            fixture_time[0] += 10
            return "SELECT 1"

        with Client("http://127.0.0.1:1", allow_insecure=True) as client:
            with patch("pangrova.client.monotonic", side_effect=lambda: fixture_time[0]), \
                    patch("pangrova.client.bind_parameters", side_effect=render), \
                    patch.object(client._rest, "request") as request:
                with self.assertRaisesRegex(TimeoutError, "submission deadline exceeded"):
                    client.execute_update("CREATE TABLE example", timeout=1)
                request.assert_not_called()

    def test_managed_query_context_does_not_hide_unconfirmed_cancel(self):
        fixture = CoordinatorFixture()
        fixture.cancel_outcome = (404, False, "NOT_FOUND")
        # No signed owner receipt available for recovery in this fixture.
        original = fixture.receipt
        fixture.receipt = lambda body: {k: v for k, v in original(body).items() if k != "owner_endpoint"}
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            with self.assertRaisesRegex(PangrovaError, "cancellation was not confirmed"):
                with client.submit("SELECT 1"):
                    pass

    def test_repeated_explicit_close_reconciles_unconfirmed_logical_cancellation(self):
        fixture = CoordinatorFixture()
        fixture.cancel_outcome = (404, False, "NOT_FOUND")
        original = fixture.receipt
        fixture.receipt = lambda body: {k: v for k, v in original(body).items() if k != "owner_endpoint"}
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            query = client.submit("SELECT 1")
            with self.assertRaisesRegex(PangrovaError, "cancellation was not confirmed"):
                query.close()
            with self.assertRaisesRegex(PangrovaError, "handle is closed"):
                query.batches()
            self.assertEqual(len(fixture.requests), 2)
            fixture.cancel_outcome = (202, True, "CANCEL_ACCEPTED")
            query.close()
            self.assertEqual(len(fixture.requests), 3)
            query.close()
            self.assertEqual(len(fixture.requests), 3)
        self.assertEqual([(method, path) for method, path, _, _ in fixture.requests], [
            ("POST", "/v1/query/submit"),
            ("POST", "/v1/query/query-123/cancel"),
            ("POST", "/v1/query/query-123/cancel"),
        ])

    def test_explicit_close_after_service_failure_keeps_the_same_accepted_query_receipt(self):
        fixture = CoordinatorFixture()
        attempts = []

        def respond(method, path, body):
            if path == "/v1/query/submit":
                return 200, fixture.receipt(body)
            self.assertEqual(path, "/v1/query/query-123/cancel")
            attempts.append(path)
            if len(attempts) == 1:
                return 503, {"error_code": "TEMPORARY_UNAVAILABLE", "message": "fixture temporarily unavailable"}
            return 202, {"query_id": fixture.query_id, "cancelled": True, "outcome": "CANCEL_ACCEPTED"}

        fixture.override = respond
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            query = client.submit("SELECT 1")
            receipt = query.receipt
            with self.assertRaises(RequestError) as failure:
                query.close()
            self.assertEqual(failure.exception.status, 503)
            self.assertEqual(len(attempts), 1)
            query.close()
            query.close()
            self.assertEqual(query.receipt, receipt)
        self.assertEqual(len(attempts), 2)
        self.assertEqual(len(fixture.requests), 3)
        for method, path, headers, _ in fixture.requests[1:]:
            self.assertEqual((method, path), ("POST", "/v1/query/query-123/cancel"))
            self.assertEqual(headers["X-Pangrova-Query-Route"], "test-route")

    def test_logical_cancel_reconciliation_does_not_clear_an_observed_stream_cleanup_failure(self):
        # Exercise the Query owner's local failure handling separately from
        # the real Arrow Flight tests. This callback is not a Flight fixture.
        class FailedCleanup:
            calls = 0

            def close(self):
                self.calls += 1
                raise RuntimeError("result cleanup incomplete")

        fixture = CoordinatorFixture()
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            query = client.submit("SELECT 1")
            cleanup = FailedCleanup()
            query._batch_stream = cleanup
            with self.assertRaisesRegex(RuntimeError, "result cleanup incomplete"):
                query.close()
            self.assertEqual(cleanup.calls, 1)
            self.assertEqual(len(fixture.requests), 2)
            with self.assertRaisesRegex(PangrovaError, "physical release is unconfirmed"):
                query.close()
            self.assertEqual(cleanup.calls, 1)
            self.assertEqual(len(fixture.requests), 2)

    def test_flight_wire_cap_matches_canonical_ceiling(self):
        from pangrova._flight import MAXIMUM_FLIGHT_MESSAGE_BYTES, DEFAULT_FLIGHT_MESSAGE_BYTES
        with Client("https://localhost:1") as client:
            self.assertEqual(client._max_flight_message_bytes, DEFAULT_FLIGHT_MESSAGE_BYTES)
        with self.assertRaisesRegex(ValueError, "canonical Flight"):
            Client("https://localhost:1", max_flight_message_bytes=MAXIMUM_FLIGHT_MESSAGE_BYTES + 1)

    def test_authenticated_submission_status_profile_and_cancel(self):
        fixture = CoordinatorFixture()
        with coordinator(fixture) as url, Client(url, token="token", allow_insecure=True) as client:
            self.assertEqual(client.server_info()["api_version"], 2)
            query = client.submit("SELECT ?", [3], session_properties={"catalog": "warehouse"}, idempotency_key="stable")
            self.assertEqual(query.query_id, fixture.query_id)
            self.assertEqual(query.status().state, "RUNNING")
            self.assertEqual(query.task_attempts(), [{"taskId": "attempt-1"}])
            self.assertEqual(query.cancel(), "CANCEL_ACCEPTED")
        for _, _, headers, _ in fixture.requests:
            self.assertEqual(headers["Authorization"], "Bearer token")
            self.assertEqual(headers["X-Pangrova-Api-Version"], "2")
        self.assertEqual(fixture.requests[1][2]["Idempotency-Key"], "stable")
        self.assertEqual(fixture.requests[1][3], {"query": "SELECT  3 ", "session_properties": {"catalog": "warehouse"}})
        self.assertEqual(fixture.requests[2][2]["X-Pangrova-Query-Route"], "test-route")
        self.assertEqual(fixture.requests[3][2]["X-Pangrova-Query-Route"], "test-route")
        self.assertEqual(fixture.requests[4][2]["X-Pangrova-Query-Route"], "test-route")

    def test_resultless_query_and_resume_never_resubmit(self):
        fixture = CoordinatorFixture()
        fixture.state = "FINISHED"
        fixture.drained = True
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            original = client.submit("CREATE TABLE example")
            query = client.resume_query(original.receipt)
            with query.batches() as stream:
                self.assertEqual(list(stream), [])
                self.assertEqual(stream.terminal_status.state, "FINISHED")
            self.assertTrue(query.wait("DRAINED").drained)
            with self.assertRaises(PangrovaError):
                query.batches()
        self.assertEqual(sum(p == "/v1/query/submit" for _, p, _, _ in fixture.requests), 1)

    def test_resultless_batches_keep_the_confirmed_outcome_after_owner_retires_it(self):
        fixture = CoordinatorFixture()
        fixture.state = "FINISHED"
        observations = iter([(200, fixture.status())])

        def response(method, path, body):
            if path == "/v1/query/submit":
                return 200, fixture.receipt(body)
            return next(observations, (404, {"error_code": "NOT_FOUND", "message": "Query retired"}))

        fixture.override = response
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            with client.submit("CREATE TABLE example (id BIGINT)") as query, query.batches() as batches:
                self.assertEqual(list(batches), [])
                self.assertEqual(batches.terminal_status.state, "FINISHED")
                self.assertFalse(batches.terminal_status.drained)
        self.assertEqual([method for method, _, _, _ in fixture.requests], ["POST", "GET"])

    def test_recovered_outcome_never_advertises_lost_stream(self):
        fixture = CoordinatorFixture()
        fixture.recovery = True
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            query = client.submit("SELECT 1")
            result = query.wait("DRAINED")
            self.assertEqual(result.disposition, "UNAVAILABLE")
            self.assertTrue(result.drained)
            with self.assertRaises(PangrovaError):
                query.batches()
            self.assertEqual(query.cancel(), "ALREADY_TERMINAL")
        self.assertTrue(any(path.endswith("/receipt-recovery") for _, path, _, _ in fixture.requests))

    def test_recovery_owner_unavailable_does_not_repeat_failed_request(self):
        fixture = CoordinatorFixture()
        def response(method, path, body):
            if path == "/v1/query/submit":
                return 200, fixture.receipt(body)
            return 503, {"error_code": "QUERY_OWNER_UNAVAILABLE", "message": "owner unavailable"}
        fixture.override = response
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            query = client.submit("SELECT 1")
            with self.assertRaises(RequestError):
                query.wait(timeout=1)
        self.assertEqual(sum(p.endswith("/receipt-recovery") for _, p, _, _ in fixture.requests), 1)

    def test_stateless_server_info_retries_transient_response(self):
        fixture = CoordinatorFixture()
        replies = iter([(503, {"message": "busy"}), (200, {"api_version": 2, "min_api_version": 2})])
        fixture.override = lambda *_: next(replies)
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            with patch("pangrova._http._backoff", return_value=0):
                self.assertEqual(client.server_info()["api_version"], 2)
        self.assertEqual([method for method, _, _, _ in fixture.requests], ["GET", "GET"])

    def test_stateless_retry_does_not_exceed_deadline_budget(self):
        fixture = CoordinatorFixture()
        fixture.override = lambda *_: (503, {"message": "busy"})
        with coordinator(fixture) as url, Client(url, allow_insecure=True, timeout=0.5) as client:
            with patch("pangrova._http._backoff", return_value=2):
                with self.assertRaises(RequestError):
                    client.server_info()
        self.assertEqual([method for method, _, _, _ in fixture.requests], ["GET"])

    def test_basic_auth_requires_explicit_insecure_transport_consent(self):
        fixture = CoordinatorFixture()
        with coordinator(fixture) as url:
            with self.assertRaises(ValueError):
                Client(url, username="u", password="p")
            with Client(url, username="u", password="p", allow_insecure=True) as client:
                client.server_info()
        self.assertEqual(fixture.requests[0][2]["Authorization"],
                         "Basic " + base64.b64encode(b"u:p").decode("ascii"))

    def test_tls_coordinator_authentication_uses_explicit_trust_root(self):
        fixture = CoordinatorFixture()
        root = Path(__file__).resolve().parents[3]
        tls = root / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
        cert, key = str(tls / "localhost-cert.pem"), str(tls / "localhost-key.pem")
        with coordinator(fixture, (cert, key)) as url:
            with Client(url, username="u", password="p", ca_file=cert) as client:
                self.assertEqual(client.server_info()["api_version"], 2)
        self.assertEqual(fixture.requests[0][2]["Authorization"],
                         "Basic " + base64.b64encode(b"u:p").decode("ascii"))

    def test_cancel_status_identity_mismatch_is_not_success(self):
        fixture = CoordinatorFixture()
        fixture.cancel_outcome = (202, False, "ALREADY_TERMINAL")
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            with self.assertRaises(ProtocolError):
                client.submit("SELECT 1").cancel()

    def test_http_error_retains_service_code(self):
        fixture = CoordinatorFixture()
        fixture.override = lambda *_: (403, {"error_code": "ACCESS_DENIED", "message": "not permitted"})
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            with self.assertRaises(RequestError) as ctx:
                client.submit("SELECT 1")
            self.assertEqual(ctx.exception.code, "ACCESS_DENIED")
            self.assertEqual(ctx.exception.status, 403)

    def test_iceberg_catalog_error_type_is_preserved(self):
        fixture = CoordinatorFixture()
        fixture.override = lambda *_: (
            404,
            {"error": {"message": "table missing", "type": "NoSuchTableException", "code": 404}},
        )
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            with self.assertRaises(RequestError) as ctx:
                client.submit("SELECT 1")
            self.assertEqual(ctx.exception.code, "NoSuchTableException")
            self.assertEqual(ctx.exception.status, 404)

    def test_missing_version_is_protocol_error(self):
        fixture = CoordinatorFixture()
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            query = client.submit("SELECT 1")
            fixture.override = lambda *_: (200, {"query_id": fixture.query_id,
                                              "state": "RUNNING", "result_disposition": "NONE"})
            with self.assertRaises(ProtocolError):
                query.status()

    def test_explicit_no_content_contract(self):
        fixture = CoordinatorFixture()
        fixture.override = lambda *_: (204, None)
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            self.assertEqual(client._request_json("DELETE", "/v1/fixture", accepted=(204,)), (204, {}))
            with self.assertRaises(RequestError):
                client._request_json("DELETE", "/v1/fixture")

    def test_nonterminal_drain_rejected_even_for_status(self):
        fixture = CoordinatorFixture()
        fixture.drained = True
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            query = client.submit("SELECT 1")
            with self.assertRaisesRegex(ProtocolError, "Nonterminal"):
                query.status()

    def test_receipt_route_ticket_requires_header_representation(self):
        fixture = CoordinatorFixture()
        with Client("https://localhost:1") as client:
            for ticket in ("not one token", "\tinvalid", "测试"):
                receipt = fixture.receipt(None)
                receipt["owner_endpoint"]["route_ticket"] = ticket
                with self.subTest(ticket=ticket), self.assertRaisesRegex(ProtocolError, "route ticket"):
                    client.resume_query(receipt)

    def test_invalid_auth_types_and_plaintext_opt_in(self):
        for kwargs in ({"allow_insecure": 1}, {"allow_insecure": "yes"}, {"token": 123},
                       {"username": "user", "password": 123}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                Client("https://localhost:1", **kwargs)

    def test_nonfinite_and_truncated_json_rejected(self):
        from pangrova._http import RestTransport

        with self.assertRaisesRegex(ProtocolError, "Non-finite"):
            RestTransport._decode(b'{"number":1e999}')
        class Response:
            headers = {"Content-Length": "100"}

            def read(self, size):
                return b'{"valid":true}'
        with self.assertRaisesRegex(ProtocolError, "Truncated"):
            RestTransport("https://localhost", None, None, None, None, False, 1024)._read(Response())

    def test_closed_client_rejects_requests(self):
        with Client("http://127.0.0.1:1", allow_insecure=True) as client:
            self.assertIsNotNone(client)
        with self.assertRaises(PangrovaError):
            client.server_info()
