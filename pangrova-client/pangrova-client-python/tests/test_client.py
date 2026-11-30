"""Wire contract tests over real loopback HTTP, not a Pangrova cluster."""

import base64
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
import ssl
from pathlib import Path
import unittest
from urllib.parse import urlsplit

from pangrova import Client, PangrovaError, ProtocolError, RequestError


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
        if route == "/v1/server/info":
            return 200, {"api_version": 2, "min_api_version": 2}
        if route == "/v1/query/submit":
            return 200, self.receipt(body)
        if route.endswith("/state"):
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
            return 200, {"attempts": [{"taskId": "attempt-1"}]}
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
            contents = b"" if payload is None else json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(contents)))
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
