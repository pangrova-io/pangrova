"""Actual loopback HTTP FILE grant/Worker range streaming contract fixture."""

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hashlib
from ssl import SSLEOFError
import threading
import tracemalloc
import unittest
from urllib.parse import parse_qs, urlsplit

from pangrova import Client, ProtocolError, RequestError
from pangrova.files import FileClient, FileLocation, FileRangeCheckpoint, FileSpace, FileVersion, VerifiedFileRangeRequest
from test_client import CoordinatorFixture, coordinator


class FileFixture:
    def __init__(self, size):
        self.size = size
        self.version = "provider-version-42"
        self.etag = '"etag-42"'
        self.requests = []
        self.response_mode = "normal"
        self.slow_disconnected = threading.Event()
        self.slow_entered = threading.Event()

    @contextmanager
    def worker(self, tls=None):
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                owner.requests.append((self.command, self.path, dict(self.headers)))
                import json
                if self.path == "/v1/file-space/list":
                    body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                    owner.requests[-1] = (self.command, self.path, body)
                    data = json.dumps({"files": [
                        {"path": "images/item.png", "size": owner.size, "providerVersion": owner.etag,
                         "etag": owner.etag, "contentType": None, "lastModified": "2026-11-30T00:00:00Z"}],
                        "nextPageToken": "page-2" if body["pageToken"] is None else None}).encode()
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(data)))
                    self.end_headers()
                    self.write_control_body(data)
                    return
                head = {"path": "images/item.png", "size": owner.size, "providerVersion": owner.version,
                        "etag": owner.etag, "contentType": "image/png", "lastModified": "2026-11-30T00:00:00Z"}
                if hasattr(owner, "head_immutable_version"):
                    head["immutableVersionId"] = owner.head_immutable_version
                data = json.dumps(head).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(data) + (5 if owner.response_mode == "truncated-stat" else 0)))
                self.end_headers()
                self.write_control_body(data)

            def write_control_body(self, data):
                if owner.response_mode != "slow-control-body":
                    self.wfile.write(data)
                    return
                import time
                owner.slow_entered.set()
                try:
                    for offset in range(0, len(data), 4):
                        self.wfile.write(data[offset:offset + 4])
                        self.wfile.flush()
                        time.sleep(0.035)
                except (BrokenPipeError, ConnectionResetError, SSLEOFError):
                    owner.slow_disconnected.set()

            def do_PUT(self):
                import json
                size = int(self.headers["Content-Length"])
                count = 0
                while count < size:
                    data = self.rfile.read(min(64 * 1024, size - count))
                    if not data:
                        return
                    count += len(data)
                owner.requests.append((self.command, self.path, dict(self.headers)))
                ack = {"path": "images/item.png", "size": count, "providerVersion": "put-version",
                       "etag": "put-tag", "contentType": "application/octet-stream",
                       "lastModified": "2026-11-30T00:00:00Z"}
                if hasattr(owner, "put_immutable_version"):
                    ack["immutableVersionId"] = owner.put_immutable_version
                data = json.dumps(ack).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)
                    + (5 if owner.response_mode == "truncated-put-ack" else 0)))
                self.end_headers()
                if owner.response_mode == "slow-put-ack":
                    import time
                    owner.slow_entered.set()
                    try:
                        for byte in data:
                            self.wfile.write(bytes([byte]))
                            self.wfile.flush()
                            time.sleep(0.035)
                    except (BrokenPipeError, ConnectionResetError, SSLEOFError):
                        owner.slow_disconnected.set()
                    return
                self.wfile.write(data)

            def do_DELETE(self):
                import json
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                owner.requests.append((self.command, self.path, body))
                self.send_response(204)
                self.end_headers()

            def do_GET(self):
                owner.requests.append((self.command, self.path, dict(self.headers)))
                query = parse_qs(urlsplit(self.path).query)
                if query.get("version") != [owner.version]:
                    self.send_error(412)
                    return
                if owner.response_mode == "redirect":
                    self.send_response(307)
                    self.send_header("Location", "http://127.0.0.1:1/unused")
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                if owner.size == 0:
                    self.send_response(200)
                    self.send_header("Content-Length", "0")
                    self.send_header("ETag", owner.etag)
                    self.end_headers()
                    return
                if owner.response_mode == "slow-headers":
                    import time
                    try:
                        self.wfile.write(b"HTTP/1.1 206 Partial Content\r\n")
                        for _ in range(24):
                            self.wfile.write(b"X-Test-Delay: one\r\n")
                            self.wfile.flush()
                            time.sleep(0.05)
                    except (BrokenPipeError, ConnectionResetError, SSLEOFError):
                        owner.slow_disconnected.set()
                    return
                first, last = self.headers["Range"].removeprefix("bytes=").split("-")
                start, stop = int(first), int(last) + 1
                length = stop - start
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{stop-1}/{owner.size}")
                self.send_header("Content-Length", str(length))
                self.send_header("ETag", owner.etag if owner.response_mode != "wrong-etag" else '"changed"')
                if owner.response_mode == "duplicate-range":
                    self.send_header("Content-Range", "bytes 0-0/1")
                if owner.response_mode == "duplicate-length":
                    self.send_header("Content-Length", str(length + 1))
                if owner.response_mode == "duplicate-etag":
                    self.send_header("ETag", '"other"')
                if owner.response_mode == "duplicate-encoding":
                    self.send_header("Content-Encoding", "identity")
                    self.send_header("Content-Encoding", "gzip")
                if owner.response_mode == "ambiguous-transfer":
                    self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                if owner.response_mode == "ambiguous-transfer":
                    self.wfile.write(f"{length:x}\r\n".encode() + b"x" * length + b"\r\n0\r\n\r\n")
                    return
                if owner.response_mode == "slow-drip" or (owner.response_mode == "slow-first" and start == 0):
                    import time
                    owner.slow_entered.set()
                    try:
                        for _ in range(length):
                            self.wfile.write(b"x")
                            self.wfile.flush()
                            time.sleep(0.05)
                    except (BrokenPipeError, ConnectionResetError, SSLEOFError):
                        owner.slow_disconnected.set()
                    return
                if owner.response_mode == "short":
                    length //= 2
                chunk = b"x" * (64 * 1024)
                try:
                    while length:
                        data = chunk[:min(length, len(chunk))]
                        self.wfile.write(data)
                        length -= len(data)
                except (BrokenPipeError, ConnectionResetError):
                    pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        if tls is not None:
            import ssl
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

    def coord(self, origin):
        fixture = CoordinatorFixture()
        def response(method, path, body):
            return 200, {"workerUrl": origin, "descriptor": "fixture-descriptor", "signature": "fixture-signature",
                         "path": body["path"], "operation": body["operation"],
                         "expiresAtEpochMillis": int((datetime.now(timezone.utc) + timedelta(minutes=5)).timestamp() * 1000)}
        fixture.override = response
        return fixture


class FileClientTest(unittest.TestCase):
    location = FileLocation("stages", "lake", "data", "incoming", "images/item.png")

    def test_canonical_file_version_is_shared_with_checkpoint_and_rejects_old_shape(self):
        import json
        version = FileVersion(self.location, "observed-version", 100 * 1024**3, None, "image/png")
        payload = json.loads(json.dumps(version.to_dict()))
        self.assertEqual(payload, FileRangeCheckpoint.begin(version).to_dict()["file"])
        self.assertEqual(FileVersion.from_dict(payload), version)
        self.assertEqual(FileRangeCheckpoint.from_dict(FileRangeCheckpoint.begin(version).to_dict()).version,
                         version)
        for malformed in (
                {**payload, "contentType": payload["content_type"]},
                {key: value for key, value in payload.items() if key != "etag"},
                {**payload, "location": {"space": {"kind": "STAGE"}, "path": self.location.path}},
                {**payload, "size": True},
                {**payload, "version": "null"}):
            with self.subTest(malformed=malformed), self.assertRaises(ValueError):
                FileVersion.from_dict(malformed)

    def test_bounded_listing_metadata_single_put_and_conditional_delete(self):
        import io
        fixture = FileFixture(3)
        with fixture.worker() as origin:
            coord = fixture.coord(origin)
            with coordinator(coord) as url, Client(url, token="coordinator", allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                space = FileSpace("stages", "lake", "data", "incoming")
                first = files.list_page(space, prefix="images", page_size=1)
                self.assertEqual(first.files[0].location, self.location)
                self.assertEqual(first.files[0].provider_version, fixture.etag)
                with self.assertRaisesRegex(ProtocolError, "fresh HEAD"):
                    first.files[0].require_version()
                second = files.list_page(space, prefix="images", page_token=first.next_page_token, page_size=1)
                self.assertIsNone(second.next_page_token)
                root = files.list_page(space, page_size=1)
                self.assertEqual(root.files[0].location, self.location)
                exact = files.list_page(space, prefix=self.location.path, page_size=1)
                self.assertEqual(exact.files[0].location, self.location)
                entry = files.metadata(self.location)
                self.assertEqual(entry.provider_version, fixture.version)
                version = files.put_file(self.location, io.BytesIO(b"abc"), size=3)
                self.assertEqual(version.version, "put-version")
                self.assertEqual(version.size, 3)
                files.delete(version)
                self.assertEqual(fixture.requests[-1][2], {"expectedVersion": "put-version"})
                put = next(r for r in fixture.requests if r[0] == "PUT")
                self.assertIn("X-Pangrova-File-Descriptor", put[2])
                self.assertNotIn("Authorization", put[2])
                self.assertEqual([r[3]["operation"] for r in coord.requests],
                                 ["list", "list", "list", "list", "head", "write", "delete"])

    def test_single_put_immutable_ack_matches_provider_version_or_fails_without_replay(self):
        import io
        # Missing fields retain only the previous current-version contract.
        for supplied, accepted in (("put-version", True), (None, True),
                                   ("another-version", False), ("null", False), ("", False), (17, False)):
            with self.subTest(supplied=supplied):
                fixture = FileFixture(3)
                if supplied is not None:
                    fixture.put_immutable_version = supplied
                with fixture.worker() as origin, coordinator(fixture.coord(origin)) as url:
                    with Client(url, allow_insecure=True) as client:
                        files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                        if accepted:
                            version = files.put_file(self.location, io.BytesIO(b"abc"), size=3)
                            self.assertEqual(version.version, "put-version")
                        else:
                            with self.assertRaisesRegex(ProtocolError, "Immutable FILE version differs"):
                                files.put_file(self.location, io.BytesIO(b"abc"), size=3)
                self.assertEqual(sum(event[0] == "PUT" for event in fixture.requests), 1)

    def test_single_put_rejects_a_late_tls_ack_and_does_not_replay(self):
        self._late_single_put_ack(False)

    def test_single_put_timeout_when_tls_read_surfaces_as_short_eof(self):
        self._late_single_put_ack(True)

    def _late_single_put_ack(self, short_eof):
        import io
        import time
        from pathlib import Path

        tls_root = Path(__file__).resolve().parents[3] / (
            "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls")
        tls = str(tls_root / "localhost-cert.pem"), str(tls_root / "localhost-key.pem")
        fixture = FileFixture(3)
        with fixture.worker(tls) as origin:
            coord = fixture.coord(origin)
            original = coord.override
            short_grant = True

            def grant(method, path, body):
                status, payload = original(method, path, body)
                if short_grant and body["operation"] == "write":
                    payload["expiresAtEpochMillis"] = int((datetime.now(timezone.utc)
                        + timedelta(milliseconds=450)).timestamp() * 1000)
                return status, payload

            coord.override = grant
            with coordinator(coord, tls) as url, Client(url, ca_file=tls[0]) as client:
                files = FileClient(client, worker_origins=[origin], ca_file=tls[0], timeout=3)
                if short_eof:
                    # CPython TLS shutdown can return a short body instead of raising
                    # an OSError. Normalize the real timed-out socket's exception to
                    # that alternative read result, without mocking the deadline or I/O.
                    transport_request = files._worker_http.request

                    @contextmanager
                    def eof_request(*args, **kwargs):
                        with transport_request(*args, **kwargs) as response:
                            read = response.read

                            def read_as_eof(*read_args, **read_kwargs):
                                try:
                                    return read(*read_args, **read_kwargs)
                                except OSError:
                                    return b""

                            response.read = read_as_eof
                            yield response

                    files._worker_http.request = eof_request
                fixture.response_mode = "slow-put-ack"
                start = time.monotonic()
                with self.assertRaises(TimeoutError):
                    files.put_file(self.location, io.BytesIO(b"abc"), size=3)
                self.assertLess(time.monotonic() - start, 1.1)
                self.assertTrue(fixture.slow_disconnected.wait(1))
                self.assertEqual(len(fixture.requests), 1)  # Worker accepted bytes; do not replay.
                self.assertEqual(fixture.requests[0][0], "PUT")
                self.assertFalse(files._worker_http._range_deadlines)
                self.assertIsNone(files._worker_http._idle)
                short_grant = False
                fixture.response_mode = "normal"
                observation = files.stat(self.location)
                self.assertEqual(observation.version, fixture.version)
                self.assertEqual([request[0] for request in fixture.requests], ["PUT", "POST"])

    def test_single_put_truncated_ack_before_deadline_is_not_timeout_or_replayed(self):
        import io
        from pathlib import Path

        tls_root = Path(__file__).resolve().parents[3] / (
            "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls")
        tls = str(tls_root / "localhost-cert.pem"), str(tls_root / "localhost-key.pem")
        fixture = FileFixture(3)
        fixture.response_mode = "truncated-put-ack"
        with fixture.worker(tls) as origin:
            coord = fixture.coord(origin)
            with coordinator(coord, tls) as url, Client(url, ca_file=tls[0]) as client:
                files = FileClient(client, worker_origins=[origin], ca_file=tls[0], timeout=5)
                with self.assertRaisesRegex(ProtocolError, "Truncated FILE Worker response"):
                    files.put_file(self.location, io.BytesIO(b"abc"), size=3)
                self.assertEqual([request[0] for request in fixture.requests], ["PUT"])
                self.assertFalse(files._worker_http._range_deadlines)
                self.assertIsNone(files._worker_http._idle)
                fixture.response_mode = "normal"
                self.assertEqual(files.stat(self.location).version, fixture.version)

    def test_single_put_absolute_timeout_cuts_slow_connected_send(self):
        import io
        import time
        from pathlib import Path

        class SlowSource(io.BytesIO):
            def read(self, size=-1):
                time.sleep(0.08)
                return super().read(size)

        tls_root = Path(__file__).resolve().parents[3] / (
            "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls")
        tls = str(tls_root / "localhost-cert.pem"), str(tls_root / "localhost-key.pem")
        fixture = FileFixture(32)
        with fixture.worker(tls) as origin, coordinator(fixture.coord(origin), tls) as url:
            with Client(url, ca_file=tls[0]) as client:
                files = FileClient(client, worker_origins=[origin], ca_file=tls[0], timeout=0.45, chunk_bytes=2)
                start = time.monotonic()
                with self.assertRaises(TimeoutError):
                    files.put_file(self.location, SlowSource(b"abcd" * 8), size=32)
                self.assertLess(time.monotonic() - start, 1.1)
                self.assertFalse(fixture.requests)  # The fixture never read a complete body.
                self.assertFalse(files._worker_http._range_deadlines)
                self.assertIsNone(files._worker_http._idle)

    def test_provider_and_stable_stage_url_receipts_are_not_followed(self):
        fixture = CoordinatorFixture()
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            def response(method, path, body):
                if path.endswith("/presign"):
                    return 200, {"url": "https://store.example.test/object?signature=opaque",
                                 "path": body["path"], "mode": "presigned-read",
                                 "expiresAtEpochMillis": int((datetime.now(timezone.utc) + timedelta(minutes=1)).timestamp() * 1000)}
                return 200, {"url": url + "/v1/stage-files/00000000-0000-0000-0000-000000000001?path=images%2Fitem.png"}
            fixture.override = response
            files = FileClient(client, worker_origins=["http://127.0.0.1:1"], allow_insecure=True)
            signed = files.presign(self.location, read=True)
            self.assertEqual(signed.mode, "presigned-read")
            self.assertNotIn("signature=opaque", repr(signed))
            self.assertTrue(files.stage_url(self.location).startswith(url))
            self.assertEqual(len(fixture.requests), 2)

    def test_explicit_url_lifetime_and_exact_stable_link_receipt(self):
        from urllib.parse import quote
        location = FileLocation("stages", "lake", "raw", "media", "音频/a+b & c.wav")
        fixture = CoordinatorFixture()
        with coordinator(fixture) as origin, Client(origin, allow_insecure=True) as client:
            expiry = int((datetime.now(timezone.utc) + timedelta(minutes=2)).timestamp() * 1000)
            def response(method, path, body):
                if path.endswith("/presign"):
                    return 200, {"url": "https://store.example.test/object?signature=opaque",
                                 "path": body["path"], "mode": "presigned-read", "expiresAtEpochMillis": expiry}
                return 200, {"url": origin + "/v1/stage-files/00000000-0000-0000-0000-000000000001?path="
                                    + quote(body["path"], safe="")}
            fixture.override = response
            files = FileClient(client, worker_origins=["http://127.0.0.1:1"], allow_insecure=True)
            with self.assertRaises(ProtocolError):
                files.presign(location, read=True, ttl_seconds=30)
            self.assertTrue(files.stage_url(location).startswith(origin))
            self.assertEqual(len(fixture.requests), 2)

    def test_verified_batch_preserves_exact_order_and_crosses_four_gib(self):
        boundary = 1 << 32
        fixture = FileFixture(boundary + 21)
        with fixture.worker() as origin:
            coord = fixture.coord(origin)
            with coordinator(coord) as url, Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True, chunk_bytes=3)
                version = FileVersion(self.location, fixture.version, fixture.size, fixture.etag)
                digest = hashlib.sha256(b"x" * 5).hexdigest()
                requests = [VerifiedFileRangeRequest("frame-1", version, boundary - 2, boundary + 3, digest),
                            VerifiedFileRangeRequest("frame-2", version, boundary + 3, boundary + 8, digest)]
                results = list(files.iter_verified_ranges(iter(requests), byte_budget=10))
                self.assertEqual([result.request for result in results], requests)
                self.assertEqual([result.data for result in results], [b"xxxxx", b"xxxxx"])
                self.assertEqual([r[3]["operation"] for r in coord.requests], ["read", "read"])
                self.assertEqual([r[2]["Range"] for r in fixture.requests],
                                 [f"bytes={boundary-2}-{boundary+2}", f"bytes={boundary+3}-{boundary+7}"])

    def test_verified_batch_rejects_bad_manifest_and_budget_before_network(self):
        fixture = FileFixture(16)
        with fixture.worker() as origin:
            coord = fixture.coord(origin)
            with coordinator(coord) as url, Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                version = FileVersion(self.location, fixture.version, fixture.size, fixture.etag)
                request = VerifiedFileRangeRequest("a", version, 0, 5, "0" * 64)
                for requests, budget in (([request, request], 20), ([request], 4), ([], 1),
                                         ([request] * 257, 2048), ([request], True)):
                    with self.assertRaises(ValueError):
                        list(files.iter_verified_ranges(requests, byte_budget=budget))
                self.assertEqual(coord.requests, [])
                self.assertEqual(fixture.requests, [])

    def test_verified_batch_stops_at_digest_or_provider_failure_without_substitution(self):
        fixture = FileFixture(16)
        with fixture.worker() as origin:
            coord = fixture.coord(origin)
            with coordinator(coord) as url, Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                version = FileVersion(self.location, fixture.version, fixture.size, fixture.etag)
                valid = VerifiedFileRangeRequest("a", version, 0, 3, hashlib.sha256(b"xxx").hexdigest())
                wrong = VerifiedFileRangeRequest("b", version, 3, 6, "0" * 64)
                later = VerifiedFileRangeRequest("c", version, 6, 9, valid.sha256)
                results = files.iter_verified_ranges([valid, wrong, later])
                self.assertEqual(next(results).data, b"xxx")
                with self.assertRaisesRegex(ProtocolError, "digest and length"):
                    next(results)
                self.assertEqual(len(fixture.requests), 2)

                fixture.version = "overwritten"
                with self.assertRaises(RequestError):
                    next(files.iter_verified_ranges([valid]))
                self.assertEqual(len(fixture.requests), 3)
                self.assertIn("version=provider-version-42", fixture.requests[-1][1])

    def test_cancelled_verified_batch_does_not_authorize_later_ranges(self):
        fixture = FileFixture(16)
        with fixture.worker() as origin:
            coord = fixture.coord(origin)
            with coordinator(coord) as url, Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                version = FileVersion(self.location, fixture.version, fixture.size, fixture.etag)
                digest = hashlib.sha256(b"x").hexdigest()
                first = VerifiedFileRangeRequest("first", version, 0, 1, digest)
                second = VerifiedFileRangeRequest("cancelled", version, 1, 2, digest)
                results = files.iter_verified_ranges([first, second])
                self.assertEqual(next(results).data, b"x")
                results.close()
                self.assertEqual(len(coord.requests), 1)
                self.assertEqual(len(fixture.requests), 1)

    def test_large_file_range_stream_is_bounded_and_no_auth_forwarded(self):
        fixture = FileFixture(96 * 1024 * 1024)
        with fixture.worker() as origin:
            coord = fixture.coord(origin)
            with coordinator(coord) as url, Client(url, token="coordinator-only", allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True, chunk_bytes=256 * 1024)
                version = files.stat(self.location)
                digest = hashlib.sha256()
                count = 0
                tracemalloc.start()
                try:
                    with files.open_range(version, start=17, stop=version.size - 19) as chunks:
                        for chunk in chunks:
                            self.assertLessEqual(len(chunk), 256 * 1024)
                            count += len(chunk)
                            digest.update(chunk)
                    _, peak = tracemalloc.get_traced_memory()
                finally:
                    tracemalloc.stop()
                self.assertEqual(count, version.size - 36)
                self.assertLess(peak, 8 * 1024 * 1024)
                expected = hashlib.sha256()
                block = b"x" * (256 * 1024)
                full, tail = divmod(count, len(block))
                for _ in range(full):
                    expected.update(block)
                expected.update(block[:tail])
                self.assertEqual(digest.digest(), expected.digest())
                self.assertTrue(all("Authorization" not in headers for _, _, headers in fixture.requests))
                self.assertEqual([r[3]["operation"] for r in coord.requests], ["head", "read"])
                self.assertEqual(fixture.requests[-1][2]["If-Match"], fixture.etag)

    def test_structurally_valid_truncated_metadata_is_rejected(self):
        fixture = FileFixture(1024)
        fixture.response_mode = "truncated-stat"
        with fixture.worker() as origin, coordinator(fixture.coord(origin)) as url:
            with Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                with self.assertRaisesRegex(ProtocolError, "Truncated FILE Worker"):
                    files.stat(self.location)

    def test_changed_current_version_fails_instead_of_returning_replacement(self):
        fixture = FileFixture(1024)
        with fixture.worker() as origin, coordinator(fixture.coord(origin)) as url:
            with Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                version = files.stat(self.location)
                fixture.version = "replacement-version"
                with self.assertRaises(RequestError) as failure:
                    with files.open_range(version) as chunks:
                        next(chunks)
                self.assertEqual(failure.exception.status, 412)

    def test_short_range_or_changed_entity_is_rejected(self):
        fixture = FileFixture(1024)
        with fixture.worker() as origin, coordinator(fixture.coord(origin)) as url:
            with Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True, chunk_bytes=128)
                version = files.stat(self.location)
                fixture.response_mode = "short"
                with self.assertRaisesRegex(ProtocolError, "ended before"):
                    with files.open_range(version) as chunks:
                        for _ in chunks:
                            pass
                fixture.response_mode = "wrong-etag"
                with self.assertRaisesRegex(ProtocolError, "identity differs"):
                    with files.open_range(version):
                        pass

    def test_rejects_ambiguous_range_framing_before_delivery(self):
        fixture = FileFixture(1024)
        with fixture.worker() as origin, coordinator(fixture.coord(origin)) as url:
            with Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                version = files.stat(self.location)
                for mode in ("duplicate-range", "duplicate-length", "duplicate-etag",
                             "duplicate-encoding", "ambiguous-transfer"):
                    fixture.response_mode = mode
                    with self.subTest(mode=mode), self.assertRaises(ProtocolError):
                        with files.open_range(version) as chunks:
                            self.fail("Ambiguous range headers admitted before byte delivery")
                fixture.response_mode = "normal"
                with files.open_range(version) as chunks:
                    self.assertEqual(b"".join(chunks), b"x" * 1024)

    def test_expired_grant_interrupts_slow_body_and_headers_and_releases_socket(self):
        from pathlib import Path
        import time
        tls = Path(__file__).resolve().parents[3] / (
            "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls")
        cert, key = str(tls / "localhost-cert.pem"), str(tls / "localhost-key.pem")
        for transport in (None, (cert, key)):
            for mode in ("slow-drip", "slow-headers"):
                with self.subTest(tls=transport is not None, mode=mode):
                    fixture = FileFixture(24)
                    with fixture.worker(transport) as origin:
                        coord = fixture.coord(origin)
                        original = coord.override

                        def short_grant(method, path, body):
                            status, payload = original(method, path, body)
                            if body["operation"] == "read":
                                payload["expiresAtEpochMillis"] = int((datetime.now(timezone.utc)
                                                                + timedelta(milliseconds=350)).timestamp() * 1000)
                            return status, payload

                        coord.override = short_grant
                        with coordinator(coord) as url, Client(url, allow_insecure=True) as client:
                            files = FileClient(client, worker_origins=[origin], allow_insecure=transport is None,
                                               ca_file=cert if transport is not None else None,
                                               timeout=3, chunk_bytes=24)
                            version = files.stat(self.location)
                            fixture.response_mode = mode
                            started = time.monotonic()
                            with self.assertRaises(TimeoutError):
                                with files.open_range(version) as chunks:
                                    list(chunks)
                            elapsed = time.monotonic() - started
                            self.assertLess(elapsed, 0.7, f"Expired grant held transport for {elapsed:.3f}s")
                            self.assertTrue(fixture.slow_disconnected.wait(1))
                            self.assertFalse(files._worker_http._range_deadlines)
                            watcher = files._worker_http._watchdog
                        self.assertIsNotNone(watcher)
                        watcher.join(1)
                        self.assertFalse(watcher.is_alive())

    def test_control_grant_bounds_head_and_list_and_releases_socket(self):
        from pathlib import Path
        import time
        tls = Path(__file__).resolve().parents[3] / (
            "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls")
        cert, key = str(tls / "localhost-cert.pem"), str(tls / "localhost-key.pem")
        for transport in (None, (cert, key)):
            for operation in ("head", "list"):
                with self.subTest(tls=transport is not None, operation=operation):
                    fixture = FileFixture(24)
                    with fixture.worker(transport) as origin:
                        coord = fixture.coord(origin)
                        original = coord.override

                        def short_grant(method, path, body):
                            status, payload = original(method, path, body)
                            payload["expiresAtEpochMillis"] = int((datetime.now(timezone.utc)
                                                                  + timedelta(milliseconds=350)).timestamp() * 1000)
                            return status, payload

                        coord.override = short_grant
                        with coordinator(coord) as url, Client(url, allow_insecure=True) as client:
                            files = FileClient(client, worker_origins=[origin], allow_insecure=transport is None,
                                               ca_file=cert if transport is not None else None, timeout=3)
                            space = FileSpace(self.location.kind, self.location.catalog,
                                              self.location.schema, self.location.space)

                            def read():
                                return (files.metadata(self.location) if operation == "head"
                                        else files.list_page(space, prefix="images"))

                            self.assertIsNotNone(read())  # Actual fresh short grant is legal.
                            fixture.response_mode = "slow-control-body"
                            started = time.monotonic()
                            with self.assertRaises(TimeoutError):
                                read()
                            self.assertLess(time.monotonic() - started, 0.9)
                            self.assertTrue(fixture.slow_disconnected.wait(1))
                            self.assertFalse(files._worker_http._range_deadlines)
                            fixture.response_mode = "normal"
                            self.assertIsNotNone(read())  # Fresh independent grant, no replay.
                            self.assertEqual(len(fixture.requests), 3)
                            self.assertEqual([r[3]["operation"] for r in coord.requests], [operation] * 3)

    def test_expiring_one_range_does_not_cancel_another_active_range(self):
        from concurrent.futures import ThreadPoolExecutor
        fixture = FileFixture(48)
        with fixture.worker() as origin:
            coord = fixture.coord(origin)
            original = coord.override

            def short_grant(method, path, body):
                status, payload = original(method, path, body)
                if body["operation"] == "read":
                    payload["expiresAtEpochMillis"] = int((datetime.now(timezone.utc)
                                                            + timedelta(milliseconds=350)).timestamp() * 1000)
                return status, payload

            coord.override = short_grant
            with coordinator(coord) as url, Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True, chunk_bytes=24)
                version = files.stat(self.location)
                fixture.response_mode = "slow-first"
                def read_range(start, stop):
                    with files.open_range(version, start=start, stop=stop) as chunks:
                        return b"".join(chunks)

                with ThreadPoolExecutor(max_workers=2) as executor:
                    slow = executor.submit(read_range, 0, 24)
                    self.assertTrue(fixture.slow_entered.wait(1))
                    quick = executor.submit(read_range, 24, 48)
                    self.assertEqual(quick.result(timeout=1), b"x" * 24)
                    with self.assertRaises(TimeoutError):
                        slow.result(timeout=1)
                self.assertFalse(files._worker_http._range_deadlines)
                self.assertTrue(fixture.slow_disconnected.wait(1))

    def test_unavailable_deadline_watcher_fails_closed_and_allows_a_fresh_grant(self):
        from unittest.mock import patch
        from pangrova import PangrovaError
        fixture = FileFixture(16)
        with fixture.worker() as origin, coordinator(fixture.coord(origin)) as url:
            with Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                version = files.stat(self.location)
            # HEAD also has an absolute deadline now. Use a fresh transport to
            # exercise unavailable watcher startup rather than its idle reuse.
            with Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                with patch("pangrova._file_worker_http.Thread") as unavailable:
                    unavailable.return_value.start.side_effect = RuntimeError("cannot spawn")
                    with self.assertRaisesRegex(PangrovaError, "Could not enforce"):
                        with files.open_range(version):
                            self.fail("Unbounded range response admitted")
                self.assertFalse(files._worker_http._range_deadlines)
                self.assertIsNone(files._worker_http._watchdog)
                with files.open_range(version) as chunks:
                    self.assertEqual(b"".join(chunks), b"x" * 16)

    def test_redirect_denied_and_early_close_then_resume(self):
        fixture = FileFixture(1024 * 1024)
        with fixture.worker() as origin, coordinator(fixture.coord(origin)) as url:
            with Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True, chunk_bytes=1024)
                version = files.stat(self.location)
                fixture.response_mode = "redirect"
                with self.assertRaises(RequestError) as failure:
                    with files.open_range(version):
                        pass
                self.assertEqual(failure.exception.status, 307)
                fixture.response_mode = "normal"
                with files.open_range(version) as chunks:
                    first = next(chunks)
                # New signed grant and exact current version; application owns cursor.
                with files.open_range(version, start=len(first)) as chunks:
                    self.assertEqual(sum(map(len, chunks)), version.size - len(first))
                self.assertEqual(fixture.requests[-1][2]["Range"], "bytes=1024-1048575")


class MultipartFixture:
    def __init__(self, part_size=64 * 1024 * 1024, path="images/item.png"):
        self.part_size = part_size
        self.path = path
        self.content_type = None
        self.part_sizes = []
        self.part_digests = []
        self.requests = []
        self.completion_calls = 0
        self.abort_calls = 0
        self.fail_part = False
        self.part_admission_error = None
        self.fail_complete = False
        self.drop_part_reply = False
        self.worker_peers = []
        self.after_begin = None
        self.slow_ack = False
        self.slow_ack_disconnected = threading.Event()

    @contextmanager
    def worker(self, tls=None):
        import json
        import socket
        import ssl
        owner = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1" if tls else "HTTP/1.0"

            def setup(self):
                super().setup()
                self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

            def log_message(self, *args):
                pass

            def handle(self):
                try:
                    super().handle()
                except ssl.SSLError as failure:
                    if failure.reason != "UNEXPECTED_EOF_WHILE_READING":
                        raise

            def send_json(self, body, status=200):
                payload = json.dumps(body).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                if owner.slow_ack:
                    import time
                    try:
                        for byte in payload:
                            self.wfile.write(bytes([byte]))
                            self.wfile.flush()
                            time.sleep(0.035)
                    except (BrokenPipeError, ConnectionResetError, SSLEOFError):
                        owner.slow_ack_disconnected.set()
                        self.close_connection = True
                    return
                self.wfile.write(payload)

            def do_POST(self):
                owner.worker_peers.append(self.client_address)
                length = int(self.headers["Content-Length"])
                body = json.loads(self.rfile.read(length))
                owner.requests.append((self.command, self.path, body))
                if self.path == "/v1/file-space/multipart/begin":
                    owner.content_type = body["contentType"]
                    self.send_json({"uploadId": "signed-fixture-upload",
                                    "descriptor": body["descriptor"], "signature": body["signature"],
                                    "partSize": owner.part_size,
                                    "expiresAtEpochMillis": int((datetime.now(timezone.utc) + timedelta(hours=1)).timestamp() * 1000)})
                    if owner.after_begin is not None:
                        owner.after_begin(self)
                elif self.path == "/v1/file-space/multipart/complete":
                    owner.completion_calls += 1
                    if owner.fail_complete:
                        self.send_json({}, 503)
                        return
                    ack = {"path": owner.path, "size": sum(owner.part_sizes),
                           "providerVersion": "published-version", "etag": "completed-tag",
                           "contentType": owner.content_type}
                    if hasattr(owner, "complete_immutable_version"):
                        ack["immutableVersionId"] = owner.complete_immutable_version
                    self.send_json(ack)
                else:
                    self.send_error(404)

            def do_PUT(self):
                owner.worker_peers.append(self.client_address)
                query = parse_qs(urlsplit(self.path).query)
                size = length = int(self.headers["Content-Length"])
                digest = hashlib.sha256()
                while length:
                    part = self.rfile.read(min(64 * 1024, length))
                    if not part:
                        self.close_connection = True
                        return
                    length -= len(part)
                    digest.update(part)
                if owner.part_admission_error is not None:
                    code = owner.part_admission_error
                    owner.part_admission_error = None
                    self.send_json({"error_code": code, "error_type": "USER_ERROR", "message": "busy"}, 429)
                    return
                owner.part_sizes.append(size)
                owner.part_digests.append(digest.hexdigest())
                number = int(query["partNumber"][0])
                owner.requests.append((self.command, self.path, dict(self.headers)))
                if owner.drop_part_reply:
                    self.close_connection = True
                    return
                if owner.fail_part:
                    self.send_json({}, 503)
                    return
                self.send_json({"partNumber": number, "etag": f"etag-{number}", "size": size})

            def do_DELETE(self):
                owner.abort_calls += 1
                self.send_response(204)
                self.end_headers()

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        if tls:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(*tls)
            server.socket = context.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"https://localhost:{server.server_port}" if tls else f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()
            server.server_close()

    def coord(self, origin):
        fixture = CoordinatorFixture()
        count = 0
        def response(method, path, body):
            nonlocal count
            count += 1
            return 200, {"workerUrl": origin, "descriptor": f"grant-{count}", "signature": "fixture-signature",
                         "path": body["path"], "operation": body["operation"],
                         "expiresAtEpochMillis": int((datetime.now(timezone.utc) + timedelta(minutes=5)).timestamp() * 1000)}
        fixture.override = response
        return fixture


class MultipartClientTest(unittest.TestCase):
    location = FileClientTest.location

    def test_tls_multipart_reuses_only_complete_ack_and_does_not_replay_a_lost_reply(self):
        import io
        from pathlib import Path
        from pangrova.files import MultipartOutcomeUncertain

        root = Path(__file__).resolve().parents[3]
        tls_root = root / ("pangrova-testing/pangrova-testing-integration-tests/"
                           "src/test/resources/shuffle-fixture/tls")
        tls = str(tls_root / "localhost-cert.pem"), str(tls_root / "localhost-key.pem")
        fixture = MultipartFixture(part_size=4)
        with fixture.worker(tls) as origin, coordinator(fixture.coord(origin), tls) as url:
            with Client(url, ca_file=tls[0], token="coordinator-only") as client:
                files = FileClient(client, worker_origins=[origin], ca_file=tls[0], chunk_bytes=2)
                source = io.BytesIO(b"abcdefghijkl")
                durable = []
                receipt = files.begin_upload(self.location, total_bytes=12, content_type="image/png")
                receipt = files.bind_upload_source(receipt, source, durable.append)
                first = files.upload_next_part(receipt, source, durable.append)
                second = files.upload_next_part(first, source, durable.append)
                self.assertEqual(len(set(fixture.worker_peers)), 1)
                self.assertEqual(len(fixture.worker_peers), 3)
                first_queries = [parse_qs(urlsplit(req[1]).query) for req in fixture.requests if req[0] == "PUT"]
                self.assertEqual([q["descriptor"] for q in first_queries], [["grant-2"], ["grant-3"]])
                for request in fixture.requests[1:]:
                    self.assertNotIn("Authorization", request[2])
                fixture.drop_part_reply = True
                with self.assertRaises(MultipartOutcomeUncertain) as lost:
                    files.upload_next_part(second, source, durable.append)
                self.assertEqual(lost.exception.receipt.part_attempted, 3)
                self.assertEqual(durable[-1], lost.exception.receipt)
                self.assertEqual(fixture.part_sizes, [4, 4, 4])
                self.assertEqual(fixture.completion_calls, 0)
                with self.assertRaises(ValueError):
                    files.upload_next_part(durable[-1], source, durable.append)
                self.assertEqual(len(fixture.worker_peers), 4)
                self.assertIsNone(files._worker_http._idle)
            with Client(url, ca_file=tls[0]) as next_client:
                new_files = FileClient(next_client, worker_origins=[origin], ca_file=tls[0])
                new_files.begin_upload(self.location, total_bytes=4, content_type="image/png")
                idle_socket = new_files._worker_http._idle[1].sock
                self.assertGreaterEqual(idle_socket.fileno(), 0)
            self.assertEqual(idle_socket.fileno(), -1)
            self.assertIsNone(new_files._worker_http._idle)

    def test_multipart_slow_tls_ack_after_grant_expiry_preserves_uncertainty(self):
        import io
        import time
        from pathlib import Path
        from pangrova.files import MultipartOutcomeUncertain, MultipartReceipt

        root = Path(__file__).resolve().parents[3]
        tls_root = root / ("pangrova-testing/pangrova-testing-integration-tests/"
                           "src/test/resources/shuffle-fixture/tls")
        tls = str(tls_root / "localhost-cert.pem"), str(tls_root / "localhost-key.pem")
        for phase in ("part", "complete"):
            with self.subTest(phase=phase):
                fixture = MultipartFixture(part_size=4)
                with fixture.worker(tls) as origin:
                    coord = fixture.coord(origin)
                    original = coord.override
                    short = False

                    def grant(method, path, body):
                        status, payload = original(method, path, body)
                        if short:
                            payload["expiresAtEpochMillis"] = int((datetime.now(timezone.utc)
                                + timedelta(milliseconds=450)).timestamp() * 1000)
                        return status, payload

                    coord.override = grant
                    with coordinator(coord, tls) as url, Client(url, ca_file=tls[0]) as client:
                        files = FileClient(client, worker_origins=[origin], ca_file=tls[0], timeout=3)
                        saved = []
                        source = io.BytesIO(b"abcdefgh")
                        receipt = files.begin_upload(self.location, total_bytes=8, content_type="image/png")
                        receipt = files.bind_upload_source(receipt, source, saved.append)
                        receipt = files.upload_next_part(receipt, source, saved.append)
                        if phase == "complete":
                            receipt = files.upload_next_part(receipt, source, saved.append)
                        short = True
                        fixture.slow_ack = True
                        started = time.monotonic()
                        with self.assertRaises(MultipartOutcomeUncertain) as lost:
                            if phase == "part":
                                files.upload_next_part(receipt, source, saved.append)
                            else:
                                files.complete_upload(receipt, saved.append)
                        self.assertLess(time.monotonic() - started, 1.1)
                        pending = MultipartReceipt.from_dict(saved[-1].to_dict())
                        self.assertEqual(pending, lost.exception.receipt)
                        self.assertEqual(pending.accepted_bytes, 4 if phase == "part" else 8)
                        self.assertEqual(pending.part_attempted, 2 if phase == "part" else None)
                        self.assertEqual(pending.completion_attempted, phase == "complete")
                        self.assertEqual(fixture.part_sizes, [4, 4])
                        self.assertEqual(fixture.completion_calls, int(phase == "complete"))
                        self.assertIsNone(files._worker_http._idle)
                        self.assertFalse(files._worker_http._range_deadlines)
                        self.assertTrue(fixture.slow_ack_disconnected.wait(1))
                        with self.assertRaises(ValueError):
                            files.upload_next_part(pending, source, saved.append)
                        with self.assertRaises(ValueError):
                            files.complete_upload(pending, saved.append)
                        # A fresh unrelated session remains usable, without replaying this mutation.
                        fixture.slow_ack = False
                        short = False
                        files.begin_upload(self.location, total_bytes=4, content_type="image/png")
                        self.assertEqual(fixture.part_sizes, [4, 4])

    def test_multipart_absolute_timeout_cuts_slow_connected_send(self):
        import io
        import time
        from pathlib import Path
        from pangrova.files import MultipartOutcomeUncertain

        class SlowSource(io.BytesIO):
            slow = False

            def read(self, size=-1):
                if self.slow:
                    time.sleep(0.08)
                return super().read(size)

        root = Path(__file__).resolve().parents[3]
        tls_root = root / ("pangrova-testing/pangrova-testing-integration-tests/"
                           "src/test/resources/shuffle-fixture/tls")
        tls = str(tls_root / "localhost-cert.pem"), str(tls_root / "localhost-key.pem")
        fixture = MultipartFixture(part_size=32)
        with fixture.worker(tls) as origin, coordinator(fixture.coord(origin), tls) as url:
            with Client(url, ca_file=tls[0]) as client:
                files = FileClient(client, worker_origins=[origin], ca_file=tls[0], timeout=0.45, chunk_bytes=2)
                saved = []
                source = SlowSource(b"abcd" * 8)
                receipt = files.begin_upload(self.location, total_bytes=32, content_type="image/png")
                receipt = files.bind_upload_source(receipt, source, saved.append)
                source.slow = True
                start = time.monotonic()
                with self.assertRaises(MultipartOutcomeUncertain) as lost:
                    files.upload_next_part(receipt, source, saved.append)
                self.assertLess(time.monotonic() - start, 1.1)
                self.assertEqual(saved[-1], lost.exception.receipt)
                self.assertEqual(saved[-1].accepted_bytes, 0)
                self.assertEqual(saved[-1].part_attempted, 1)
                self.assertFalse(fixture.part_sizes)
                self.assertFalse(files._worker_http._range_deadlines)
                self.assertIsNone(files._worker_http._idle)
                self.assertEqual(fixture.completion_calls, 0)
                with self.assertRaises(ValueError):
                    files.upload_next_part(saved[-1], source, saved.append)

    def test_idle_tls_application_data_is_discarded_before_next_mutation(self):
        import io
        from pathlib import Path

        root = Path(__file__).resolve().parents[3]
        tls_root = root / ("pangrova-testing/pangrova-testing-integration-tests/"
                           "src/test/resources/shuffle-fixture/tls")
        tls = str(tls_root / "localhost-cert.pem"), str(tls_root / "localhost-key.pem")
        fixture = MultipartFixture(part_size=4)
        inject, sent = threading.Event(), threading.Event()

        def stray_byte(handler):
            if inject.wait(1):
                handler.wfile.write(b"x")
                handler.wfile.flush()
                sent.set()

        fixture.after_begin = stray_byte
        with fixture.worker(tls) as origin, coordinator(fixture.coord(origin), tls) as url:
            with Client(url, ca_file=tls[0]) as client:
                files = FileClient(client, worker_origins=[origin], ca_file=tls[0])
                source = io.BytesIO(b"abcd")
                receipt = files.begin_upload(self.location, total_bytes=4, content_type="image/png")
                inject.set()
                self.assertTrue(sent.wait(1))
                receipt = files.bind_upload_source(receipt, source, lambda _: None)
                final = files.upload_next_part(receipt, source, lambda _: None)
                self.assertEqual(final.accepted_bytes, 4)
                self.assertEqual(len(set(fixture.worker_peers)), 2)
                self.assertEqual(fixture.part_digests, [hashlib.sha256(b"abcd").hexdigest()])

    def test_only_the_worker_pre_provider_rejection_restores_the_original_receipt(self):
        import io
        from pangrova.files import MultipartOutcomeUncertain, MultipartPartNotAdmitted, MultipartReceipt

        fixture = MultipartFixture(part_size=4)
        with fixture.worker() as origin, coordinator(fixture.coord(origin)) as url:
            with Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True, chunk_bytes=2)
                source = io.BytesIO(b"abcdefgh")
                durable = []
                receipt = files.begin_upload(self.location, total_bytes=8, content_type="image/png")
                receipt = files.bind_upload_source(receipt, source, durable.append)
                first = files.upload_next_part(receipt, source, durable.append)
                fixture.part_admission_error = "FILE-0008"
                with self.assertRaises(MultipartPartNotAdmitted) as blocked:
                    files.upload_next_part(first, source, durable.append)
                self.assertEqual(blocked.exception.receipt, first)
                self.assertEqual(durable[-1], first)
                self.assertEqual(source.tell(), 4)
                self.assertEqual(fixture.part_sizes, [4])
            # The resumed client has only the persisted receipt and a freshly reopened source.
            with Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True, chunk_bytes=2)
                resumed = MultipartReceipt.from_dict(durable[-1].to_dict())
                source = io.BytesIO(b"abcdefgh")
                source.seek(resumed.accepted_bytes)
                final = files.upload_next_part(resumed, source, durable.append)
                self.assertEqual(fixture.part_sizes, [4, 4])
                self.assertEqual(files.complete_upload(final, durable.append).size, 8)

            with Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True, chunk_bytes=2)
                source = io.BytesIO(b"abcdefgh")
                distinct = files.begin_upload(self.location, total_bytes=8, content_type="image/png")
                distinct = files.bind_upload_source(distinct, source, durable.append)
                first_of_distinct = files.upload_next_part(distinct, source, durable.append)
                fixture.part_admission_error = "UNRELATED_THROTTLE"
                with self.assertRaises(MultipartOutcomeUncertain) as lost:
                    files.upload_next_part(first_of_distinct, source, durable.append)
                self.assertEqual(lost.exception.receipt.part_attempted, 2)
                self.assertEqual(durable[-1], lost.exception.receipt)

    def test_worker_upload_block_is_bounded_by_config_and_uses_fewer_source_reads(self):
        import io

        class CountReads(io.BytesIO):
            largest = 0
            calls = 0

            def read(self, size=-1):
                self.calls += 1
                self.largest = max(self.largest, size)
                return super().read(size)

        content = b"abcd" * (64 * 1024)
        for bound in (16 * 1024, 256 * 1024):
            wire_block = min(bound, 64 * 1024)
            fixture = MultipartFixture(part_size=len(content))
            with fixture.worker() as origin, coordinator(fixture.coord(origin)) as url:
                with Client(url, allow_insecure=True) as client:
                    file = FileClient(client, worker_origins=[origin], allow_insecure=True, chunk_bytes=bound)
                    source = CountReads(content)
                    receipt = file.begin_upload(self.location, total_bytes=len(content), content_type="image/png")
                    receipt = file.bind_upload_source(receipt, source, lambda _: None)
                    source.calls = source.largest = 0
                    assert file.upload_next_part(receipt, source, lambda _: None).accepted_bytes == len(content)
                    self.assertEqual(source.calls, len(content) // wire_block)
                    self.assertEqual(source.largest, wire_block)
                    self.assertEqual(fixture.part_digests, [hashlib.sha256(content).hexdigest()])

    def test_large_multipart_stream_uses_fresh_grants_and_exact_durable_receipts(self):
        import tempfile
        import json
        from pangrova.files import MultipartReceipt
        total = 70 * 1024 * 1024
        fixture = MultipartFixture()
        with fixture.worker() as origin:
            coord = fixture.coord(origin)
            with coordinator(coord) as url, Client(url, token="coordinator-only", allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True, chunk_bytes=256 * 1024)
                persisted = []
                def save(receipt):
                    persisted.append(MultipartReceipt.from_dict(json.loads(json.dumps(receipt.to_dict()))))
                receipt = files.begin_upload(self.location, total_bytes=total, content_type="image/png")
                save(receipt)
                self.assertIsNone(receipt.to_dict()["sourceManifest"])
                with tempfile.TemporaryFile() as source:
                    source.truncate(total)
                    tracemalloc.start()
                    try:
                        with self.assertRaisesRegex(ValueError, "bound source manifest"):
                            files.upload_next_part(receipt, source, save)
                        self.assertEqual(fixture.part_sizes, [])
                        receipt = files.bind_upload_source(receipt, source, save)
                        while receipt.accepted_bytes < total:
                            receipt = files.upload_next_part(receipt, source, save)
                        version = files.complete_upload(receipt, save)
                        _, peak = tracemalloc.get_traced_memory()
                    finally:
                        tracemalloc.stop()
                self.assertLess(peak, 8 * 1024 * 1024)
                self.assertEqual(version.size, total)
                self.assertEqual(version.version, "published-version")
                self.assertEqual(fixture.part_sizes, [64 * 1024 * 1024, 6 * 1024 * 1024])
                self.assertEqual([part.number for part in receipt.parts], [1, 2])
                expected = [{"partNumber": 1, "etag": "etag-1", "size": 64 * 1024 * 1024},
                            {"partNumber": 2, "etag": "etag-2", "size": 6 * 1024 * 1024}]
                self.assertEqual(fixture.requests[-1][2]["parts"], expected)
                self.assertEqual(fixture.requests[-1][2]["descriptor"], "grant-4")
                self.assertEqual([r[3]["operation"] for r in coord.requests], ["write"] * 4)
                self.assertEqual([r.part_attempted for r in persisted], [None, None, 1, None, 2, None, None])
                self.assertTrue(persisted[-1].completion_attempted)
                self.assertEqual(tuple(part.source_sha256 for part in receipt.parts), receipt.source_manifest.part_sha256)
                self.assertIsNotNone(receipt.to_dict()["sourceManifest"])
                self.assertTrue(all("sourceSha256" in part for part in receipt.to_dict()["parts"]))

    def test_bound_audio_file_resumes_from_serialized_receipt_with_bounded_memory(self):
        import json
        from pathlib import Path
        import tempfile
        import wave
        from pangrova.files import MultipartReceipt

        location = FileLocation("stages", "lake", "data", "incoming", "audio/sample.wav")
        fixture = MultipartFixture(path=location.path)
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "sample.wav"
            receipt_path = Path(temp) / "receipt.json"
            # Genuine WAV container and PCM frames, deliberately crossing 64 MiB part boundary.
            # Generate incrementally; no large in-memory audio allocation.
            with wave.open(str(path), "wb") as output:
                output.setparams((1, 2, 16000, 0, "NONE", "not compressed"))
                frames = b"\x00\x10\x00\xf0" * (16 * 1024)
                for _ in range(1120):
                    output.writeframesraw(frames)
            total = path.stat().st_size
            with wave.open(str(path), "rb") as parsed:
                self.assertEqual(parsed.getnchannels(), 1)
                self.assertEqual(parsed.getnframes() * 2 + 44, total)
            expected = hashlib.sha256()
            with path.open("rb") as source:
                while chunk := source.read(256 * 1024):
                    expected.update(chunk)

            def save(receipt):
                receipt_path.write_text(json.dumps(receipt.to_dict()), encoding="utf-8")

            with fixture.worker() as origin, coordinator(fixture.coord(origin)) as url:
                tracemalloc.start()
                try:
                    with Client(url, allow_insecure=True) as client, path.open("rb") as source:
                        files = FileClient(client, worker_origins=[origin], allow_insecure=True,
                                           chunk_bytes=256 * 1024)
                        receipt = files.begin_upload(location, total_bytes=total, content_type="audio/wav")
                        save(receipt)
                        receipt = files.bind_upload_source(receipt, source, save)
                        self.assertEqual(source.tell(), 0)
                        self.assertEqual(receipt.source_manifest.sha256, expected.hexdigest())
                        self.assertEqual(fixture.part_sizes, [])
                        receipt = files.upload_next_part(receipt, source, save)
                        self.assertEqual(receipt.accepted_bytes, fixture.part_size)
                        self.assertEqual(receipt.parts[0].source_sha256, receipt.source_manifest.part_sha256[0])
                    # Discard client and source handles. Restore the caller-owned durable content-bound receipt.
                    restored = MultipartReceipt.from_dict(json.loads(receipt_path.read_text(encoding="utf-8")))
                    self.assertEqual(restored, receipt)
                    with Client(url, allow_insecure=True) as client, path.open("rb") as source:
                        files = FileClient(client, worker_origins=[origin], allow_insecure=True,
                                           chunk_bytes=256 * 1024)
                        source.seek(restored.accepted_bytes)
                        completed = files.upload_next_part(restored, source, save)
                        version = files.complete_upload(completed, save)
                    _, peak = tracemalloc.get_traced_memory()
                finally:
                    tracemalloc.stop()
                self.assertLess(peak, 8 * 1024 * 1024)
                self.assertEqual(version.size, total)
                self.assertEqual(version.content_type, "audio/wav")
                self.assertEqual(fixture.part_sizes, [fixture.part_size, total - fixture.part_size])
                self.assertEqual(fixture.part_digests, list(completed.source_manifest.part_sha256))
                self.assertEqual(tuple(p.source_sha256 for p in completed.parts),
                                 completed.source_manifest.part_sha256)
                # The Worker wire contract has no source-manifest fields; only local receipt carries them.
                self.assertTrue(all("sourceSha256" not in part for part in fixture.requests[-1][2]["parts"]))
                self.assertNotIn("sourceManifest", fixture.requests[-1][2])
                self.assertEqual(fixture.completion_calls, 1)

    def test_same_size_mutated_resume_part_cannot_be_acknowledged_or_completed(self):
        import io
        import json
        from pangrova.files import MultipartOutcomeUncertain, MultipartReceipt

        fixture = MultipartFixture(part_size=4)
        with fixture.worker() as origin, coordinator(fixture.coord(origin)) as url:
            with Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True, chunk_bytes=2)
                original = io.BytesIO(b"abcdefgh")
                saved = []
                receipt = files.begin_upload(self.location, total_bytes=8, content_type="image/png")
                receipt = files.bind_upload_source(receipt, original, saved.append)
                receipt = files.upload_next_part(receipt, original, saved.append)
            restored = MultipartReceipt.from_dict(json.loads(json.dumps(receipt.to_dict())))
            mutated = io.BytesIO(b"abcdEFGH")
            mutated.seek(restored.accepted_bytes)
            with Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True, chunk_bytes=2)
                with self.assertRaises(MultipartOutcomeUncertain) as failure:
                    files.upload_next_part(restored, mutated, saved.append)
                self.assertIsInstance(failure.exception.__cause__, ProtocolError)
                self.assertIn("bound source SHA-256", str(failure.exception.__cause__))
                attempted = failure.exception.receipt
                self.assertEqual(attempted, saved[-1])
                self.assertEqual(attempted.part_attempted, 2)
                self.assertEqual(attempted.accepted_bytes, 4)
                self.assertEqual(attempted.source_manifest, restored.source_manifest)
                self.assertNotEqual(fixture.part_digests[-1], attempted.source_manifest.part_sha256[1])
                with self.assertRaisesRegex(ValueError, "outcome uncertain"):
                    files.complete_upload(attempted, saved.append)
                with self.assertRaisesRegex(ValueError, "outcome uncertain"):
                    files.upload_next_part(attempted, mutated, saved.append)
                self.assertEqual(fixture.completion_calls, 0)
                files.abort_upload(attempted)
                self.assertEqual(fixture.abort_calls, 1)

    def test_source_binding_is_bounded_once_and_restored_parts_need_exact_evidence(self):
        import io
        import json
        from pangrova.files import MultipartReceipt

        fixture = MultipartFixture(part_size=4)
        with fixture.worker() as origin, coordinator(fixture.coord(origin)) as url:
            with Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True, chunk_bytes=2)
                receipt = files.begin_upload(self.location, total_bytes=8, content_type="image/png")
                saved = []
                invalid = io.BytesIO(b"abc")
                with self.assertRaisesRegex(ValueError, "length differs"):
                    files.bind_upload_source(receipt, invalid, saved.append)
                self.assertEqual(invalid.tell(), 0)
                self.assertEqual(saved, [])
                source = io.BytesIO(b"abcdefgh")
                bound = files.bind_upload_source(receipt, source, saved.append)
                self.assertEqual(saved, [bound])
                self.assertEqual(source.tell(), 0)
                with self.assertRaisesRegex(ValueError, "exactly once"):
                    files.bind_upload_source(bound, source, saved.append)
                self.assertEqual(fixture.part_sizes, [])
                accepted = files.upload_next_part(bound, source, saved.append)
                wire = accepted.to_dict()
                self.assertEqual(MultipartReceipt.from_dict(json.loads(json.dumps(wire))), accepted)
                wire["parts"][0]["sourceSha256"] = "0" * 64
                with self.assertRaisesRegex(ValueError, "bound source manifest"):
                    MultipartReceipt.from_dict(wire)
                wire = accepted.to_dict()
                del wire["sourceManifest"]
                with self.assertRaisesRegex(ValueError, "bound source manifest"):
                    MultipartReceipt.from_dict(wire)
                wire = accepted.to_dict()
                wire["parts"][0].pop("sourceSha256")
                with self.assertRaisesRegex(ValueError, "bound source manifest"):
                    MultipartReceipt.from_dict(wire)
                wire = accepted.to_dict()
                wire["sourceManifest"]["partSha256"].pop()
                with self.assertRaisesRegex(ValueError, "part digests"):
                    MultipartReceipt.from_dict(wire)

    def test_uncertain_part_blocks_retry_and_completion_but_explicit_abort(self):
        import io
        from pangrova.files import MultipartOutcomeUncertain
        fixture = MultipartFixture()
        fixture.fail_part = True
        with fixture.worker() as origin, coordinator(fixture.coord(origin)) as url:
            with Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                receipt = files.begin_upload(self.location, total_bytes=3, content_type="image/png")
                saved = []
                receipt = files.bind_upload_source(receipt, io.BytesIO(b"abc"), saved.append)
                with self.assertRaises(MultipartOutcomeUncertain) as failure:
                    files.upload_next_part(receipt, io.BytesIO(b"abc"), saved.append)
                uncertain = failure.exception.receipt
                self.assertEqual(uncertain, saved[-1])
                self.assertEqual(uncertain.part_attempted, 1)
                with self.assertRaisesRegex(ValueError, "outcome uncertain"):
                    files.upload_next_part(uncertain, io.BytesIO(b"abc"), saved.append)
                files.abort_upload(uncertain)
                self.assertEqual(fixture.abort_calls, 1)
                self.assertEqual(len(fixture.part_sizes), 1)

    def test_denied_completion_grant_does_not_record_attempt(self):
        import io
        fixture = MultipartFixture()
        with fixture.worker() as origin:
            coord = fixture.coord(origin)
            with coordinator(coord) as url, Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                receipt = files.begin_upload(self.location, total_bytes=3, content_type="image/png")
                saved = []
                receipt = files.bind_upload_source(receipt, io.BytesIO(b"abc"), saved.append)
                receipt = files.upload_next_part(receipt, io.BytesIO(b"abc"), saved.append)
                count = len(saved)
                coord.override = lambda *_: (403, {"code": "ACCESS_DENIED"})
                with self.assertRaises(RequestError):
                    files.complete_upload(receipt, saved.append)
                self.assertEqual(len(saved), count)
                self.assertFalse(receipt.completion_attempted)
                self.assertEqual(fixture.completion_calls, 0)

    def test_multipart_ack_immutable_version_conflict_is_uncertain_and_not_replayed(self):
        import io
        from pangrova.files import MultipartOutcomeUncertain
        for supplied, accepted in (("published-version", True), (None, True),
                                   ("other-version", False), ("null", False), ("", False), (17, False)):
            with self.subTest(supplied=supplied):
                fixture = MultipartFixture()
                if supplied is not None:
                    fixture.complete_immutable_version = supplied
                with fixture.worker() as origin, coordinator(fixture.coord(origin)) as url:
                    with Client(url, allow_insecure=True) as client:
                        files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                        receipt = files.begin_upload(self.location, total_bytes=3, content_type="image/png")
                        saved = []
                        receipt = files.bind_upload_source(receipt, io.BytesIO(b"abc"), saved.append)
                        receipt = files.upload_next_part(receipt, io.BytesIO(b"abc"), saved.append)
                        if accepted:
                            version = files.complete_upload(receipt, saved.append)
                            self.assertEqual(version.version, "published-version")
                        else:
                            with self.assertRaises(MultipartOutcomeUncertain) as failure:
                                files.complete_upload(receipt, saved.append)
                            self.assertEqual(failure.exception.receipt, saved[-1])
                            self.assertTrue(saved[-1].completion_attempted)
                            with self.assertRaises(ValueError):
                                files.complete_upload(saved[-1], saved.append)
                            with self.assertRaises(ValueError):
                                files.abort_upload(saved[-1])
                self.assertEqual((fixture.completion_calls, fixture.abort_calls), (1, 0))

    def test_uncertain_completion_is_not_retried_or_aborted(self):
        import io
        from pangrova.files import MultipartOutcomeUncertain
        fixture = MultipartFixture()
        fixture.fail_complete = True
        with fixture.worker() as origin, coordinator(fixture.coord(origin)) as url:
            with Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                receipt = files.begin_upload(self.location, total_bytes=3, content_type="image/png")
                saved = []
                receipt = files.bind_upload_source(receipt, io.BytesIO(b"abc"), saved.append)
                receipt = files.upload_next_part(receipt, io.BytesIO(b"abc"), saved.append)
                with self.assertRaises(MultipartOutcomeUncertain) as failure:
                    files.complete_upload(receipt, saved.append)
                uncertain = failure.exception.receipt
                self.assertEqual(uncertain, saved[-1])
                self.assertTrue(uncertain.completion_attempted)
                with self.assertRaisesRegex(ValueError, "already attempted"):
                    files.complete_upload(uncertain, saved.append)
                with self.assertRaisesRegex(ValueError, "already attempted"):
                    files.abort_upload(uncertain)
                self.assertEqual((fixture.completion_calls, fixture.abort_calls), (1, 0))
