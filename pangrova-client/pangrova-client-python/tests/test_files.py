"""Actual loopback HTTP FILE grant/Worker range streaming contract fixture."""

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hashlib
import threading
import tracemalloc
import unittest
from urllib.parse import parse_qs, urlsplit

from pangrova import Client, ProtocolError, RequestError
from pangrova.files import FileClient, FileLocation, FileSpace
from test_client import CoordinatorFixture, coordinator


class FileFixture:
    def __init__(self, size):
        self.size = size
        self.version = "provider-version-42"
        self.etag = '"etag-42"'
        self.requests = []
        self.response_mode = "normal"

    @contextmanager
    def worker(self):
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
                    self.wfile.write(data)
                    return
                data = json.dumps({"path": "images/item.png", "size": owner.size, "providerVersion": owner.version,
                                   "etag": owner.etag, "contentType": "image/png", "lastModified": "2026-11-30T00:00:00Z"}).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(data) + (5 if owner.response_mode == "truncated-stat" else 0)))
                self.end_headers()
                self.wfile.write(data)

            def do_PUT(self):
                import json
                size = int(self.headers["Content-Length"])
                count = 0
                while count < size:
                    data = self.rfile.read(min(64 * 1024, size - count))
                    if not data:
                        self.send_error(400)
                        return
                    count += len(data)
                owner.requests.append((self.command, self.path, dict(self.headers)))
                data = json.dumps({"path": "images/item.png", "size": count, "providerVersion": "put-version",
                                   "etag": "put-tag", "contentType": "application/octet-stream",
                                   "lastModified": "2026-11-30T00:00:00Z"}).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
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
                first, last = self.headers["Range"].removeprefix("bytes=").split("-")
                start, stop = int(first), int(last) + 1
                length = stop - start
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{stop-1}/{owner.size}")
                self.send_header("Content-Length", str(length))
                self.send_header("ETag", owner.etag if owner.response_mode != "wrong-etag" else '"changed"')
                self.end_headers()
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
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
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
    def __init__(self):
        self.part_sizes = []
        self.part_digests = []
        self.requests = []
        self.completion_calls = 0
        self.abort_calls = 0
        self.fail_part = False
        self.fail_complete = False

    @contextmanager
    def worker(self):
        import json
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def send_json(self, body, status=200):
                payload = json.dumps(body).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def do_POST(self):
                length = int(self.headers["Content-Length"])
                body = json.loads(self.rfile.read(length))
                owner.requests.append((self.command, self.path, body))
                if self.path == "/v1/file-space/multipart/begin":
                    self.send_json({"uploadId": "signed-fixture-upload",
                                    "descriptor": body["descriptor"], "signature": body["signature"],
                                    "partSize": 64 * 1024 * 1024,
                                    "expiresAtEpochMillis": int((datetime.now(timezone.utc) + timedelta(hours=1)).timestamp() * 1000)})
                elif self.path == "/v1/file-space/multipart/complete":
                    owner.completion_calls += 1
                    if owner.fail_complete:
                        self.send_json({}, 503)
                        return
                    self.send_json({"path": "images/item.png", "size": sum(owner.part_sizes),
                                    "providerVersion": "published-version", "etag": "completed-tag",
                                    "contentType": "image/png"})
                else:
                    self.send_error(404)

            def do_PUT(self):
                query = parse_qs(urlsplit(self.path).query)
                size = length = int(self.headers["Content-Length"])
                digest = hashlib.sha256()
                while length:
                    part = self.rfile.read(min(64 * 1024, length))
                    if not part:
                        self.send_error(400)
                        return
                    length -= len(part)
                    digest.update(part)
                owner.part_sizes.append(size)
                owner.part_digests.append(digest.hexdigest())
                number = int(query["partNumber"][0])
                owner.requests.append((self.command, self.path, dict(self.headers)))
                if owner.fail_part:
                    self.send_json({}, 503)
                    return
                self.send_json({"partNumber": number, "etag": f"etag-{number}", "size": size})

            def do_DELETE(self):
                owner.abort_calls += 1
                self.send_response(204)
                self.end_headers()

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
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
                with tempfile.TemporaryFile() as source:
                    source.truncate(total)
                    tracemalloc.start()
                    try:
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
                self.assertEqual([r.part_attempted for r in persisted], [None, 1, None, 2, None, None])
                self.assertTrue(persisted[-1].completion_attempted)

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
                receipt = files.upload_next_part(receipt, io.BytesIO(b"abc"), saved.append)
                count = len(saved)
                coord.override = lambda *_: (403, {"code": "ACCESS_DENIED"})
                with self.assertRaises(RequestError):
                    files.complete_upload(receipt, saved.append)
                self.assertEqual(len(saved), count)
                self.assertFalse(receipt.completion_attempted)
                self.assertEqual(fixture.completion_calls, 0)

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
