"""Shared exact original FILE/Stage loopback protocol fixture, no deployment."""
from hashlib import sha256
from pathlib import Path
import sqlite3

from pangrova import Client
from pangrova.files import FileClient, FileSpace
from pangrova.integrations import FileOutputIntent, FileOutputRosterIntent, LocalCheckpointStore, StageOutputIntent, VerifiedStageArtifact
from pangrova.stage import StageClient, StageSource


def single_put_stage_driver_fixture(directory, expected_intent, expected_stage, *, tls_dir=None):
    """Compatibility facade for the single exact original FILE fixture."""
    from contextlib import contextmanager

    @contextmanager
    def run():
        with file_roster_stage_driver_fixture(directory, (expected_intent,), expected_stage, tls_dir=tls_dir) as (
                endpoint, origin, cert, state, local):
            yield endpoint, origin, cert, state, local[expected_intent.location.path]
    return run()


def file_roster_stage_driver_fixture(directory, expected_intents, expected_stage, *, tls_dir=None, multipart=False):
    """Actual TLS Worker + original Coordinator fixture, exact distinct FILE identities."""
    from contextlib import contextmanager
    from datetime import datetime, timedelta, timezone
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    import json
    import socket
    import ssl
    from threading import Thread
    from urllib.parse import parse_qs, urlsplit
    if tls_dir is None:
        import test_client as protocol
        tls_dir = Path(protocol.__file__).resolve().parents[3] / (
            "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls")
    else:
        # Installed framework lane copies only the exact original protocol
        # fixture and its TLS test assets; never import the SDK source.
        import importlib.util
        spec = importlib.util.spec_from_file_location(
            "_original_file_driver_protocol_fixture", tls_dir.parent / "test_client.py")
        protocol = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(protocol)

    @contextmanager
    def run():
        cert, key = tls_dir / "localhost-cert.pem", tls_dir / "localhost-key.pem"
        state = {"put": 0, "head": 0, "get": 0, "stage": 0, "stage_get": 0, "grants": {},
                 "lost_ack": False, "deny_write": False, "deny_read": False, "bad_head": False,
                 "bad_get": False, "stage_lost": False,
                 "before_put": None, "before_ack": None, "put_records": [],
                 "lost_ack_path": None, "bad_head_path": None, "bad_get_path": None,
                 "multipart_begin": 0, "multipart_parts": [], "multipart_complete": 0,
                 "lost_begin": False, "lost_part": None, "lost_complete": False,
                 "refuse_part": None, "before_begin_ack": None, "before_complete_ack": None}
        originals = {item.location.path: item for item in expected_intents}
        local = {path: directory / f"actual-put-bytes-{index}" for index, path in enumerate(originals)}
        if multipart and len(originals) != 1:
            raise ValueError("Multipart fixture has one exact original bounded output")
        versions = {path: ("actual-multipart-v1" if multipart else "actual-single-put-v1")
                    if len(originals) == 1 else f"actual-put-v{index+1}"
                    for index, path in enumerate(originals)}
        etags = {path: '"' + item.content_sha256 + '"' for path, item in originals.items()}

        class Worker(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def result(self, body):
                data = json.dumps(body).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def metadata(self, path, *, head=False):
                actual = "changed-version" if head and (state["bad_head"] or state["bad_head_path"] == path) else versions[path]
                return {"path": path, "providerVersion": actual,
                        "immutableVersionId": actual, "size": local[path].stat().st_size,
                        "etag": etags[path], "contentType": "application/octet-stream",
                        "lastModified": "2026-11-30T00:00:00Z"}

            def require_grant(self, descriptor, signature, operation):
                granted = state["grants"].get(descriptor)
                if (signature != "fixture-signature" or granted is None or granted[0] not in originals
                        or granted[1] != operation or self.headers.get("Authorization") is not None):
                    self.send_error(403)
                    return None
                return granted[0]

            def do_PUT(self):
                query = parse_qs(urlsplit(self.path).query)
                if multipart and urlsplit(self.path).path == "/v1/file-space/multipart/part":
                    path = self.require_grant(query.get("descriptor", [None])[0],
                                              query.get("signature", [None])[0], "write")
                    if path is None:
                        return
                    count = int(self.headers["Content-Length"])
                    number = int(query["partNumber"][0])
                    if query.get("uploadId") != ["fixture-original-upload"] or query.get("length") != [str(count)]:
                        self.send_error(400)
                        return
                    data = self.rfile.read(count)
                    if state["refuse_part"] == number:
                        state["refuse_part"] = None
                        raw = json.dumps({"error_code": "FILE-0008", "error_type": "USER_ERROR",
                                          "message": "not admitted"}).encode()
                        self.send_response(429)
                        self.send_header("Content-Length", str(len(raw)))
                        self.end_headers()
                        self.wfile.write(raw)
                        return
                    if number != len(state["multipart_parts"]) + 1:
                        self.send_error(409)
                        return
                    state["multipart_parts"].append((number, data))
                    if state["lost_part"] == number:
                        self.connection.shutdown(socket.SHUT_RDWR)
                        self.close_connection = True
                        return
                    self.result({"partNumber": number, "etag": f"part-{number}", "size": count})
                    return
                path = self.require_grant(self.headers.get("X-Pangrova-File-Descriptor"),
                                          self.headers.get("X-Pangrova-File-Signature"), "write")
                if urlsplit(self.path).path != "/v1/file-space/object" or path is None:
                    return
                count = int(self.headers["Content-Length"])
                if query.get("length") != [str(count)]:
                    self.send_error(400)
                    return
                state["put"] += 1
                state["put_records"].append(path)
                if state["before_put"] is not None:
                    state["before_put"]()
                data = self.rfile.read(count)
                local[path].write_bytes(data)
                if state["before_ack"] is not None:
                    state["before_ack"]()
                if state["lost_ack"] or state["lost_ack_path"] == path:
                    # Bytes have actually reached the Worker; the response
                    # is deliberately lost on the connected socket.
                    self.connection.shutdown(socket.SHUT_RDWR)
                    self.close_connection = True
                    return
                self.result(self.metadata(path))

            def do_POST(self):
                query = {k: v[0] for k, v in parse_qs(urlsplit(self.path).query).items()}
                resource = urlsplit(self.path).path
                if multipart and resource in ("/v1/file-space/multipart/begin", "/v1/file-space/multipart/complete"):
                    body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                    path = self.require_grant(body.get("descriptor"), body.get("signature"), "write")
                    if path is None:
                        return
                    if resource.endswith("/begin"):
                        state["multipart_begin"] += 1
                        if body.get("contentType") != "application/octet-stream" or state["multipart_begin"] != 1:
                            self.send_error(400)
                            return
                        if state["before_begin_ack"] is not None:
                            state["before_begin_ack"]()
                        if state["lost_begin"]:
                            self.connection.shutdown(socket.SHUT_RDWR)
                            self.close_connection = True
                            return
                        self.result({"uploadId": "fixture-original-upload", "descriptor": body["descriptor"],
                                     "signature": body["signature"], "partSize": 3,
                                     "expiresAtEpochMillis": int((datetime.now(timezone.utc)
                                                                  + timedelta(minutes=5)).timestamp()*1000)})
                        return
                    expected = [{"partNumber": number, "etag": f"part-{number}", "size": len(data)}
                                for number, data in state["multipart_parts"]]
                    if body.get("uploadId") != "fixture-original-upload" or body.get("parts") != expected:
                        self.send_error(400)
                        return
                    state["multipart_complete"] += 1
                    local[path].write_bytes(b"".join(data for _, data in state["multipart_parts"]))
                    if state["before_complete_ack"] is not None:
                        state["before_complete_ack"]()
                    if state["lost_complete"]:
                        self.connection.shutdown(socket.SHUT_RDWR)
                        self.close_connection = True
                        return
                    self.result(self.metadata(path))
                    return
                path = self.require_grant(query.get("descriptor"), query.get("signature"), "head")
                if urlsplit(self.path).path != "/v1/file-space/head" or path is None:
                    return
                state["head"] += 1
                self.result(self.metadata(path, head=True))

            def do_GET(self):
                query = {k: v[0] for k, v in parse_qs(urlsplit(self.path).query).items()}
                path = self.require_grant(query.get("descriptor"), query.get("signature"), "read")
                if urlsplit(self.path).path != "/v1/file-space/object" or path is None:
                    return
                if query.get("version") != versions[path] or self.headers.get("If-Match") != etags[path]:
                    self.send_error(412)
                    return
                state["get"] += 1
                start, last = map(int, self.headers["Range"].removeprefix("bytes=").split("-"))
                payload = local[path].read_bytes()[start:last+1]
                if state["bad_get"] or state["bad_get_path"] == path:
                    payload = bytes([payload[0] ^ 1]) + payload[1:]
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{last}/{local[path].stat().st_size}")
                self.send_header("Content-Length", str(len(payload)))
                self.send_header("ETag", etags[path])
                self.end_headers()
                self.wfile.write(payload)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Worker)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert, key)
        server.socket = context.wrap_socket(server.socket, server_side=True)
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        origin = f"https://localhost:{server.server_port}"
        control = protocol.CoordinatorFixture()
        status = dict(importId=expected_stage.request.import_id, state="PUBLISHED", requestedSources=len(originals),
                      discoveredSources=len(originals), manifestSha256="b"*64, requestSha256=expected_stage.request.request_sha256())

        def respond(method, path, body):
            if method == "POST" and path.endswith("/files/access"):
                if ((state["deny_write"] and body["operation"] == "write")
                        or (state["deny_read"] and body["operation"] == "read")):
                    return 403, {"message": "Original FILE authority denied"}
                token = f"grant-{len(state['grants'])+1}"
                state["grants"][token] = (body["path"], body["operation"])
                return 200, {"workerUrl": origin, "descriptor": token, "signature": "fixture-signature",
                             "path": body["path"], "operation": body["operation"],
                             "expiresAtEpochMillis": int((datetime.now(timezone.utc) +
                                                           timedelta(minutes=5)).timestamp()*1000)}
            if method == "POST" and path == "/v1/stage-imports":
                if (body != expected_stage.request.to_wire()
                        or any(sha256(local[path].read_bytes()).hexdigest() != original.content_sha256
                               for path, original in originals.items())):
                    raise AssertionError("Stage must receive the exact original verified FILE request")
                state["stage"] += 1
                if state["stage_lost"]:
                    return 503, {"message": "Ambiguous Stage response after original admission"}
                return 202, status
            if "/sources?" in path:
                return 200, {"status": status, "offset": 0, "nextOffset": None, "sources": [
                    {"ordinal": ordinal, "relativePath": artifact.source.relative_path, "phase": "PUBLISHED",
                     "sourceSha256": "c"*64, "sizeBytes": artifact.source.size_bytes,
                     "contentSha256": artifact.content_sha256, "mimeType": "application/octet-stream",
                     "discoveryFailureCode": None} for ordinal, artifact in enumerate(expected_stage.artifacts)]}
            if method == "GET" and path == "/v1/stage-imports/" + expected_stage.request.import_id:
                state["stage_get"] += 1
                return 200, status
            return 404, {}

        control.override = respond
        try:
            with protocol.coordinator(control, (str(cert), str(key))) as endpoint:
                yield endpoint, origin, str(cert), state, local
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)
    return run()


def submit_exact_bounded_framework_payload(previous, candidate, payload, expected_payload, directory, tls_dir):
    """Known-size independent fixture; never a general framework collect/write sink.

    The caller has verified the exact bounded original source result. This
    application driver owns one tiny octet-stream artifact and its original
    local receipt transaction. No model, framework worker, or data-plane
    credential is passed to the original FILE output route.
    """
    if (type(payload) is not bytes or type(expected_payload) is not bytes
            or not 0 < len(expected_payload) <= 1024 or payload != expected_payload):
        raise ValueError("Framework output differs from the independent bounded artifact oracle")
    space = FileSpace("stages", "lake", "data", "incoming")
    intent = FileOutputIntent.for_payload(
        candidate, sha256(b"original-fixture-prediction-v1: id-origin times3 plus7").hexdigest(),
        "11111111-1111-1111-1111-111111111111", "22222222-2222-2222-2222-222222222222",
        space, "dedicated-framework-fixture", payload)
    artifact = VerifiedStageArtifact(space, StageSource(intent.location.path, "actual-single-put-v1",
                                                       len(expected_payload)), sha256(expected_payload).hexdigest(),
                                     "application/octet-stream")
    expected = StageOutputIntent(candidate, intent.transform_sha256, intent.stage_id,
                                 intent.destination_table_id, (artifact,))
    db = directory / "driver.db"
    store = LocalCheckpointStore(db)
    store.enroll(previous)
    with single_put_stage_driver_fixture(directory, intent, expected, tls_dir=tls_dir) as (
            endpoint, origin, cert, state, local):
        with Client(endpoint, token="test-only-driver", ca_file=cert) as client:
            files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
            actual, status = store.submit_file_outputs(previous, files, stage, FileOutputRosterIntent((intent,)),
                                                        {intent.location.path: payload})
            if (actual != expected or status.state != "PUBLISHED"
                    or local.read_bytes() != expected_payload or store.read(previous) != previous):
                raise AssertionError("Exact original driver output/Stage receipt differs")
            def confirm(con, output_key, receipt):
                con.execute("CREATE TABLE application_output (key TEXT PRIMARY KEY, manifest TEXT)")
                con.execute("INSERT INTO application_output VALUES (?,?)", (output_key, receipt.manifest_sha256))
            committed = store.confirm_stage_output(previous, stage, actual, confirm)
            if committed != candidate or store.pending_stage_output(committed) is not None:
                raise AssertionError("Original application transaction did not commit exact receipt")
        if state["put"] != 1 or state["stage"] != 1 or state["head"] != 1 or state["get"] < 1:
            raise AssertionError("Unexpected original bounded driver write/read counts")
    with sqlite3.connect(db) as con:
        if con.execute("SELECT key, manifest FROM application_output").fetchall() != [(candidate.output_key, "b"*64)]:
            raise AssertionError("Original verified Stage application receipt missing")
    return committed, state
