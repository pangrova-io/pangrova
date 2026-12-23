import io
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from dataclasses import replace
from hashlib import sha256
import unittest

from pangrova import Client, ConnectionError, RequestError
from pangrova.dataset import DatasetReadError
from pangrova.files import FileClient, FileLocation, FileSpace
from pangrova.integrations import (ApplicationCheckpoint, LocalCheckpointStore, FileOutputAttempt,
                                   FileOutputIntent, FileOutputOutcomeUncertain)
from pangrova.integrations._output import (StageOutputIntent, VerifiedStageArtifact, require_published_stage_output,
                                          submit_or_observe_stage_output, verify_acknowledged_stage_artifact)
from pangrova.stage import StageClient, StageSource
from test_client import CoordinatorFixture, coordinator
from test_files import FileFixture
import test_integration_contract
from stage_output_fixture import lost_post_stage


class StageOutputTest(unittest.TestCase):
    def test_known_upload_original_head_bytes_and_terminal_stage_receipts(self):
        fixture = test_integration_contract.IntegrationContractTest()
        fixture.setUp()
        checkpoint = ApplicationCheckpoint.begin(fixture.select().shard(0, 1), "owner")
        candidate = checkpoint.next(checkpoint.cursor.advance(0, 3))
        location = FileLocation("stages", "lake", "data", "incoming", "images/item.png")
        worker = FileFixture(3)
        worker.version = "put-version"
        worker.head_immutable_version = worker.version
        with worker.worker() as origin, coordinator(worker.coord(origin)) as endpoint:
            with Client(endpoint, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                uploaded = files.put_file(location, io.BytesIO(b"xxx"), size=3)
                artifact = verify_acknowledged_stage_artifact(
                    files, uploaded, sha256(b"xxx").hexdigest(), "image/png", max_bytes=3, timeout=3)
                with self.assertRaises(DatasetReadError):
                    verify_acknowledged_stage_artifact(files, uploaded, sha256(b"yyy").hexdigest(), "image/png",
                                                       max_bytes=3, timeout=3)
                with self.assertRaises(ValueError):
                    verify_acknowledged_stage_artifact(files, uploaded, sha256(b"xxx").hexdigest(), "image/png",
                                                       max_bytes=2, timeout=3)
        self.assertEqual(sum(item[0] == "PUT" for item in worker.requests), 1)
        intent = StageOutputIntent(candidate, "a" * 64, "11111111-1111-1111-1111-111111111111",
                                   "22222222-2222-2222-2222-222222222222", (artifact,))
        self.assertEqual(StageOutputIntent.from_wire(intent.wire()), intent)
        changed = replace(intent, artifacts=(replace(artifact, source=replace(artifact.source,
                                                  immutable_version_id="other")),))
        self.assertEqual(changed.request.import_id, intent.request.import_id)
        self.assertNotEqual(changed.request.request_sha256(), intent.request.request_sha256())
        control = CoordinatorFixture()
        status = dict(importId=intent.request.import_id, state="PUBLISHED", requestedSources=1,
                      discoveredSources=1, manifestSha256="b" * 64, requestSha256=intent.request.request_sha256())
        source = dict(ordinal=0, relativePath=artifact.source.relative_path, phase="PUBLISHED",
                      sourceSha256="c" * 64, sizeBytes=3, contentSha256=artifact.content_sha256,
                      mimeType="image/png", discoveryFailureCode=None)
        calls = []

        def respond(method, path, body):
            calls.append(method)
            if method == "POST":
                self.assertEqual(body, intent.request.to_wire())
                return 202, dict(status)
            if "/sources?" in path:
                return 200, dict(status=status, offset=0, nextOffset=None, sources=[dict(source)])
            return 200, dict(status)

        control.override = respond
        saved = []

        def mark(value):
            if saved:
                if saved[0] != value:
                    raise ValueError("Changed original attempt")
                return False
            saved.append(value)
            return True

        with coordinator(control) as endpoint, Client(endpoint, allow_insecure=True) as client:
            stage = StageClient(client)
            self.assertEqual(submit_or_observe_stage_output(stage, intent, mark).state, "PUBLISHED")
            self.assertEqual(submit_or_observe_stage_output(stage, intent, mark).state, "PUBLISHED")
            self.assertEqual(require_published_stage_output(stage, intent).manifest_sha256, "b" * 64)
            with self.assertRaises(ValueError):
                submit_or_observe_stage_output(stage, changed, mark)
            source["contentSha256"] = "f" * 64
            with self.assertRaises(DatasetReadError):
                require_published_stage_output(stage, intent)
        self.assertEqual(calls.count("POST"), 1)




class DurableStageOutputTest(unittest.TestCase):
    def intent(self, initial):
        source = VerifiedStageArtifact(FileSpace("stages", "lake", "data", "incoming"),
                                       StageSource("images/item.png", "immutable", 3),
                                       sha256(b"xxx").hexdigest(), "image/png")
        return StageOutputIntent(initial.next(initial.cursor.advance(0, 3)), "a"*64,
                                 "11111111-1111-1111-1111-111111111111",
                                 "22222222-2222-2222-2222-222222222222", (source,))

    def test_old_schema_lost_post_takeover_rollback_and_exact_receipt(self):
        fixture = test_integration_contract.IntegrationContractTest()
        fixture.setUp()
        initial = ApplicationCheckpoint.begin(fixture.select().shard(0, 1), "original")
        intent = self.intent(initial)
        with TemporaryDirectory() as directory:
            database = Path(directory) / "application.db"
            # The historical original checkpoint row has no pending column.
            with sqlite3.connect(database) as con:
                con.execute("""CREATE TABLE pangrova_application_checkpoint (
                            selection TEXT NOT NULL, shard TEXT NOT NULL, epoch INTEGER NOT NULL, wire TEXT NOT NULL,
                            PRIMARY KEY(selection, shard, epoch))""")
                con.execute("INSERT INTO pangrova_application_checkpoint VALUES (?, ?, ?, ?)",
                            (initial.selection_digest, initial.shard_id, initial.epoch, initial.wire()))
                con.execute("CREATE TABLE output_receipts (key TEXT PRIMARY KEY, manifest TEXT NOT NULL)")
            store = LocalCheckpointStore(database)
            self.assertEqual(store.read(initial), initial)
            self.assertIsNone(store.pending_stage_output(initial))

            def write(con, key, status):
                self.assertEqual(key, intent.candidate.output_key)
                con.execute("INSERT INTO output_receipts VALUES (?, ?)", (key, status.manifest_sha256))

            def failed_write(con, key, status):
                write(con, key, status)
                raise IOError("crash before local commit")

            with lost_post_stage(intent) as (endpoint, calls, state), Client(endpoint, allow_insecure=True) as client:
                stage = StageClient(client)
                with self.assertRaises(ConnectionError):
                    store.submit_stage_output(initial, stage, intent)
                self.assertEqual(calls, ["POST"])
                self.assertEqual(store.read(initial), initial)
                store = LocalCheckpointStore(database)
                self.assertEqual(store.pending_stage_output(initial), intent)
                with self.assertRaises(DatasetReadError):
                    store.acknowledge(initial, intent.candidate, lambda *_: None)
                with self.assertRaises(DatasetReadError):
                    store.submit_stage_output(initial, stage, replace(intent, transform_sha256="d"*64))
                self.assertEqual(calls, ["POST"])
                replacement = store.handoff(initial, "replacement")
                self.assertEqual(store.pending_stage_output(replacement), intent)
                with self.assertRaises(DatasetReadError):
                    store.submit_stage_output(initial, stage, intent)
                self.assertEqual(calls, ["POST"])
                state["authorized"] = False
                with self.assertRaises(RequestError):
                    store.submit_stage_output(replacement, stage, intent)
                state["authorized"] = True
                self.assertEqual(store.submit_stage_output(replacement, stage, intent).state, "PUBLISHED")
                state["bad_digest"] = True
                with self.assertRaises(DatasetReadError):
                    store.confirm_stage_output(replacement, stage, intent, write)
                state["bad_digest"] = False
                with self.assertRaises(IOError):
                    store.confirm_stage_output(replacement, stage, intent, failed_write)
                self.assertEqual(store.read(replacement), replacement)
                self.assertEqual(store.pending_stage_output(replacement), intent)
                with sqlite3.connect(database) as con:
                    self.assertEqual(con.execute("SELECT count(*) FROM output_receipts").fetchone()[0], 0)
                # A restarted application confirms the original saved evidence, once.
                store = LocalCheckpointStore(database)
                confirmed = store.confirm_stage_output(replacement, stage, intent, write)
                self.assertEqual(confirmed.cursor, intent.candidate.cursor)
                self.assertEqual(confirmed.generation, replacement.generation)
                self.assertEqual(store.read(replacement), confirmed)
                self.assertIsNone(store.pending_stage_output(confirmed))
                with self.assertRaises(DatasetReadError):
                    store.confirm_stage_output(replacement, stage, intent, write)
                self.assertEqual(calls.count("POST"), 1)
            with sqlite3.connect(database) as con:
                self.assertEqual(con.execute("SELECT * FROM output_receipts").fetchall(),
                                 [(intent.candidate.output_key, "b"*64)])

    def test_false_first_post_license_is_never_returned_if_control_reservation_is_suppressed(self):
        fixture = test_integration_contract.IntegrationContractTest()
        fixture.setUp()
        initial = ApplicationCheckpoint.begin(fixture.select().shard(0, 1), "original")
        intent = self.intent(initial)
        with TemporaryDirectory() as directory:
            database = Path(directory) / "application.db"
            store = LocalCheckpointStore(database)
            store.enroll(initial)
            for sql in (
                "CREATE TRIGGER bad_reserve BEFORE UPDATE OF pending_stage_output ON pangrova_application_checkpoint BEGIN SELECT RAISE(IGNORE); END",
                "CREATE TRIGGER bad_reserve AFTER UPDATE OF pending_stage_output ON pangrova_application_checkpoint BEGIN UPDATE pangrova_application_checkpoint SET pending_stage_output=NULL; END",
            ):
                with sqlite3.connect(database) as con:
                    con.execute(sql)
                with self.assertRaisesRegex(DatasetReadError, "control-table triggers"):
                    store.reserve_stage_output(initial, intent)
                with lost_post_stage(intent) as (endpoint, calls, state), Client(endpoint, allow_insecure=True) as client:
                    with self.assertRaisesRegex(DatasetReadError, "control-table triggers"):
                        store.submit_stage_output(initial, StageClient(client), intent)
                    self.assertEqual(calls, [])
                with sqlite3.connect(database) as con:
                    self.assertIsNone(con.execute("SELECT pending_stage_output FROM pangrova_application_checkpoint").fetchone()[0])
                    con.execute("DROP TRIGGER bad_reserve")
                self.assertEqual(store.read(initial), initial)
            self.assertTrue(store.reserve_stage_output(initial, intent))
            self.assertEqual(store.pending_stage_output(initial), intent)
            self.assertFalse(store.reserve_stage_output(initial, intent))

    def test_crash_after_reservation_before_post_and_two_real_connections(self):
        fixture = test_integration_contract.IntegrationContractTest()
        fixture.setUp()
        initial = ApplicationCheckpoint.begin(fixture.select().shard(0, 1), "original")
        intent = self.intent(initial)
        with TemporaryDirectory() as directory:
            database = Path(directory) / "application.db"
            store = LocalCheckpointStore(database)
            store.enroll(initial)
            with ThreadPoolExecutor(2) as pool:
                outcomes = list(pool.map(lambda _: LocalCheckpointStore(database).reserve_stage_output(initial, intent),
                                         range(2)))
            self.assertEqual(sorted(outcomes), [False, True])
            # No POST was sent by either application. The durable marker still
            # forbids blind replay, even if GET truthfully says no known request.
            with lost_post_stage(intent) as (endpoint, calls, state), Client(endpoint, allow_insecure=True) as client:
                store = LocalCheckpointStore(database)
                with self.assertRaises(RequestError):
                    store.submit_stage_output(initial, StageClient(client), intent)
                self.assertEqual(calls, ["GET"])
                self.assertFalse(state["submitted"])
                self.assertEqual(store.read(initial), initial)
                self.assertEqual(store.pending_stage_output(initial), intent)

def single_put_stage_driver_fixture(directory, expected_intent, expected_stage):
    """Actual TLS HTTP Worker + original Coordinator fixture; no fake SDK calls."""
    from contextlib import contextmanager
    from datetime import datetime, timedelta, timezone
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    import json
    import socket
    import ssl
    from threading import Thread
    from urllib.parse import parse_qs, urlsplit
    import test_client

    @contextmanager
    def run():
        tls_dir = Path(test_client.__file__).resolve().parents[3] / (
            "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls")
        cert, key = tls_dir / "localhost-cert.pem", tls_dir / "localhost-key.pem"
        state = {"put": 0, "head": 0, "get": 0, "stage": 0, "stage_get": 0, "grants": {},
                 "lost_ack": False, "deny_write": False, "deny_read": False, "bad_head": False,
                 "bad_get": False, "stage_lost": False,
                 "before_put": None, "before_ack": None}
        local = directory / "actual-put-bytes"
        version = "actual-single-put-v1"
        etag = '"' + expected_intent.content_sha256 + '"'

        class Worker(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def result(self, body):
                data = json.dumps(body).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def metadata(self, *, head=False):
                actual = "changed-version" if head and state["bad_head"] else version
                return {"path": expected_intent.location.path, "providerVersion": actual,
                        "immutableVersionId": actual, "size": local.stat().st_size,
                        "etag": etag, "contentType": "application/octet-stream",
                        "lastModified": "2026-11-30T00:00:00Z"}

            def require_grant(self, descriptor, signature, operation):
                if (signature != "fixture-signature" or state["grants"].get(descriptor)
                        != (expected_intent.location.path, operation)
                        or self.headers.get("Authorization") is not None):
                    self.send_error(403)
                    return False
                return True

            def do_PUT(self):
                query = parse_qs(urlsplit(self.path).query)
                if (urlsplit(self.path).path != "/v1/file-space/object" or
                        not self.require_grant(self.headers.get("X-Pangrova-File-Descriptor"),
                                               self.headers.get("X-Pangrova-File-Signature"), "write")):
                    return
                count = int(self.headers["Content-Length"])
                if query.get("length") != [str(count)]:
                    self.send_error(400)
                    return
                state["put"] += 1
                if state["before_put"] is not None:
                    state["before_put"]()
                data = self.rfile.read(count)
                local.write_bytes(data)
                if state["before_ack"] is not None:
                    state["before_ack"]()
                if state["lost_ack"]:
                    # Bytes have actually reached the Worker; the response
                    # is deliberately lost on the connected socket.
                    self.connection.shutdown(socket.SHUT_RDWR)
                    self.close_connection = True
                    return
                self.result(self.metadata())

            def do_POST(self):
                query = {k: v[0] for k, v in parse_qs(urlsplit(self.path).query).items()}
                if (urlsplit(self.path).path != "/v1/file-space/head" or
                        not self.require_grant(query.get("descriptor"), query.get("signature"), "head")):
                    return
                state["head"] += 1
                self.result(self.metadata(head=True))

            def do_GET(self):
                query = {k: v[0] for k, v in parse_qs(urlsplit(self.path).query).items()}
                if (urlsplit(self.path).path != "/v1/file-space/object" or
                        not self.require_grant(query.get("descriptor"), query.get("signature"), "read")):
                    return
                if query.get("version") != version or self.headers.get("If-Match") != etag:
                    self.send_error(412)
                    return
                state["get"] += 1
                start, last = map(int, self.headers["Range"].removeprefix("bytes=").split("-"))
                payload = local.read_bytes()[start:last+1]
                if state["bad_get"]:
                    payload = bytes([payload[0] ^ 1]) + payload[1:]
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{last}/{local.stat().st_size}")
                self.send_header("Content-Length", str(len(payload)))
                self.send_header("ETag", etag)
                self.end_headers()
                self.wfile.write(payload)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Worker)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert, key)
        server.socket = context.wrap_socket(server.socket, server_side=True)
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        origin = f"https://localhost:{server.server_port}"
        control = CoordinatorFixture()
        status = dict(importId=expected_stage.request.import_id, state="PUBLISHED", requestedSources=1,
                      discoveredSources=1, manifestSha256="b"*64, requestSha256=expected_stage.request.request_sha256())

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
                        or sha256(local.read_bytes()).hexdigest() != expected_intent.content_sha256):
                    raise AssertionError("Stage must receive the exact original verified FILE request")
                state["stage"] += 1
                if state["stage_lost"]:
                    return 503, {"message": "Ambiguous Stage response after original admission"}
                return 202, status
            if "/sources?" in path:
                return 200, {"status": status, "offset": 0, "nextOffset": None, "sources": [
                    {"ordinal": 0, "relativePath": expected_intent.location.path, "phase": "PUBLISHED",
                     "sourceSha256": "c"*64, "sizeBytes": expected_intent.size,
                     "contentSha256": expected_intent.content_sha256, "mimeType": "application/octet-stream",
                     "discoveryFailureCode": None}]}
            if method == "GET" and path == "/v1/stage-imports/" + expected_stage.request.import_id:
                state["stage_get"] += 1
                return 200, status
            return 404, {}

        control.override = respond
        try:
            with coordinator(control, (str(cert), str(key))) as endpoint:
                yield endpoint, origin, str(cert), state, local
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)
    return run()


class KnownPositiveFileDriverTest(unittest.TestCase):
    payload = b"\x00actual-ordinary-output\xff"

    def build(self):
        fixture = test_integration_contract.IntegrationContractTest()
        fixture.setUp()
        initial = ApplicationCheckpoint.begin(fixture.select().shard(0, 1), "original")
        candidate = initial.next(initial.cursor.advance(0, 3))
        space = FileSpace("stages", "lake", "data", "incoming")
        intent = FileOutputIntent.for_payload(candidate, "a"*64, "11111111-1111-1111-1111-111111111111",
                                              "22222222-2222-2222-2222-222222222222", space, "dedicated-output",
                                              self.payload)
        artifact = VerifiedStageArtifact(space, StageSource(intent.location.path, "actual-single-put-v1",
                                                           len(self.payload)), intent.content_sha256,
                                         "application/octet-stream")
        stage_intent = StageOutputIntent(candidate, intent.transform_sha256, intent.stage_id,
                                         intent.destination_table_id, (artifact,))
        return initial, intent, stage_intent

    def test_actual_positive_single_put_and_original_stage_receipt_same_application_owner(self):
        initial, intent, expected = self.build()
        self.assertEqual(FileOutputIntent.from_wire(intent.wire()), intent)
        self.assertEqual(FileOutputAttempt.from_wire(FileOutputAttempt(intent).wire()), FileOutputAttempt(intent))
        with TemporaryDirectory() as directory:
            directory = Path(directory)
            db = directory / "app.db"
            # Historical original four-column owner upgrade remains valid.
            with sqlite3.connect(db) as con:
                con.execute("""CREATE TABLE pangrova_application_checkpoint (
                            selection TEXT NOT NULL, shard TEXT NOT NULL, epoch INTEGER NOT NULL, wire TEXT NOT NULL,
                            PRIMARY KEY(selection, shard, epoch))""")
                con.execute("INSERT INTO pangrova_application_checkpoint VALUES (?,?,?,?)",
                            (initial.selection_digest, initial.shard_id, initial.epoch, initial.wire()))
            store = LocalCheckpointStore(db)
            with single_put_stage_driver_fixture(directory, intent, expected) as (endpoint, origin, cert, state, local):
                state["before_put"] = lambda: self.assertEqual(
                    LocalCheckpointStore(db).pending_file_output(initial), FileOutputAttempt(intent))
                with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    with self.assertRaisesRegex(ValueError, "frozen application attempt"):
                        store.submit_file_output(initial, files, stage, intent, self.payload + b"x")
                    with self.assertRaisesRegex(DatasetReadError, "exact durable positive ACK"):
                        store.submit_file_output(initial, files, stage, intent, None)
                    self.assertIsNone(store.pending_file_output(initial))
                    with Client(endpoint, token="other-fixture-token", ca_file=cert) as other:
                        with self.assertRaisesRegex(ValueError, "one original authenticated client"):
                            store.submit_file_output(initial, files, StageClient(other), intent, self.payload)
                    self.assertIsNone(store.pending_file_output(initial))
                    self.assertEqual(state["grants"], {})
                    actual, status = store.submit_file_output(initial, files, stage, intent, self.payload,
                                                               window_bytes=5)
                    self.assertEqual(actual, expected)
                    self.assertEqual(status.state, "PUBLISHED")
                    self.assertEqual(local.read_bytes(), self.payload)
                    self.assertEqual(store.pending_stage_output(initial), expected)
                    self.assertIsNone(store.pending_file_output(initial))
                    self.assertEqual(store.read(initial), initial)
                    self.assertEqual(state["put"], 1)
                    self.assertEqual(state["stage"], 1)
                    self.assertGreater(state["get"], 1)
                    with self.assertRaisesRegex(DatasetReadError, "no FILE write"):
                        store.submit_file_output(initial, files, stage, intent, self.payload)
                    with sqlite3.connect(db) as con:
                        con.execute("CREATE TABLE app_outputs (key TEXT, manifest TEXT)")
                    confirmed = store.confirm_stage_output(initial, stage, actual,
                        lambda con, key, status: con.execute("INSERT INTO app_outputs VALUES (?,?)",
                                                             (key, status.manifest_sha256)))
                    self.assertEqual(confirmed, intent.candidate)
                    self.assertIsNone(store.pending_stage_output(confirmed))
                    self.assertEqual(state["put"], 1)
                    self.assertEqual(state["stage"], 1)
            with sqlite3.connect(db) as con:
                self.assertEqual(con.execute("SELECT * FROM app_outputs").fetchall(),
                                 [(intent.candidate.output_key, "b"*64)])

    def test_actual_lost_put_ack_remains_unknown_and_never_reuses_path(self):
        initial, intent, expected = self.build()
        with TemporaryDirectory() as directory:
            directory = Path(directory)
            db = directory / "app.db"
            store = LocalCheckpointStore(db)
            store.enroll(initial)
            with single_put_stage_driver_fixture(directory, intent, expected) as (endpoint, origin, cert, state, local):
                state["lost_ack"] = True
                with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    with self.assertRaises(FileOutputOutcomeUncertain):
                        store.submit_file_output(initial, files, stage, intent, self.payload)
                    self.assertEqual(local.read_bytes(), self.payload)
                    self.assertEqual(store.pending_file_output(initial), FileOutputAttempt(intent))
                    self.assertEqual(state["put"], 1)
                    self.assertEqual(state["head"], 0)
                    self.assertEqual(state["get"], 0)
                    self.assertEqual(state["stage"], 0)
                    state["lost_ack"] = False
                    with self.assertRaises(FileOutputOutcomeUncertain):
                        store.submit_file_output(initial, files, stage, intent, None)
                    with self.assertRaises(FileOutputOutcomeUncertain):
                        store.submit_file_output(initial, files, stage, intent, self.payload)
                    with self.assertRaisesRegex(DatasetReadError, "Changed original durable FILE"):
                        store.submit_file_output(initial, files, stage, replace(intent, transform_sha256="f"*64),
                                                 self.payload)
                    changed_path = replace(intent.location, path="other-output/" + intent.location.path.rsplit("/", 1)[1])
                    with self.assertRaisesRegex(DatasetReadError, "Changed original durable FILE"):
                        store.submit_file_output(initial, files, stage, replace(intent, location=changed_path),
                                                 self.payload)
                    with self.assertRaises(DatasetReadError):
                        store.submit_stage_output(initial, stage, expected)
                    replacement = store.handoff(initial, "replacement")
                    self.assertEqual(store.pending_file_output(replacement), FileOutputAttempt(intent))
                    with self.assertRaises(FileOutputOutcomeUncertain):
                        store.submit_file_output(replacement, files, stage, intent, self.payload)
                    self.assertEqual(store.read(initial), replacement)
                    self.assertEqual(state["put"], 1)
                    self.assertEqual(state["stage"], 0)
                    self.assertEqual(state["head"], 0)

    def test_saved_actual_ack_reopens_read_only_and_exactly_once_stage_attempt(self):
        initial, intent, expected = self.build()
        with TemporaryDirectory() as directory:
            directory = Path(directory)
            db = directory / "app.db"
            store = LocalCheckpointStore(db)
            store.enroll(initial)
            with single_put_stage_driver_fixture(directory, intent, expected) as (endpoint, origin, cert, state, local):
                state["bad_head"] = True
                with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    with self.assertRaisesRegex(DatasetReadError, "metadata differs"):
                        store.submit_file_output(initial, files, stage, intent, self.payload)
                    saved = LocalCheckpointStore(db).pending_file_output(initial)
                    self.assertEqual(saved.acknowledged.version, "actual-single-put-v1")
                    self.assertEqual(saved.acknowledged.location, intent.location)
                    self.assertEqual(store.read(initial), initial)
                    self.assertEqual(state["put"], 1)
                    self.assertEqual(state["stage"], 0)
                    state["bad_head"] = False
                    state["deny_read"] = True
                    with self.assertRaises(RequestError):
                        store.submit_file_output(initial, files, stage, intent, self.payload)
                    self.assertEqual(state["put"], 1)
                    self.assertEqual(state["stage"], 0)
                    state["deny_read"] = False
                    state["bad_get"] = True
                    with self.assertRaisesRegex(DatasetReadError, "bytes differ"):
                        store.submit_file_output(initial, files, stage, intent, self.payload)
                    self.assertEqual(state["put"], 1)
                    self.assertEqual(state["stage"], 0)
                    state["bad_get"] = False
                    # Restart: restore only the durable original intent and
                    # ACK, create a fresh authenticated client, no payload.
                    reopened = LocalCheckpointStore(db)
                    frozen = reopened.pending_file_output(initial).intent
                    with Client(endpoint, token="fixture-token", ca_file=cert) as replacement_client:
                        actual, status = reopened.submit_file_output(
                            initial, FileClient(replacement_client, worker_origins=[origin], ca_file=cert),
                            StageClient(replacement_client), frozen, None)
                    self.assertEqual(actual, expected)
                    self.assertEqual(status.state, "PUBLISHED")
                    self.assertEqual(state["put"], 1)
                    self.assertEqual(state["stage"], 1)
                    self.assertEqual(store.pending_stage_output(initial), expected)

    def test_pre_dispatch_crash_denied_write_and_stage_unknown_do_not_invent_another_put(self):
        initial, intent, expected = self.build()
        for mode in ("before_put_crash", "denied_write", "stage_unknown", "known_ack_handoff"):
            with self.subTest(mode=mode), TemporaryDirectory() as directory:
                directory = Path(directory)
                db = directory / "app.db"
                store = LocalCheckpointStore(db)
                store.enroll(initial)
                with single_put_stage_driver_fixture(directory, intent, expected) as (endpoint, origin, cert, state, local):
                    with Client(endpoint, token="fixture-token", ca_file=cert, max_retries=0) as client:
                        files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                        if mode == "before_put_crash":
                            _, first = store._reserve_file_output(initial, intent)
                            self.assertTrue(first)
                        elif mode == "denied_write":
                            state["deny_write"] = True
                        elif mode == "stage_unknown":
                            state["stage_lost"] = True
                        else:
                            state["bad_get"] = True
                        if mode in ("before_put_crash", "denied_write"):
                            with self.assertRaises(FileOutputOutcomeUncertain):
                                store.submit_file_output(initial, files, stage, intent, self.payload)
                            self.assertEqual(store.pending_file_output(initial), FileOutputAttempt(intent))
                            state["deny_write"] = False
                            with self.assertRaises(FileOutputOutcomeUncertain):
                                store.submit_file_output(initial, files, stage, intent, None)
                            self.assertEqual(state["put"], 0)
                            self.assertEqual(state["stage"], 0)
                        elif mode == "stage_unknown":
                            with self.assertRaises(RequestError):
                                store.submit_file_output(initial, files, stage, intent, self.payload)
                            self.assertEqual(store.pending_stage_output(initial), expected)
                            self.assertEqual(state["put"], 1)
                            self.assertEqual(state["stage"], 1)
                            with self.assertRaisesRegex(DatasetReadError, "no FILE write"):
                                store.submit_file_output(initial, files, stage, intent, self.payload)
                            self.assertEqual(store.submit_stage_output(initial, stage, expected).state, "PUBLISHED")
                            self.assertEqual(state["stage_get"], 1)
                            self.assertEqual(state["put"], 1)
                            self.assertEqual(state["stage"], 1)
                        else:
                            with self.assertRaisesRegex(DatasetReadError, "bytes differ"):
                                store.submit_file_output(initial, files, stage, intent, self.payload)
                            replacement = store.handoff(initial, "replacement")
                            self.assertEqual(store.pending_file_output(replacement).acknowledged.version, "actual-single-put-v1")
                            state["bad_get"] = False
                            with self.assertRaisesRegex(DatasetReadError, "Drain the previous FILE owner"):
                                store.submit_file_output(replacement, files, stage, intent, None)
                            self.assertEqual(state["put"], 1)
                            self.assertEqual(state["stage"], 0)

    def test_two_connections_one_file_dispatch_and_failed_ack_persistence_remain_closed(self):
        from threading import Event
        initial, intent, expected = self.build()
        for fail_persist in (False, True):
            with self.subTest(fail_persist=fail_persist), TemporaryDirectory() as directory:
                directory = Path(directory)
                db = directory / "app.db"
                store = LocalCheckpointStore(db)
                store.enroll(initial)
                ready, release = Event(), Event()

                def before_put():
                    ready.set()
                    if not release.wait(10):
                        raise AssertionError("Fixture second owner did not observe pending attempt")

                def before_ack():
                    if fail_persist:
                        with sqlite3.connect(db) as con:
                            con.execute("""CREATE TRIGGER bad_ack BEFORE UPDATE ON pangrova_application_checkpoint
                                           BEGIN SELECT RAISE(IGNORE); END""")

                with single_put_stage_driver_fixture(directory, intent, expected) as (endpoint, origin, cert, state, local):
                    state["before_put"] = before_put
                    state["before_ack"] = before_ack

                    def perform():
                        with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                            return LocalCheckpointStore(db).submit_file_output(
                                initial, FileClient(client, worker_origins=[origin], ca_file=cert),
                                StageClient(client), intent, self.payload)

                    with ThreadPoolExecutor(2) as pool:
                        one = pool.submit(perform)
                        try:
                            self.assertTrue(ready.wait(10))
                            self.assertEqual(store.pending_file_output(initial), FileOutputAttempt(intent))
                            with self.assertRaises(FileOutputOutcomeUncertain):
                                pool.submit(perform).result(timeout=5)
                        finally:
                            release.set()
                        if fail_persist:
                            with self.assertRaises(FileOutputOutcomeUncertain):
                                one.result(timeout=10)
                            with sqlite3.connect(db) as con:
                                con.execute("DROP TRIGGER bad_ack")
                            self.assertEqual(store.pending_file_output(initial), FileOutputAttempt(intent))
                            with self.assertRaises(FileOutputOutcomeUncertain):
                                perform()
                            self.assertEqual(state["stage"], 0)
                        else:
                            self.assertEqual(one.result(timeout=10)[0], expected)
                            self.assertEqual(store.pending_stage_output(initial), expected)
                            self.assertEqual(state["stage"], 1)
                    self.assertEqual(state["put"], 1)
