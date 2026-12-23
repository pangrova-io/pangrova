import io
import json
import sqlite3
import socket
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
from dataclasses import replace
from hashlib import sha256
import unittest

from pangrova import Client, ConnectionError, RequestError
from pangrova.dataset import DatasetReadError
from pangrova.files import FileClient, FileLocation, FileSpace
from pangrova.integrations import ApplicationCheckpoint, LocalCheckpointStore
from pangrova.integrations._output import (StageOutputIntent, VerifiedStageArtifact, require_published_stage_output,
                                          submit_or_observe_stage_output, verify_acknowledged_stage_artifact)
from pangrova.stage import StageClient, StageSource
from test_client import CoordinatorFixture, coordinator
from test_files import FileFixture
import test_integration_contract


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


@contextmanager
def lost_post_stage(intent):
    """Real HTTP socket: admit one exact request, drop the POST response."""
    calls = []
    state = {"submitted": False, "authorized": True, "bad_digest": False}
    status = dict(importId=intent.request.import_id, state="PUBLISHED", requestedSources=1,
                  discoveredSources=1, manifestSha256="b"*64, requestSha256=intent.request.request_sha256())
    artifact = intent.artifacts[0]
    source = dict(ordinal=0, relativePath=artifact.source.relative_path, phase="PUBLISHED",
                  sourceSha256="c"*64, sizeBytes=artifact.source.size_bytes,
                  contentSha256=artifact.content_sha256, mimeType=artifact.mime_type, discoveryFailureCode=None)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            calls.append("POST")
            assert self.path == "/v1/stage-imports"
            received = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            assert received == intent.request.to_wire()
            assert not state["submitted"]
            state["submitted"] = True
            self.close_connection = True
            self.connection.shutdown(socket.SHUT_RDWR)

        def do_GET(self):
            calls.append("GET")
            base = "/v1/stage-imports/" + intent.request.import_id
            if not state["authorized"]:
                code, payload = 403, {"error_code": "DENIED", "message": "fixture denied"}
            elif not state["submitted"] or not self.path.startswith(base):
                code, payload = 404, {"message": "unknown original request"}
            elif self.path.startswith(base + "/sources?"):
                observed = dict(source)
                if state["bad_digest"]:
                    observed["contentSha256"] = "f"*64
                code, payload = 200, dict(status=status, offset=0, nextOffset=None, sources=[observed])
            elif self.path == base:
                code, payload = 200, status
            else:
                raise AssertionError(self.path)
            data = json.dumps(payload).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", calls, state
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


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
