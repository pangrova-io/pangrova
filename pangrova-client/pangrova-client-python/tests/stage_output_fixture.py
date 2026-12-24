"""Shared real HTTP test fixture: no external Stage or FILE deployment."""
from contextlib import closing, contextmanager
from dataclasses import replace
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import socket
import sqlite3
from threading import Thread

from pangrova.dataset import DatasetReadError, DatasetSourceVersion, MaterializedDatasetManifest
from pangrova.files import FileSpace
from pangrova.integrations import (ApplicationCheckpoint, InputSelection, ReadBudget,
                                   confirm_stage_output_with_authority)
from pangrova.integrations._output import StageOutputIntent, VerifiedStageArtifact
from pangrova.stage import StageSource


def receipt_fixture_intent():
    """Synthetic already-verified receipt premise for framework metadata tests.

    Separate original FILE protocol tests verify actual acknowledged bytes.
    """
    manifest = MaterializedDatasetManifest("lake", "training", "samples", 7, "a"*64, "b"*64, "order-v1",
                                          ("id",), 3, 4102444800000,
                                          (DatasetSourceVersion("lake.raw.samples", "ICEBERG", "1"),))
    selected = InputSelection(manifest, "MATERIALIZED", ("id",), ReadBudget(3, 4096, 4, 2, 15), 0, 3)
    previous = ApplicationCheckpoint.begin(selected.shard(0, 1), "driver")
    space = FileSpace("stages", "lake", "data", "incoming")
    artifacts = tuple(VerifiedStageArtifact(space, StageSource(name, "immutable-" + str(i), 3),
                                            sha256(bytes([i])*3).hexdigest(), "application/octet-stream")
                      for i, name in enumerate(("out-a.bin", "out-b.bin")))
    intent = StageOutputIntent(previous.next(previous.cursor.advance(0, 3)), "c"*64,
                               "11111111-1111-1111-1111-111111111111",
                               "22222222-2222-2222-2222-222222222222", artifacts)
    return previous, intent


@contextmanager
def lost_post_stage(intent):
    """Real HTTP socket: admit one exact request, drop the POST response."""
    calls = []
    state = {"submitted": False, "authorized": True, "bad_digest": False, "page_status": {}}
    status = dict(importId=intent.request.import_id, state="PUBLISHED", requestedSources=len(intent.artifacts),
                  discoveredSources=len(intent.artifacts), manifestSha256="b"*64, requestSha256=intent.request.request_sha256())
    sources = [dict(ordinal=ordinal, relativePath=artifact.source.relative_path, phase="PUBLISHED",
                    sourceSha256="c"*64, sizeBytes=artifact.source.size_bytes,
                    contentSha256=artifact.content_sha256, mimeType=artifact.mime_type, discoveryFailureCode=None)
               for ordinal, artifact in enumerate(intent.artifacts)]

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
                observed = [dict(source) for source in sources]
                if state["bad_digest"]:
                    observed[0]["contentSha256"] = "f"*64
                code, payload = 200, dict(status={**status, **state["page_status"]}, offset=0,
                                    nextOffset=None, sources=observed)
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




class ExternalStageAuthorityFixture:
    """Test-only external application's durable original one-row CAS.

    Distinct from the SDK LocalCheckpointStore, not a Pangrova database.
    """
    def __init__(self, path):
        self.path = path

    def enroll(self, previous):
        with closing(sqlite3.connect(self.path)) as con, con:
            con.execute("CREATE TABLE original_application (checkpoint TEXT, pending TEXT)")
            con.execute("INSERT INTO original_application VALUES (?, NULL)", (previous.wire(),))

    @staticmethod
    def _wire(intent):
        return json.dumps(intent.wire(), sort_keys=True, separators=(",", ":"), ensure_ascii=False)

    @staticmethod
    def _owned(con, previous):
        checkpoint, pending = con.execute("SELECT checkpoint, pending FROM original_application").fetchone()
        if checkpoint != previous.wire():
            raise DatasetReadError("Original external application owner fenced")
        return pending

    def reserve_stage_output(self, previous, intent):
        with closing(sqlite3.connect(self.path)) as con, con:
            con.execute("BEGIN IMMEDIATE")
            pending = self._owned(con, previous)
            encoded = self._wire(intent)
            candidate = previous.next(intent.candidate.cursor,
                                      model_state_sha256=intent.candidate.model_state_sha256,
                                      random_state_sha256=intent.candidate.random_state_sha256)
            if candidate != replace(intent.candidate, owner=previous.owner, generation=previous.generation):
                raise DatasetReadError("External application candidate differs")
            if pending is not None:
                if pending != encoded:
                    raise DatasetReadError("Changed exact original attempt")
                return False
            if candidate != intent.candidate:
                raise DatasetReadError("Original external application owner fenced")
            changed = con.execute("UPDATE original_application SET pending=? WHERE checkpoint=? AND pending IS NULL",
                                  (encoded, previous.wire())).rowcount
            if changed != 1:
                raise DatasetReadError("Original external application reservation failed")
        return True

    def pending_stage_output(self, previous):
        with closing(sqlite3.connect(self.path)) as con:
            pending = self._owned(con, previous)
        return None if pending is None else StageOutputIntent.from_wire(json.loads(pending))

    def handoff(self, previous, owner):
        candidate = replace(previous, owner=owner, generation=previous.generation + 1)
        with closing(sqlite3.connect(self.path)) as con, con:
            con.execute("BEGIN IMMEDIATE")
            self._owned(con, previous)
            changed = con.execute("UPDATE original_application SET checkpoint=? WHERE checkpoint=?",
                                  (candidate.wire(), previous.wire())).rowcount
            if changed != 1:
                raise DatasetReadError("Original external application owner fenced")
        return candidate

    def confirm_stage_output(self, previous, stage, intent):
        return confirm_stage_output_with_authority(self, previous, stage, intent)

    def commit_verified_stage_output(self, previous, candidate, intent, status):
        # The shared driver has already verified the actual complete authorized
        # receipt. This is only this external application's original atomic CAS.
        expected = previous.next(intent.candidate.cursor,
                                 model_state_sha256=intent.candidate.model_state_sha256,
                                 random_state_sha256=intent.candidate.random_state_sha256)
        if candidate != expected or candidate != replace(
                intent.candidate, owner=previous.owner, generation=previous.generation):
            raise DatasetReadError("External application candidate differs")
        with closing(sqlite3.connect(self.path)) as con, con:
            con.execute("BEGIN IMMEDIATE")
            if self._owned(con, previous) != self._wire(intent):
                raise DatasetReadError("Original external application intent differs")
            con.execute("CREATE TABLE IF NOT EXISTS output_receipt (key TEXT PRIMARY KEY, manifest TEXT)")
            con.execute("INSERT INTO output_receipt VALUES (?, ?)", (candidate.output_key, status.manifest_sha256))
            changed = con.execute("UPDATE original_application SET checkpoint=?, pending=NULL "
                                  "WHERE checkpoint=? AND pending=?",
                                  (candidate.wire(), previous.wire(), self._wire(intent))).rowcount
            if changed != 1:
                raise DatasetReadError("Original external application confirmation fenced")
        return candidate
