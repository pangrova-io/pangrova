"""Shared real HTTP test fixture: no external Stage or FILE deployment."""
from contextlib import contextmanager
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import socket
from threading import Thread

from pangrova.dataset import DatasetSourceVersion, MaterializedDatasetManifest
from pangrova.files import FileSpace
from pangrova.integrations import ApplicationCheckpoint, InputSelection, ReadBudget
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

