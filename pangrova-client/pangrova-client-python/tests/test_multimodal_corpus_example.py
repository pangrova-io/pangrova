"""Execute the real public corpus example against a TLS, file-backed loopback FILE fixture.

This does not run a deployed Stage importer, Native execution, or Arrow Flight.
"""

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import ssl
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

from pangrova import Client
from pangrova.files import FileClient, FileLocation, FileSpace, FileVersion
from pangrova.stage import StageImportRequest
from test_client import CoordinatorFixture, coordinator
from test_seekable_file import media_corpus


class CorpusHttpFixture:
    def __init__(self, directory: Path):
        self.directory = directory
        self.grants = {}
        self.uploads = {}
        self.objects = {}
        self.upload_counter = 0
        self.ranges = 0
        self.read_intervals = []
        self.before_range = None
        self.part_count = 0
        self.list_calls = 0
        self.auth_forwarded = False
        self.immutable_head = True

    def register_current(self, path, local, digest):
        self.objects[path] = {"local": local,
                              "metadata": {"path": path, "size": local.stat().st_size,
                                           "providerVersion": "retained-current-" + path,
                                           "etag": '"' + digest + '"', "contentType": "application/octet-stream",
                                           "lastModified": "2026-11-30T00:00:00Z"}}

    def coordinator(self, origin: str):
        fixture = CoordinatorFixture()

        def response(method, path, body):
            if method != "POST" or not path.endswith("/files/access"):
                return 404, {}
            token = f"grant-{len(self.grants)+1}"
            self.grants[token] = (body["path"], body["operation"])
            return 200, {"workerUrl": origin, "descriptor": token, "signature": "fixture-signature",
                         "path": body["path"], "operation": body["operation"],
                         "expiresAtEpochMillis": int((datetime.now(timezone.utc)
                                                      + timedelta(minutes=5)).timestamp() * 1000)}
        fixture.override = response
        return fixture

    @contextmanager
    def worker(self, tls):
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def send_json(self, body, status=200):
                data = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def request_body(self):
                return json.loads(self.rfile.read(int(self.headers["Content-Length"])))

            def require_grant(self, fields, operation):
                if self.headers.get("Authorization") is not None:
                    owner.auth_forwarded = True
                    raise AssertionError("Coordinator auth sent to Worker")
                if fields.get("signature") != "fixture-signature":
                    raise AssertionError("Missing fixture data-plane signature")
                path, actual = owner.grants[fields["descriptor"]]
                if actual != operation:
                    raise AssertionError("Wrong FILE grant operation")
                return path

            def query(self):
                route = urlsplit(self.path)
                return route.path, {k: v[0] for k, v in parse_qs(route.query).items()}

            def do_POST(self):
                route, query = self.query()
                if route == "/v1/file-space/head":
                    path = self.require_grant(query, "head")
                    metadata = owner.objects[path]["metadata"]
                    self.send_json(metadata | {"immutableVersionId": metadata["providerVersion"]
                                               if owner.immutable_head else None})
                    return
                body = self.request_body()
                if route == "/v1/file-space/list":
                    prefix = self.require_grant(body, "list")
                    owner.list_calls += 1
                    keys = sorted(key for key in owner.objects if key == prefix or key.startswith(prefix + "/"))
                    start = 0 if body["pageToken"] is None else int(body["pageToken"])
                    # Force actual multi-page listing of even this tiny corpus.
                    count = min(body["pageSize"], 2)
                    selected = keys[start:start+count]
                    next_token = str(start+count) if start+count < len(keys) else None
                    self.send_json({"files": [owner.objects[key]["metadata"] for key in selected],
                                    "nextPageToken": next_token})
                    return
                if route == "/v1/file-space/multipart/begin":
                    path = self.require_grant(body, "write")
                    owner.upload_counter += 1
                    upload_id = f"fixture-upload-{owner.upload_counter}"
                    owner.uploads[upload_id] = {"path": path, "mime": body["contentType"], "parts": []}
                    self.send_json({"uploadId": upload_id, "descriptor": body["descriptor"],
                                    "signature": body["signature"], "partSize": 64*1024,
                                    "expiresAtEpochMillis": int((datetime.now(timezone.utc)
                                                                   + timedelta(hours=1)).timestamp()*1000)})
                    return
                if route == "/v1/file-space/multipart/complete":
                    path = self.require_grant(body, "write")
                    upload = owner.uploads[body["uploadId"]]
                    if upload["path"] != path or body["parts"] != [part["receipt"] for part in upload["parts"]]:
                        raise AssertionError("Multipart completion differs from actual acknowledged parts")
                    target = owner.directory / (body["uploadId"] + ".object")
                    digest, total = hashlib.sha256(), 0
                    with target.open("wb") as output:
                        for part in upload["parts"]:
                            with part["local"].open("rb") as source:
                                while chunk := source.read(64*1024):
                                    output.write(chunk)
                                    digest.update(chunk)
                                    total += len(chunk)
                    metadata = {"path": path, "size": total, "providerVersion": f"object-version-{owner.upload_counter}",
                                "etag": '"' + digest.hexdigest() + '"', "contentType": upload["mime"],
                                "lastModified": "2026-11-30T00:00:00Z"}
                    owner.objects[path] = {"local": target, "metadata": metadata}
                    self.send_json(metadata)
                    return
                self.send_error(404)

            def do_PUT(self):
                route, query = self.query()
                if route != "/v1/file-space/multipart/part":
                    self.send_error(404)
                    return
                path = self.require_grant(query, "write")
                upload_id = query["uploadId"]
                upload = owner.uploads[upload_id]
                length = int(self.headers["Content-Length"])
                part_number = int(query["partNumber"])
                if (path != upload["path"] or length != int(query["length"])
                        or part_number != len(upload["parts"]) + 1 or not 0 < length <= 64*1024):
                    raise AssertionError("Multipart part differs from requested exact order/length")
                target = owner.directory / f"{upload_id}-{part_number}.part"
                digest = hashlib.sha256()
                remaining = length
                with target.open("wb") as output:
                    while remaining:
                        chunk = self.rfile.read(min(16*1024, remaining))
                        if not chunk:
                            raise AssertionError("Premature fixture upload EOF")
                        output.write(chunk)
                        digest.update(chunk)
                        remaining -= len(chunk)
                receipt = {"partNumber": part_number, "etag": digest.hexdigest(), "size": length}
                upload["parts"].append({"local": target, "receipt": receipt})
                owner.part_count += 1
                self.send_json(receipt)

            def do_GET(self):
                route, query = self.query()
                if route != "/v1/file-space/object":
                    self.send_error(404)
                    return
                path = self.require_grant(query, "read")
                obj = owner.objects[path]
                metadata = obj["metadata"]
                if query.get("version") != metadata["providerVersion"] or self.headers["If-Match"] != metadata["etag"]:
                    self.send_error(412)
                    return
                if metadata["size"] == 0:
                    if self.headers.get("Range") is not None:
                        self.send_error(416)
                        return
                    owner.read_intervals.append((path, 0, 0))
                    self.send_response(200)
                    self.send_header("Content-Length", "0")
                    self.send_header("ETag", metadata["etag"])
                    self.end_headers()
                    return
                first, last = self.headers["Range"].removeprefix("bytes=").split("-")
                start, stop = int(first), int(last)+1
                if not 0 <= start < stop <= metadata["size"]:
                    self.send_error(416)
                    return
                owner.ranges += 1
                owner.read_intervals.append((path, start, stop))
                if owner.before_range is not None:
                    owner.before_range(start, stop)
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{stop-1}/{metadata['size']}")
                self.send_header("Content-Length", str(stop-start))
                self.send_header("ETag", metadata["etag"])
                self.end_headers()
                with obj["local"].open("rb") as source:
                    source.seek(start)
                    remaining = stop-start
                    while remaining:
                        chunk = source.read(min(64*1024, remaining))
                        if not chunk:
                            raise AssertionError("Premature fixture range EOF")
                        self.wfile.write(chunk)
                        remaining -= len(chunk)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(*tls)
        server.socket = context.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"https://localhost:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()
            server.server_close()


class MultimodalCorpusExampleTest(unittest.TestCase):
    @staticmethod
    def digest_file(path):
        digest = hashlib.sha256()
        with path.open("rb") as source:
            while chunk := source.read(64 * 1024):
                digest.update(chunk)
        return digest.hexdigest()

    def test_prepared_report_selection_requires_exact_named_stage_and_complete_sources(self):
        root = Path(__file__).resolve().parents[3]
        examples = root / "examples/python"
        sys.path.insert(0, str(examples))
        try:
            from prepare_stage_import import prepare_request
        finally:
            sys.path.remove(str(examples))
        space = FileSpace("stages", "lake.raw", "media", "landing")
        stage = {"catalog": space.catalog, "schema": space.schema, "space": space.space}
        entry = {"path": "corpus/a.txt", "providerVersion": "v1", "immutableVersionId": "v1", "size": 3,
                 "etag": "etag", "mimeType": "text/plain", "sha256": "a" * 64, "inspection": {}}
        valid = {"qualification": "verified-conditional-current-file-plane", "stage": stage,
                 "prefix": "corpus", "objects": [entry]}
        ids = tuple(str(uuid4()) for _ in range(3))
        with tempfile.TemporaryDirectory() as temp:
            report = Path(temp) / "report.json"
            report.write_text(json.dumps(valid))
            self.assertEqual(prepare_request(report, space, *ids).selection.sources[0].relative_path, "corpus/a.txt")
            for invalid in (valid | {"stage": {"catalog": "lake", "schema": "raw.media", "space": "landing"}},
                            valid | {"objects": [entry, entry]},
                            valid | {"objects": [entry | {"path": "other/a.txt"}]},
                            valid | {"objects": [entry | {"immutableVersionId": "v2"}]},
                            valid | {"objects": [entry | {"size": True}]},
                            valid | {"objects": [entry | {"sha256": None}]},
                            valid | {"objects": []}):
                report.write_text(json.dumps(invalid))
                with self.assertRaises(ValueError):
                    prepare_request(report, space, *ids)
            report.write_text(json.dumps(valid))
            with patch("prepare_stage_import.MAX_REPORT_BYTES", 64), self.assertRaises(ValueError):
                prepare_request(report, space, *ids)

    def test_real_stream_example_downloads_across_fresh_windows_and_verifies_empty_version(self):
        root = Path(__file__).resolve().parents[3]
        example = root / "examples/python/stream_file.py"
        tls_dir = root / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
        tls = (str(tls_dir / "localhost-cert.pem"), str(tls_dir / "localhost-key.pem"))
        window = 64 * 1024 ** 2
        length = window + 257
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            fixture = CorpusHttpFixture(directory)
            source = directory / "large.source"
            with source.open("wb") as target:
                target.seek(length - 1)
                target.write(b"q")
            expected = self.digest_file(source)
            fixture.register_current("large.bin", source, expected)
            empty = directory / "empty.source"
            empty.touch()
            empty_digest = self.digest_file(empty)
            fixture.register_current("empty.bin", empty, empty_digest)
            with fixture.worker(tls) as worker:
                coord = fixture.coordinator(worker)
                with coordinator(coord, tls) as url:
                    env = dict(os.environ, PANGROVA_URL=url, PANGROVA_TOKEN="fixture-token",
                               PANGROVA_REST_CA=tls[0], PANGROVA_FILE_CA=tls[0])
                    for name, size, digest in (("large.bin", length, expected), ("empty.bin", 0, empty_digest)):
                        output = directory / (name + ".download")
                        args = [sys.executable, str(example), "--kind", "stages", "--catalog", "lake",
                                "--schema", "media", "--space", "landing", "--path", name,
                                "--worker-origin", worker, "download", "--output", str(output)]
                        run = subprocess.run(args, env=env, capture_output=True, text=True, timeout=90)
                        self.assertEqual(run.returncode, 0, (run.stdout, run.stderr))
                        self.assertIn(f"Downloaded {size} bytes; SHA256 {digest}", run.stdout)
                        self.assertEqual(output.stat().st_size, size)
                        self.assertEqual(self.digest_file(output), digest)
            self.assertEqual(fixture.read_intervals, [
                ("large.bin", 0, window), ("large.bin", window, length), ("empty.bin", 0, 0)])
            self.assertEqual(list(fixture.grants.values()), [
                ("large.bin", "head"), ("large.bin", "read"), ("large.bin", "read"),
                ("empty.bin", "head"), ("empty.bin", "read")])

    def test_example_consumer_stops_on_application_failure_without_retry(self):
        root = Path(__file__).resolve().parents[3]
        examples = root / "examples/python"
        sys.path.insert(0, str(examples))
        try:
            from stream_file import consume_file
        finally:
            sys.path.remove(str(examples))
        tls_dir = root / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
        tls = (str(tls_dir / "localhost-cert.pem"), str(tls_dir / "localhost-key.pem"))
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            fixture = CorpusHttpFixture(directory)
            source = directory / "small.source"
            source.write_bytes(b"ordinary payload")
            fixture.register_current("small.bin", source, self.digest_file(source))
            with fixture.worker(tls) as worker:
                coord = fixture.coordinator(worker)
                with coordinator(coord, tls) as url, Client(url, token="fixture-token", ca_file=tls[0]) as client:
                    files = FileClient(client, worker_origins=[worker], ca_file=tls[0], chunk_bytes=2)
                    version = files.stat(FileLocation("stages", "lake", "media", "landing", "small.bin"))
                    accepted = []
                    def process(chunk):
                        if accepted:
                            raise RuntimeError("Application processing failed")
                        accepted.append(chunk)
                    with self.assertRaisesRegex(RuntimeError, "Application processing failed"):
                        consume_file(files, version, process)
                    self.assertEqual(accepted, [b"or"])
            self.assertEqual(fixture.read_intervals, [("small.bin", 0, source.stat().st_size)])
            self.assertEqual(list(fixture.grants.values()), [("small.bin", "head"), ("small.bin", "read")])

    def test_real_example_uploads_four_media_types_and_checks_current_content_through_tls(self):
        root = Path(__file__).resolve().parents[3]
        example = root / "examples/python/multimodal_corpus.py"
        tls_dir = root / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
        tls = (str(tls_dir / "localhost-cert.pem"), str(tls_dir / "localhost-key.pem"))
        acceptance = Path(__file__).resolve().parents[1] / "acceptance"
        sys.path.insert(0, str(acceptance))
        try:
            from multimodal import png, pdf
        finally:
            sys.path.remove(str(acceptance))
        data = {"images/inspection.png": ("image/png", png("red")),
                "documents/report.pdf": ("application/pdf", pdf("Inspection report. Red square.")),
                "text/description.txt": ("text/plain", "数据存储和音频。\n".encode()),
                "audio/sample.wav": ("audio/wav", media_corpus()["audio/sample.wav"])}
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            sources = directory / "sources"
            sources.mkdir()
            for name, (_, blob) in data.items():
                target = sources / name
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(blob)
            manifest = directory / "manifest.json"
            manifest.write_text(json.dumps([{"path": name, "mimeType": mime} for name, (mime, _) in data.items()]))
            storage = directory / "storage"
            storage.mkdir()
            receipts = directory / "receipts"
            report = directory / "report.json"
            fixture = CorpusHttpFixture(storage)
            with fixture.worker(tls) as worker:
                coord = fixture.coordinator(worker)
                with coordinator(coord, tls) as url:
                    env = dict(os.environ, PANGROVA_URL=url, PANGROVA_TOKEN="fixture-token",
                               PANGROVA_REST_CA=tls[0], PANGROVA_FILE_CA=tls[0])
                    args = [sys.executable, str(example), "--catalog", "lake", "--schema", "media",
                            "--stage", "landing", "--prefix", "isolated-corpus",
                            "--source-dir", str(sources), "--manifest", str(manifest),
                            "--receipt-dir", str(receipts), "--report", str(report), "--worker-origin", worker]
                    complete = subprocess.run(args, env=env, capture_output=True, text=True, timeout=90)
                    self.assertEqual(complete.returncode, 0, (complete.stdout, complete.stderr))
                    self.assertIn("Verified 4 current-version FILE objects", complete.stdout)
                    self.assertTrue(all(request[2].get("Authorization") == "Bearer fixture-token"
                                        for request in coord.requests))
                    restore = [sys.executable, str(example), "--catalog", "lake", "--schema", "media",
                               "--stage", "landing", "--prefix", "isolated-corpus", "--report", str(report),
                               "--worker-origin", worker, "--restore-to"]
                    for replay in ("restored", "replayed"):
                        output = directory / replay
                        reopened = subprocess.run(restore + [str(output)], env=env, capture_output=True,
                                                  text=True, timeout=20)
                        self.assertEqual(reopened.returncode, 0, (reopened.stdout, reopened.stderr))
                        self.assertIn("Reopened 4 current-version FILE objects", reopened.stdout)
                        self.assertEqual({name: (output / name).read_bytes() for name in data},
                                         {name: content for name, (_, content) in data.items()})

                    # A fresh client must reject an overwritten version and leave no exposed release.
                    changed = fixture.objects["isolated-corpus/text/description.txt"]["metadata"]
                    previous = changed["providerVersion"]
                    changed["providerVersion"] = "overwritten"
                    failed_target = directory / "incomplete"
                    failure = subprocess.run(restore + [str(failed_target)], env=env, capture_output=True,
                                             text=True, timeout=20)
                    self.assertNotEqual(failure.returncode, 0)
                    self.assertFalse(failed_target.exists())
                    self.assertFalse(list(directory.glob(".corpus-verify-*")))
                    changed["providerVersion"] = previous
                    # An otherwise verified current conditional identity is not immutable HEAD evidence.
                    sys.path.insert(0, str(example.parent))
                    try:
                        from multimodal_corpus import inspect_current
                    finally:
                        sys.path.remove(str(example.parent))
                    fixture.immutable_head = False
                    path = "isolated-corpus/text/description.txt"
                    current = fixture.objects[path]["metadata"]
                    location = FileLocation("stages", "lake", "media", "landing", path)
                    uploaded = FileVersion(location, current["providerVersion"], current["size"],
                                           current["etag"], current["contentType"])
                    with Client(url, token="fixture-token", ca_file=tls[0]) as client:
                        no_immutable = inspect_current(FileClient(client, worker_origins=[worker], ca_file=tls[0]),
                                                       location, uploaded, self.digest_file(fixture.objects[path]["local"]),
                                                       "text/plain")
                    self.assertIsNone(no_immutable["immutableVersionId"])
                    self.assertEqual(no_immutable["providerVersion"], uploaded.version)
                    fixture.immutable_head = True
                    # A second run cannot silently replace an existing corpus prefix.
                    uploads = fixture.upload_counter
                    repeated = list(args)
                    repeated[repeated.index(str(receipts))] = str(directory / "repeat-receipts")
                    repeated[repeated.index(str(report))] = str(directory / "repeat-report.json")
                    again = subprocess.run(repeated, env=env, capture_output=True, text=True, timeout=20)
                    self.assertNotEqual(again.returncode, 0)
                    self.assertEqual(fixture.upload_counter, uploads)
                    self.assertFalse((directory / "repeat-receipts").exists())

                    calls = len(coord.requests)
                    # Local explicit manifest traversal rejection happens before any grant.
                    manifest.write_text(json.dumps([{"path": "../outside.txt", "mimeType": "text/plain"}]))
                    bad = list(args)
                    bad[bad.index(str(receipts))] = str(directory / "bad-receipts")
                    bad[bad.index(str(report))] = str(directory / "bad-report.json")
                    failed = subprocess.run(bad, env=env, capture_output=True, text=True, timeout=20)
                    self.assertNotEqual(failed.returncode, 0)
                    self.assertEqual(len(coord.requests), calls)
            observed = json.loads(report.read_text())
            self.assertEqual(observed["qualification"], "verified-conditional-current-file-plane")
            self.assertEqual(observed["stage"], {"catalog": "lake", "schema": "media", "space": "landing"})
            self.assertEqual(len(observed["objects"]), len(data))
            self.assertGreater(fixture.part_count, len(data))
            self.assertGreaterEqual(fixture.list_calls, 3)
            self.assertGreater(fixture.ranges, len(data))
            self.assertFalse(fixture.auth_forwarded)
            self.assertNotIn("fixture-upload-", report.read_text())
            self.assertNotIn("uploadId", report.read_text())
            self.assertNotIn("descriptor", report.read_text())
            if os.name == "posix":
                self.assertEqual(report.stat().st_mode & 0o777, 0o600)
                self.assertEqual(receipts.stat().st_mode & 0o777, 0o700)
                self.assertTrue(all(path.stat().st_mode & 0o777 == 0o600 for path in receipts.iterdir()))
            for number, item in enumerate(observed["objects"], 1):
                relative = item["path"].removeprefix("isolated-corpus/")
                mime, expected = data[relative]
                self.assertEqual(item["mimeType"], mime)
                self.assertEqual(item["size"], len(expected))
                self.assertEqual(item["sha256"], hashlib.sha256(expected).hexdigest())
                self.assertEqual(item["etag"], fixture.objects[item["path"]]["metadata"]["etag"])
                self.assertEqual(item["immutableVersionId"], item["providerVersion"])
                self.assertEqual(fixture.objects[item["path"]]["local"].read_bytes(), expected)
                receipt = json.loads((receipts / f"{number:04d}.json").read_text())
                self.assertEqual(receipt["sourceManifest"]["sha256"], item["sha256"])
                self.assertTrue(receipt["completionAttempted"])
                self.assertTrue(all("sourceSha256" in part for part in receipt["parts"]))
            kinds = {item["mimeType"]: item["inspection"] for item in observed["objects"]}
            self.assertEqual(kinds["image/png"], {"kind": "png-header", "width": 224, "height": 224})
            self.assertEqual(kinds["application/pdf"]["kind"], "pdf-header-trailer")
            self.assertEqual(kinds["text/plain"]["kind"], "utf8-text")
            self.assertEqual(kinds["audio/wav"]["frames"], 262144)

            # Offline handoff of the actual TLS-observed report has no network,
            # credentials or replacement HEAD. Every saved expectation survives restart.
            prepare = example.parent / "prepare_stage_import.py"
            request_path = directory / "stage-request.json"
            import_id, stage_id, destination_id = (str(uuid4()) for _ in range(3))
            prepare_args = [sys.executable, str(prepare), "--report", str(report), "--catalog", "lake",
                            "--schema", "media", "--stage", "landing", "--stage-id", stage_id,
                            "--destination-table-id", destination_id, "--import-id", import_id,
                            "--request", str(request_path)]
            offline_env = {key: value for key, value in os.environ.items() if not key.startswith("PANGROVA_")}
            result = subprocess.run(prepare_args, env=offline_env, capture_output=True, text=True, timeout=20)
            self.assertEqual(result.returncode, 0, (result.stdout, result.stderr))
            self.assertIn("Prepared 4 exact Stage source expectations; not submitted", result.stdout)
            wire = json.loads(request_path.read_text())
            restored = StageImportRequest.from_wire(wire)
            self.assertEqual(restored.to_wire(), wire)
            self.assertEqual(restored.import_id, import_id)
            self.assertEqual(restored.stage_id, stage_id)
            self.assertEqual(restored.destination_table_id, destination_id)
            self.assertEqual(wire["selection"], {"mode": "EXPECTED_EXACT", "sources": sorted(
                [{"relativePath": item["path"], "immutableVersionId": item["immutableVersionId"],
                  "sizeBytes": item["size"]} for item in observed["objects"]], key=lambda item: item["relativePath"])})
            if os.name == "posix":
                self.assertEqual(request_path.stat().st_mode & 0o777, 0o600)
            repeated = subprocess.run(prepare_args, env=offline_env, capture_output=True, text=True, timeout=20)
            self.assertNotEqual(repeated.returncode, 0)
            self.assertEqual(json.loads(request_path.read_text()), wire)
            absent_report = directory / "conditional-only-report.json"
            absent_report.write_text(json.dumps(observed | {"objects": [no_immutable]}))
            rejected_request = directory / "rejected-request.json"
            absent = list(prepare_args)
            absent[absent.index(str(report))] = str(absent_report)
            absent[absent.index(str(request_path))] = str(rejected_request)
            rejected = subprocess.run(absent, env=offline_env, capture_output=True, text=True, timeout=20)
            self.assertNotEqual(rejected.returncode, 0)
            self.assertFalse(rejected_request.exists())
