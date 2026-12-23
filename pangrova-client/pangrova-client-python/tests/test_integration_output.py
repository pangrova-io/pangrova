import io
from dataclasses import replace
from hashlib import sha256
import unittest

from pangrova import Client
from pangrova.dataset import DatasetReadError
from pangrova.files import FileClient, FileLocation
from pangrova.integrations import ApplicationCheckpoint
from pangrova.integrations._output import (StageOutputIntent, require_published_stage_output,
                                          submit_or_observe_stage_output, verify_acknowledged_stage_artifact)
from pangrova.stage import StageClient
from test_client import CoordinatorFixture, coordinator
from test_files import FileFixture
from test_integration_contract import IntegrationContractTest


class StageOutputTest(unittest.TestCase):
    def test_known_upload_original_head_bytes_and_terminal_stage_receipts(self):
        fixture = IntegrationContractTest()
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
