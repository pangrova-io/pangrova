"""Exercise the exact FILE read benchmark through sparse, file-backed TLS fixtures."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from pangrova.files import FileLocation, FileVersion
from test_client import coordinator
from test_multimodal_corpus_example import CorpusHttpFixture


class MultimodalFileBenchmarkTest(unittest.TestCase):
    def test_exact_actual_requests_cross_four_gib_and_reject_false_integrity(self):
        root = Path(__file__).resolve().parents[3]
        tls_dir = root / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
        tls = (str(tls_dir / "localhost-cert.pem"), str(tls_dir / "localhost-key.pem"))
        script = Path(__file__).resolve().parents[1] / "acceptance/multimodal_file_read_benchmark.py"
        boundary = 1 << 32
        payload = b"known-window-crossing-four-gib"
        start = boundary - 4
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            stored, manifest, report = [work / name for name in ("source", "ranges.json", "result.json")]
            with stored.open("xb") as source:
                source.seek(start)
                source.write(payload)
            fixture = CorpusHttpFixture(work)
            fixture.register_current("sample.bin", stored, "fixture-etag")
            metadata = fixture.objects["sample.bin"]["metadata"]
            location = FileLocation("stages", "lake", "media", "landing", "sample.bin")
            version = FileVersion(location, metadata["providerVersion"], metadata["size"], metadata["etag"])
            request = {"id": "sample", "file": version.to_dict(), "start": start, "stop": start + len(payload),
                       "sha256": hashlib.sha256(payload).hexdigest()}
            manifest.write_text(json.dumps([request]), encoding="utf-8")
            with fixture.worker(tls) as worker:
                coord = fixture.coordinator(worker)
                with coordinator(coord, tls) as endpoint:
                    env = dict(os.environ, PANGROVA_URL=endpoint, PANGROVA_TOKEN="test-only",
                               PANGROVA_FILE_CA=tls[0], PANGROVA_REST_CA=tls[0])
                    args = [sys.executable, str(script), "--manifest", str(manifest), "--worker-origin", worker,
                            "--cache-observation", "initial", "--window-bytes", "7", "--build-reference", "a"*40,
                            "--report"]
                    run = subprocess.run(args + [str(report)], capture_output=True, text=True, env=env, timeout=20)
                    self.assertEqual(run.returncode, 0, (run.stdout, run.stderr))
                    result = json.loads(report.read_text())
                    self.assertEqual(result["verified_bytes"], len(payload))
                    self.assertEqual(result["worker_requests"], (len(payload) + 6) // 7)
                    self.assertGreater(result["verified_mib_per_s"], 0)
                    self.assertGreaterEqual(result["completion"]["p95_ns"], result["first_byte"]["p95_ns"])
                    self.assertRegex(result["request_set_sha256"], "^[a-f0-9]{64}$")
                    self.assertEqual(fixture.read_intervals, [
                        ("sample.bin", offset, min(offset + 7, start + len(payload)))
                        for offset in range(start, start + len(payload), 7)])
                    calls = len(fixture.read_intervals)
                    manifest.write_text(json.dumps([
                        request | {"sha256": "0"*64}, request | {"id": "unstarted"}
                    ]), encoding="utf-8")
                    invalid = work / "invalid.json"
                    failed = subprocess.run(args + [str(invalid)], capture_output=True, text=True, env=env, timeout=20)
                    self.assertNotEqual(failed.returncode, 0)
                    self.assertFalse(invalid.exists())
                    self.assertEqual(len(fixture.read_intervals) - calls, (len(payload) + 6) // 7)
            self.assertFalse(fixture.auth_forwarded)
