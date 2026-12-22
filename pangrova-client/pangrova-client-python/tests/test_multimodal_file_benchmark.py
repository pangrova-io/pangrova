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
                    self.verify_equal_cohort(args, report, work, manifest, script, env)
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

    def verify_equal_cohort(self, args, initial, work, manifest, script, env):
        measured = work / "repeated.json"
        repeated_args = ["repeated" if value == "initial" else value for value in args]
        repeated = subprocess.run(repeated_args + [str(measured)], capture_output=True, text=True, env=env, timeout=20)
        self.assertEqual(repeated.returncode, 0, (repeated.stdout, repeated.stderr))
        compare_script = script.with_name("compare_multimodal_file_benchmarks.py")
        params = [sys.executable, str(compare_script), "--manifest", str(manifest), "--initial", str(initial),
                  "--repeated", str(measured), "--initial-p99-ns", str(10**11), "--repeated-p99-ns", str(10**11),
                  "--report"]
        output = work / "comparison.json"
        actual = subprocess.run(params + [str(output)], capture_output=True, text=True, env=env, timeout=20)
        self.assertEqual(actual.returncode, 0, (actual.stdout, actual.stderr))
        result = json.loads(output.read_text())
        self.assertEqual(result["status"], "passed-observed-file-cohort")
        self.assertEqual(result["initial"]["verified_bytes"], result["repeated"]["verified_bytes"])
        self.assertIn("continuous soak, fault recovery, rollback or production acceptance", result["not_proved"])
        original = json.loads(measured.read_text())
        changes = (
            {"build_reference": "b" * 40},
            {"parallelism": 2},
            {"samples": [original["samples"][0] | {"id": "substitute"}]},
            {"verified_bytes": original["verified_bytes"] + 1},
        )
        absent = work / "must-not-exist.json"
        for change in changes:
            measured.write_text(json.dumps(original | change), encoding="utf-8")
            bad = subprocess.run(params + [str(absent)], capture_output=True, text=True, env=env, timeout=20)
            self.assertNotEqual(bad.returncode, 0)
            self.assertFalse(absent.exists())
        measured.write_text(json.dumps(original)[:-1] + ', "elapsed_ns":1}', encoding="utf-8")
        ambiguous = subprocess.run(params + [str(absent)], capture_output=True, text=True, env=env, timeout=20)
        self.assertNotEqual(ambiguous.returncode, 0)
        self.assertIn("Ambiguous duplicate FILE benchmark field", ambiguous.stderr)
        self.assertFalse(absent.exists())
        measured.write_text(json.dumps(original), encoding="utf-8")
        below = params.copy()
        below[below.index("--repeated-p99-ns") + 1] = "1"
        bad = subprocess.run(below + [str(absent)], capture_output=True, text=True, env=env, timeout=20)
        self.assertNotEqual(bad.returncode, 0)
        self.assertIn("predeclared workload threshold", bad.stderr)
        self.assertFalse(absent.exists())
