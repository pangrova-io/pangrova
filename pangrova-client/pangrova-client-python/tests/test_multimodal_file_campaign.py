"""Exercise sharded campaign receipts from independent installed FILE clients."""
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
import test_client
from test_multimodal_corpus_example import CorpusHttpFixture


class MultimodalFileCampaignTest(unittest.TestCase):
    def test_real_processes_and_overlap_do_not_inflate_storage(self):
        root = Path(test_client.__file__).resolve().parents[3]
        tls_dir = root / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
        tls = (str(tls_dir / "localhost-cert.pem"), str(tls_dir / "localhost-key.pem"))
        scripts = Path(__file__).resolve().parents[1] / "acceptance"
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            stored = work / "source"
            payload = b"verified-original-object-v1"
            stored.write_bytes(payload)
            fixture = CorpusHttpFixture(work)
            fixture.register_current("sample.bin", stored, "fixture-etag")
            meta = fixture.objects["sample.bin"]["metadata"]
            location = FileLocation("stages", "lake", "media", "landing", "sample.bin")
            version = FileVersion(location, meta["providerVersion"], meta["size"], meta["etag"])
            requests = [
                {"id": name, "file": version.to_dict(), "start": start, "stop": stop,
                 "sha256": hashlib.sha256(payload[start:stop]).hexdigest()}
                for name, start, stop in (("first", 0, 15), ("second", 10, len(payload)))]
            index = work / "index.jsonl"
            entries = [{"manifest": f"manifest-{i}.json", "report": f"report-{i}.json"} for i in range(2)]
            index.write_text("".join(json.dumps(entry) + "\n" for entry in entries), encoding="utf-8")
            for request, entry in zip(requests, entries):
                (work / entry["manifest"]).write_text(json.dumps([request]), encoding="utf-8")
            with fixture.worker(tls) as worker, coordinator(fixture.coordinator(worker), tls) as endpoint:
                env = dict(os.environ, PANGROVA_URL=endpoint, PANGROVA_TOKEN="test-only",
                           PANGROVA_FILE_CA=tls[0], PANGROVA_REST_CA=tls[0])
                processes = [subprocess.Popen([
                    sys.executable, str(scripts / "multimodal_file_read_benchmark.py"),
                    "--worker-origin", worker, "--cache-observation", "initial", "--window-bytes", "4",
                    "--build-reference", "a" * 40, "--manifest", str(work / entry["manifest"]),
                    "--report", str(work / entry["report"])],
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env, text=True)
                    for entry in entries]
                for process in processes:
                    stdout, stderr = process.communicate(timeout=20)
                    self.assertEqual(process.returncode, 0, (stdout, stderr))
            args = [sys.executable, str(scripts / "multimodal_file_campaign.py"),
                    "--index", str(index), "--tier", "initial", "--build-reference", "a" * 40,
                    "--cache-observation", "initial", "--report"]
            output = work / "campaign.json"
            actual = subprocess.run(args + [str(output)], capture_output=True, text=True, timeout=20)
            self.assertEqual(actual.returncode, 0, (actual.stdout, actual.stderr))
            result = json.loads(output.read_text())
            self.assertEqual(result["status"], "observed-file-evidence-only")
            self.assertEqual(result["observed_reader_processes"], 2)
            self.assertEqual(result["observed_host_fingerprints"], 1)
            self.assertEqual(result["maximum_wall_clock_overlap"], 2)
            self.assertIn(hashlib.sha256(output.read_bytes()).hexdigest(), actual.stdout)
            self.assertEqual(result["distinct_sample_ids"], 2)
            self.assertEqual(result["fully_covered_logical_bytes"], len(payload))
            self.assertEqual(result["distinct_covered_logical_bytes"], len(payload))
            self.assertEqual(result["total_verified_read_bytes"], len(payload) + 5)
            self.assertEqual(result["logical_object_versions"], 1)
            self.assertRegex(result["ordered_input_sha256"], "^[0-9a-f]{64}$")
            self.assertIn("24h/72h soak, 7-day shadow, upgrade rollback or production acceptance",
                          result["not_proved"])
            report = work / entries[1]["report"]
            original = json.loads(report.read_text())
            absent = work / "must-not-exist.json"
            for change in ({"build_reference": "b" * 40},
                           {"verified_bytes": original["verified_bytes"] + 1},
                           {"process_observation": None}):
                report.write_text(json.dumps(original | change), encoding="utf-8")
                bad = subprocess.run(args + [str(absent)], capture_output=True, text=True, timeout=20)
                self.assertNotEqual(bad.returncode, 0)
                self.assertFalse(absent.exists())
            report.write_text(json.dumps(original), encoding="utf-8")
            index.write_text(json.dumps(entries[0]) + "\n", encoding="utf-8")
            partial = work / "partial.json"
            actual = subprocess.run(args + [str(partial)], capture_output=True, text=True, timeout=20)
            self.assertEqual(actual.returncode, 0, (actual.stdout, actual.stderr))
            result = json.loads(partial.read_text())
            self.assertEqual(result["fully_covered_logical_bytes"], 0)
            self.assertEqual(result["distinct_covered_logical_bytes"], 15)
            index.write_text((json.dumps(entries[0]) + "\n") * 2, encoding="utf-8")
            bad = subprocess.run(args + [str(absent)], capture_output=True, text=True, timeout=20)
            self.assertNotEqual(bad.returncode, 0)
            self.assertIn("Duplicate sample ID or replayed process receipt", bad.stderr)
            self.assertFalse(absent.exists())
            self.assertFalse(fixture.auth_forwarded)
