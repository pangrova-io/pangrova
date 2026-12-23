"""Local process interruption and exact FILE replay; not production failover qualification."""
import hashlib
import json
import multiprocessing
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from pangrova.files import FileLocation, FileVersion
from test_client import coordinator
import test_client
from test_seekable_file import SparseRangeFixture


LOCATION = FileLocation("stages", "lake", "media", "landing", "recording.bin")


def fixture_process(path, tls, mode, events, finish):
    """Start the actual TLS HTTP fixture in a separate OS process."""
    fixture = SparseRangeFixture(path, LOCATION)
    if mode == "replacement-negative":
        fixture.version = "replacement-version"

    if mode == "interrupt":
        def before_range(start, stop):
            if len(fixture.ranges) == 2:
                # The sequential client completed its first range before this
                # second request. Wait for the test to terminate the daemon.
                events.put(("interrupted-range", start, stop, fixture.bytes_served))
                finish.wait(30)
        fixture.before_range = before_range

    with fixture.worker(tls) as worker, coordinator(fixture.coordinator(worker), tls) as endpoint:
        events.put(("ready", worker, endpoint))
        if not finish.wait(45):
            raise RuntimeError("Fixture recovery controller did not finish")
        events.put(("observed", list(fixture.ranges), fixture.bytes_served, fixture.rejected))


class MultimodalFileCampaignRecoveryTest(unittest.TestCase):
    def start_fixture(self, path, tls, mode):
        context = multiprocessing.get_context("spawn")
        events, finish = context.Queue(), context.Event()
        process = context.Process(target=fixture_process, args=(path, tls, mode, events, finish))
        process.start()

        def cleanup():
            if process.is_alive():
                process.terminate()
            process.join(5)
            events.close()

        self.addCleanup(cleanup)
        ready = events.get(timeout=20)
        self.assertEqual(ready[0], "ready")
        return process, events, finish, ready[1], ready[2]

    def test_interrupted_current_version_reopens_without_accepting_partial_or_replacement(self):
        root = Path(test_client.__file__).resolve().parents[3]
        tls_dir = root / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
        tls = (str(tls_dir / "localhost-cert.pem"), str(tls_dir / "localhost-key.pem"))
        scripts = Path(__file__).resolve().parents[1] / "acceptance"
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            stored = work / "recording"
            payload = b"original-durable-media:" * 1024
            stored.write_bytes(payload)
            version = FileVersion(LOCATION, "file-backed-version", len(payload), '"file-backed-etag"')
            manifest = work / "manifest.json"
            manifest.write_text(json.dumps([{"id": "original", "file": version.to_dict(),
                "start": 0, "stop": len(payload), "sha256": hashlib.sha256(payload).hexdigest()}]))
            window = 1024

            def client_args(worker, endpoint, output):
                env = dict(os.environ, PANGROVA_URL=endpoint, PANGROVA_TOKEN="test-only",
                           PANGROVA_FILE_CA=tls[0], PANGROVA_REST_CA=tls[0])
                args = [sys.executable, str(scripts / "multimodal_file_read_benchmark.py"),
                        "--manifest", str(manifest), "--worker-origin", worker, "--window-bytes", str(window),
                        "--cache-observation", "initial", "--build-reference", "a" * 40, "--report", str(output)]
                return args, env

            process, events, _, worker, endpoint = self.start_fixture(stored, tls, "interrupt")
            interrupted = work / "interrupted.json"
            args, env = client_args(worker, endpoint, interrupted)
            failed = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)
            def cleanup_client():
                if failed.poll() is None:
                    failed.kill()
                    failed.communicate(timeout=5)
            self.addCleanup(cleanup_client)
            detail = events.get(timeout=20)
            self.assertEqual(detail, ("interrupted-range", window, window * 2, window))
            process.terminate()
            process.join(5)
            self.assertFalse(process.is_alive())
            out, err = failed.communicate(timeout=20)
            self.assertNotEqual(failed.returncode, 0, (out, err))
            self.assertFalse(interrupted.exists())

            # A separately restarted fixture serving a different current version
            # cannot stand in for the original immutable manifest.
            _, events, finish, worker, endpoint = self.start_fixture(stored, tls, "replacement-negative")
            replacement = work / "replacement.json"
            args, env = client_args(worker, endpoint, replacement)
            rejected = subprocess.run(args, capture_output=True, text=True, env=env, timeout=20)
            self.assertNotEqual(rejected.returncode, 0)
            self.assertFalse(replacement.exists())
            finish.set()
            observed = events.get(timeout=10)
            self.assertEqual(observed[:3], ("observed", [], 0))

            # Same unchanged original physical fixture object and version,
            # fresh daemon process, coordinator, grants and benchmark process.
            _, events, finish, worker, endpoint = self.start_fixture(stored, tls, "recovery")
            recovered = work / "recovered.json"
            args, env = client_args(worker, endpoint, recovered)
            good = subprocess.run(args, capture_output=True, text=True, env=env, timeout=20)
            self.assertEqual(good.returncode, 0, (good.stdout, good.stderr))
            finish.set()
            observed = events.get(timeout=10)
            self.assertEqual(observed[:3], ("observed", [
                (start, min(start + window, len(payload))) for start in range(0, len(payload), window)], len(payload)))

            index = work / "index.jsonl"
            entry = {"manifest": manifest.name, "report": recovered.name}
            index.write_text(json.dumps(entry) + "\n", encoding="utf-8")
            campaign = work / "campaign.json"
            campaign_args = [sys.executable, str(scripts / "multimodal_file_campaign.py"),
                             "--index", str(index), "--tier", "initial", "--build-reference", "a" * 40,
                             "--cache-observation", "initial", "--report"]
            result = subprocess.run(campaign_args + [str(campaign)], capture_output=True, text=True, timeout=20)
            self.assertEqual(result.returncode, 0, (result.stdout, result.stderr))
            report = json.loads(campaign.read_text())
            self.assertEqual(report["status"], "observed-file-evidence-only")
            self.assertEqual(report["distinct_sample_ids"], 1)
            self.assertEqual(report["fully_covered_logical_bytes"], len(payload))
            self.assertEqual(report["observed_reader_processes"], 1)
            for invalid in (entry | {"report": interrupted.name}, entry | {"report": replacement.name}):
                index.write_text(json.dumps(invalid) + "\n", encoding="utf-8")
                absent = work / "must-not-exist.json"
                bad = subprocess.run(campaign_args + [str(absent)], capture_output=True, text=True, timeout=20)
                self.assertNotEqual(bad.returncode, 0)
                self.assertFalse(absent.exists())
            index.write_text((json.dumps(entry) + "\n") * 2, encoding="utf-8")
            duplicate = subprocess.run(campaign_args + [str(absent)], capture_output=True, text=True, timeout=20)
            self.assertNotEqual(duplicate.returncode, 0)
            self.assertIn("Duplicate sample ID or replayed process receipt", duplicate.stderr)
            self.assertFalse(absent.exists())
