#!/usr/bin/env python3
"""Validate capture provenance and refusal rules; bytes here are test-only."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "record-native-capability-capture.py"
SPEC = importlib.util.spec_from_file_location("capture", SCRIPT)
capture = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(capture)


class CaptureTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        subprocess.run(["git", "init", "-q", str(self.root)], check=True)
        subprocess.run(["git", "-C", str(self.root), "-c", "user.name=Fixture",
                        "-c", "user.email=fixture@example.invalid", "commit", "--allow-empty", "-qm", "fixture"],
                       check=True)
        source = subprocess.check_output(["git", "-C", str(self.root), "rev-parse", "HEAD"], text=True).strip()
        self.env = {"GITHUB_SHA": source, "GITHUB_RUN_ID": "123", "GITHUB_RUN_ATTEMPT": "2",
                    "PANGROVA_E2E_IMAGE_ID": "sha256:" + "e" * 64, "SECRET": "not retained"}
        self.native = self.file("libpangrova_native.so", b"unit-only-native")
        self.args = SimpleNamespace(kind="function-catalogue", platform="linux-x86_64",
                                    inventory=self.file("actual-native-catalogue.bin", b"unit-only-output"),
                                    native_library=self.native,
                                    exporter=self.file("pangrova_function_export", b"unit-only-executable"),
                                    test_report=None, runtime_manifest=None, image_provenance=None,
                                    output=self.root / "capture.json")
        self.args.exporter.chmod(0o700)

    def file(self, name, value):
        path = self.root / name
        path.write_bytes(value)
        return path

    def record(self):
        capture.capture(self.args, self.env, self.root)
        return json.loads(self.args.output.read_text())

    def worker(self):
        self.args.kind = "worker-inventory"
        self.args.exporter = None
        self.args.inventory = self.file("actual-native-capability-inventory.bin", b"unit-only-inventory")
        self.args.test_report = self.file("test.xml", (f'<testsuite name="{capture.HANDSHAKE_CLASS}" '
            f'tests="1" failures="0" errors="0" skipped="0"><testcase classname="{capture.HANDSHAKE_CLASS}" '
            f'name="{capture.HANDSHAKE_METHOD}"/></testsuite>').encode())
        self.args.runtime_manifest = self.file("runtime.sha256", b"unit-only-manifest")
        native = hashlib.sha256(self.native.read_bytes()).hexdigest()
        manifest = hashlib.sha256(self.args.runtime_manifest.read_bytes()).hexdigest()
        self.args.image_provenance = self.file("image-provenance.properties", (
            f'image.id={self.env["PANGROVA_E2E_IMAGE_ID"]}\nsource.commit={self.env["GITHUB_SHA"]}\n'
            f'classifier=linux-x86_64\nnative.sha256={native}\nbundle.sha256={"b"*64}\n'
            f'manifest.sha256={manifest}\n').encode())

    def test_exporter_records_exact_run_without_environment_values(self):
        self.args.platform = "osx-aarch64"
        doc = self.record()
        self.assertEqual(doc["sourceRevision"], self.env["GITHUB_SHA"])
        self.assertEqual(doc["inventory"]["sha256"], hashlib.sha256(self.args.inventory.read_bytes()).hexdigest())
        self.assertEqual(doc["runId"], "123")
        self.assertEqual(doc["runAttempt"], "2")
        self.assertNotIn("not retained", self.args.output.read_text())
        with self.assertRaises(FileExistsError):
            self.record()

    def test_empty_or_different_source_never_records(self):
        self.args.inventory.write_bytes(b"")
        with self.assertRaises(ValueError):
            self.record()
        self.args.inventory.write_bytes(b"unit-only-output")
        self.env["GITHUB_SHA"] = "f" * 40
        with self.assertRaises(ValueError):
            self.record()

    def test_worker_verifies_report_and_packaged_provenance(self):
        self.worker()
        doc = self.record()
        self.assertEqual(doc["testReport"]["tests"], 1)
        self.assertEqual(doc["testReport"]["skipped"], 0)
        self.assertEqual(doc["imageProvenance"]["imageId"], self.env["PANGROVA_E2E_IMAGE_ID"])

    def test_worker_refuses_skipped_wrong_or_mismatched_runtime(self):
        self.worker()
        original = self.args.test_report.read_bytes()
        for altered in [original.replace(b'skipped="0"', b'skipped="1"'),
                        original.replace(capture.HANDSHAKE_METHOD.encode(), b"anotherMethod")]:
            self.args.test_report.write_bytes(altered)
            with self.assertRaises(ValueError):
                self.record()
        self.args.test_report.write_bytes(original)
        self.native.write_bytes(b"different-native")
        with self.assertRaises(ValueError):
            self.record()
        self.assertFalse(self.args.output.exists())


if __name__ == "__main__":
    unittest.main()
