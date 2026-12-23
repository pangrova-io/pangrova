"""Source-independent synthetic negatives for the real VisA admission path."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from PIL import Image
from test_client import coordinator
from test_multimodal_corpus_example import CorpusHttpFixture


class VisASourceTest(unittest.TestCase):
    repo = Path(__file__).resolve().parents[3]
    examples = repo / "examples/python"
    corpus_script = examples / "multimodal_corpus.py"
    tls_dir = repo / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
    tls = (str(tls_dir / "localhost-cert.pem"), str(tls_dir / "localhost-key.pem"))

    def setUp(self):
        sys.path.insert(0, str(self.examples))
        self.addCleanup(sys.path.pop, 0)
        import qualify_visa as visa
        self.visa = visa
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.work = Path(self.temp.name)
        self.root = self.work / "original"
        self.normal = visa.NORMAL
        self.defect = visa.DEFECT
        self.mask = "candle/Data/Masks/Anomaly/048.png"
        self.split = (
            "object,split,label,image,mask\n"
            f"candle,train,normal,{self.normal},\n"
            f"candle,test,anomaly,{self.defect},{self.mask}\n").encode()
        self.split_blob = visa.git_blob(self.split)
        for name in (self.normal, self.defect, self.mask):
            (self.root / name).parent.mkdir(parents=True, exist_ok=True)
        with Image.new("RGB", (8, 6), (40, 90, 150)) as image:
            image.save(self.root / self.normal, "JPEG")
        with Image.new("RGB", (8, 6), (180, 80, 30)) as image:
            image.save(self.root / self.defect, "JPEG")
        with Image.new("L", (8, 6)) as mask:
            mask.putpixel((1, 2), 1)
            mask.putpixel((2, 2), 7)
            mask.save(self.root / self.mask, "PNG")
        self.seal()
        self.split_file = self.work / "official.csv"
        self.split_file.write_bytes(self.split)

    def seal(self):
        visa = self.visa
        paths = (self.normal, self.defect, self.mask)
        self.capture = {
            "archive_url": visa.SOURCE, "archive_release": visa.RELEASE,
            "archive_etag": '"' + "0" * 32 + '"', "archive_size": 1_000_000,
            "archive_version_id": None, "license": visa.LICENSE,
            "member_sha256": {name: hashlib.sha256((self.root / name).read_bytes()).hexdigest() for name in paths},
        }
        self.capture_file = self.work / "captured.json"
        self.capture_file.write_text(json.dumps(self.capture), encoding="utf-8")

    def qualify(self):
        return self.visa.qualify(self.root, self.split, self.capture,
                                 self.normal, self.defect, expected_blob=self.split_blob)

    def test_pinned_production_split_rejects_synthetic_manifest(self):
        with self.assertRaisesRegex(ValueError, "pinned revision"):
            self.visa.qualify(self.root, self.split, self.capture, self.normal, self.defect)
        result = self.qualify()
        self.assertEqual(result["qualification"], "local_semantics_not_source_acquisition_or_production")
        self.assertEqual(result["defect_geometry"]["mask_pixels"], 2)
        self.assertEqual(result["defect_geometry"]["size"], [8, 6])

    def test_cross_split_duplicate_and_wrong_mask_fail(self):
        swapped = self.split.replace(self.mask.encode(), b"candle/Data/Masks/Anomaly/049.png")
        with self.assertRaisesRegex(ValueError, "mismatches"):
            self.visa.parse_split(swapped, self.normal, self.defect, expected_blob=self.visa.git_blob(swapped))
        duplicate = self.split + self.split.splitlines(keepends=True)[1]
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            self.visa.parse_split(duplicate, self.normal, self.defect, expected_blob=self.visa.git_blob(duplicate))
        leaked = self.split.replace(b"candle,test,anomaly", b"candle,train,anomaly")
        with self.assertRaisesRegex(ValueError, "leaks"):
            self.visa.parse_split(leaked, self.normal, self.defect, expected_blob=self.visa.git_blob(leaked))

    def test_source_byte_and_license_check(self):
        self.capture["license"] = "unverified"
        with self.assertRaisesRegex(ValueError, "capture metadata"):
            self.qualify()
        self.seal()
        with (self.root / self.normal).open("ab") as changed:
            changed.write(b"changed")
        with self.assertRaisesRegex(ValueError, "Byte identity"):
            self.qualify()

    def test_empty_and_wrong_size_mask_fail_when_bytes_match(self):
        with Image.new("L", (8, 6)) as mask:
            mask.save(self.root / self.mask, "PNG")
        self.seal()
        with self.assertRaisesRegex(ValueError, "empty"):
            self.qualify()
        with Image.new("L", (7, 6), 1) as mask:
            mask.save(self.root / self.mask, "PNG")
        self.seal()
        with self.assertRaisesRegex(ValueError, "shapes"):
            self.qualify()

    def test_decoded_duplicate_is_not_allowed_even_with_distinct_encoded_bytes(self):
        (self.root / self.defect).write_bytes((self.root / self.normal).read_bytes() + b"ignored tail")
        self.seal()
        with self.assertRaisesRegex(ValueError, "decoded content"):
            self.qualify()

    def test_selected_synthetic_fixture_two_independent_tls_file_restores(self):
        target, report, manifest = self.work / "input", self.work / "report.json", self.work / "manifest.json"
        self.visa.prepare(self.root, self.split_file, self.capture_file, target, report, manifest,
                          self.normal, self.defect, expected_blob=self.split_blob)
        storage = self.work / "objects"
        storage.mkdir()
        fixture = CorpusHttpFixture(storage)
        with fixture.worker(self.tls) as worker:
            with coordinator(fixture.coordinator(worker), self.tls) as endpoint:
                env = dict(os.environ, PANGROVA_URL=endpoint, PANGROVA_TOKEN="test-only",
                           PANGROVA_FILE_CA=self.tls[0], PANGROVA_REST_CA=self.tls[0])
                connection = ["--catalog", "lake", "--schema", "media", "--stage", "landing",
                              "--prefix", "visa-fixture", "--worker-origin", worker,
                              "--report", self.work / "file-report.json"]
                self.invoke([self.corpus_script, *connection, "--source-dir", target,
                             "--manifest", manifest, "--receipt-dir", self.work / "receipts"], env)
                for name in ("first-restore", "second-restore"):
                    restored = self.work / name
                    self.invoke([self.corpus_script, *connection, "--restore-to", restored], env)
                    # Fixture-only pinned split override, not a production CLI bypass.
                    run = self.invoke(["-c",
                                       "import sys;from pathlib import Path;sys.path.insert(0,sys.argv[1]);"
                                       "import qualify_visa as v;v.verify(Path(sys.argv[2]),Path(sys.argv[3]),expected_blob=sys.argv[4])",
                                       self.examples, restored, report, self.split_blob], env)
                    self.assertEqual(run.returncode, 0)
                    for entry in json.loads(manifest.read_text()):
                        path = entry["path"]
                        self.assertEqual((restored / path).read_bytes(), (target / path).read_bytes())
                # A metadata-format-preserving rewrite of a frozen capture must fail.
                restored_capture = self.work / "second-restore" / "source-capture.json"
                restored_capture.write_bytes(restored_capture.read_bytes() + b"\n")
                with self.assertRaisesRegex(ValueError, "semantic evidence changed"):
                    self.visa.verify(self.work / "second-restore", report, expected_blob=self.split_blob)

    def invoke(self, args, env):
        result = subprocess.run([sys.executable, *map(str, args)], env=env,
                                capture_output=True, text=True, timeout=45)
        self.assertEqual(result.returncode, 0, (result.stdout, result.stderr))
        return result


if __name__ == "__main__":
    unittest.main()
