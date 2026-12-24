"""Strict source-format boundary tests; generated CT-shaped phantom only."""
from pathlib import Path
import hashlib
import io
import json
import os
import struct
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from pydicom.dataset import FileDataset, FileMetaDataset, Dataset
from pydicom.uid import CTImageStorage, ExplicitVRLittleEndian
from test_client import coordinator
from test_multimodal_corpus_example import CorpusHttpFixture


class DicomPhantomSourceTest(unittest.TestCase):
    repo = Path(__file__).resolve().parents[3]
    examples = repo / "examples/python"
    corpus_script = examples / "multimodal_corpus.py"
    tls_dir = repo / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
    tls = (str(tls_dir / "localhost-cert.pem"), str(tls_dir / "localhost-key.pem"))

    def setUp(self):
        sys.path.insert(0, str(self.examples))
        self.addCleanup(sys.path.pop, 0)
        import qualify_dicom_phantom as phantom
        self.phantom = phantom
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.work = Path(self.temp.name)

    def fixture(self):
        meta = FileMetaDataset()
        meta.TransferSyntaxUID = ExplicitVRLittleEndian
        meta.MediaStorageSOPClassUID = CTImageStorage
        meta.MediaStorageSOPInstanceUID = "2.25.1001"
        meta.ImplementationClassUID = "2.25.1002"
        meta.ImplementationVersionName = "PYDICOM301"
        ds = FileDataset(None, {}, file_meta=meta, preamble=b"\0"*128)
        ds.SOPClassUID = CTImageStorage
        ds.SOPInstanceUID = meta.MediaStorageSOPInstanceUID
        ds.StudyInstanceUID = "2.25.1003"
        ds.SeriesInstanceUID = "2.25.1004"
        ds.FrameOfReferenceUID = "2.25.1005"
        for name in ("PatientName", "PatientID", "PatientBirthDate", "PatientSex", "StudyDate",
                     "StudyTime", "AccessionNumber", "ReferringPhysicianName", "StudyID",
                     "PositionReferenceIndicator"):
            setattr(ds, name, "")
        ds.Modality = "CT"
        ds.ImageType = ["ORIGINAL", "PRIMARY", "AXIAL"]
        ds.PatientIdentityRemoved = "YES"
        ds.DeidentificationMethod = "Basic Application Confidentiality Profile"
        ds.BurnedInAnnotation = "NO"
        ds.RecognizableVisualFeatures = "NO"
        ds.Manufacturer = ""
        ds.SeriesNumber, ds.InstanceNumber = 1, 1
        ds.SamplesPerPixel = 1
        ds.PhotometricInterpretation = "MONOCHROME2"
        ds.Rows, ds.Columns = 2, 3
        ds.BitsAllocated, ds.BitsStored = 16, 12
        ds.HighBit, ds.PixelRepresentation = 11, 1
        ds.PixelSpacing = [0.5, 0.5]
        ds.ImagePositionPatient = [0, 0, 0]
        ds.ImageOrientationPatient = [1, 0, 0, 0, 1, 0]
        ds.SliceThickness = 1
        ds.RescaleSlope = 1
        ds.RescaleIntercept = -1024
        ds.RescaleType = "HU"
        ds.PixelData = struct.pack("<6H", 0, 1, 2047, 2048, 4095, 0)
        return ds

    def capture(self, ds, *, original_override=None, review_outcome="no-personal-data-confirmed"):
        stream = io.BytesIO()
        ds.save_as(stream, enforce_file_format=True)
        data = stream.getvalue() if original_override is None else original_override
        source_sha = hashlib.sha256(data).hexdigest()
        # These are synthetic proof-boundary receipts, not genuine publisher or privacy evidence.
        review = json.dumps({"source_sha256": source_sha,
                             "pixels_sha256": hashlib.sha256(ds.PixelData).hexdigest(),
                             "outcome": review_outcome, "nonhuman_only": True,
                             "method": "independent-visual-review"}).encode()
        capture = {"publisher_url": "https://example.invalid/fixture",
                   "object_url": "https://example.invalid/fixture/original.dcm",
                   "nonhuman_evidence_url": "https://example.invalid/fixed/nonhuman",
                   "deidentification_evidence_url": "https://example.invalid/fixed/identity-review",
                   "source_version": "fixture-v1", "license_url": "https://creativecommons.org/licenses/by/4.0/",
                   "original_sha256": source_sha, "review_sha256": hashlib.sha256(review).hexdigest()}
        return data, capture, review

    def test_original_zero_length_type2_ct_and_signed_pixel_decoder(self):
        data, capture, review = self.capture(self.fixture())
        result = self.phantom.qualify(data, capture, review)
        self.assertEqual(result["rows"], 2)
        self.assertEqual(result["columns"], 3)
        self.assertEqual(result["pixel_representation"], 1)
        self.assertEqual(result["decoded_int32_sha256"], hashlib.sha256(
            struct.pack("<6i", 0, 1, 2047, -2048, -1, 0)).hexdigest())
        self.assertNotIn("2.25.1005", json.dumps(result))

    def test_nonempty_identity_dummy_even_before_value_decode(self):
        ds = self.fixture()
        ds.PatientName = "SYNTHETIC-DUMMY"
        data, capture, review = self.capture(ds)
        with patch.object(self.phantom.pydicom, "dcmread", side_effect=AssertionError("must not decode")):
            with self.assertRaisesRegex(ValueError, "zero-length"):
                self.phantom.qualify(data, capture, review)

    def test_private_sequence_overlay_and_unknown_rejected_before_decode(self):
        cases = [(0x00110010, "LO", "SYNTHETIC"), (0x00081120, "SQ", [Dataset()]),
                 (0x60000010, "US", 2), (0x00101010, "AS", "000Y")]
        for tag, vr, value in cases:
            ds = self.fixture()
            ds.add_new(tag, vr, value)
            data, capture, review = self.capture(ds)
            with self.subTest(tag=tag), patch.object(self.phantom.pydicom, "dcmread",
                                                       side_effect=AssertionError("must not decode")):
                with self.assertRaises(ValueError):
                    self.phantom.qualify(data, capture, review)

    def test_hidden_high_bit_overlay_even_with_unchanged_decoded_value_rejected(self):
        ds = self.fixture()
        ds.PixelData = struct.pack("<6H", 0x8000, 1, 2047, 2048, 4095, 0)
        with self.assertRaisesRegex(ValueError, "embedded overlay"):
            self.phantom.qualify(*self.capture(ds))

    def test_technical_text_cannot_smuggle_identifier_before_decode(self):
        ds = self.fixture()
        ds.ConvolutionKernel = "SYNTHETIC-ID"
        data, capture, review = self.capture(ds)
        with patch.object(self.phantom.pydicom, "dcmread", side_effect=AssertionError("must not decode")):
            with self.assertRaisesRegex(ValueError, "technical text"):
                self.phantom.qualify(data, capture, review)

    def test_burned_in_unknown_and_missing_independent_review_rejected(self):
        ds = self.fixture()
        ds.BurnedInAnnotation = "YES"
        with self.assertRaisesRegex(ValueError, "privacy"):
            self.phantom.qualify(*self.capture(ds))
        ds = self.fixture()
        bad = self.capture(ds, review_outcome="unverified")
        with self.assertRaisesRegex(ValueError, "independent"):
            self.phantom.qualify(*bad)

    def test_bad_geometry_missing_type2_and_nonzero_preamble_fail(self):
        ds = self.fixture()
        ds.ImageOrientationPatient = [1, 0, 0, 1, 0, 0]
        with self.assertRaisesRegex(ValueError, "orthonormal"):
            self.phantom.qualify(*self.capture(ds))
        ds = self.fixture()
        del ds.PatientID
        with self.assertRaisesRegex(ValueError, "Type 2"):
            self.phantom.qualify(*self.capture(ds))
        ds = self.fixture()
        data, _, _ = self.capture(ds)
        with self.assertRaisesRegex(ValueError, "preamble"):
            self.phantom.qualify(*self.capture(ds, original_override=b"X"+data[1:]))

    def test_source_digest_and_review_pixel_digest_not_self_admitted(self):
        data, capture, review = self.capture(self.fixture())
        capture["original_sha256"] = "0"*64
        with self.assertRaisesRegex(ValueError, "admitted"):
            self.phantom.qualify(data, capture, review)
        data, capture, review = self.capture(self.fixture())
        review_dict = json.loads(review)
        review_dict["pixels_sha256"] = "0"*64
        review = json.dumps(review_dict).encode()
        capture["review_sha256"] = hashlib.sha256(review).hexdigest()
        with self.assertRaisesRegex(ValueError, "pixel digest"):
            self.phantom.qualify(data, capture, review)

    def test_original_fixture_bytes_two_tls_independent_restores(self):
        data, capture, review = self.capture(self.fixture())
        source, provenance, reviewed = self.work/"source.dcm", self.work/"capture.json", self.work/"review.json"
        source.write_bytes(data)
        provenance.write_text(json.dumps(capture), encoding="utf-8")
        reviewed.write_bytes(review)
        target, expected, manifest = self.work/"input", self.work/"expected.json", self.work/"manifest.json"
        self.phantom.prepare(source, provenance, reviewed, target, expected, manifest)
        storage = self.work/"objects"; storage.mkdir()
        fixture = CorpusHttpFixture(storage)
        with fixture.worker(self.tls) as worker:
            with coordinator(fixture.coordinator(worker), self.tls) as endpoint:
                env = dict(os.environ, PANGROVA_URL=endpoint, PANGROVA_TOKEN="test-only",
                           PANGROVA_FILE_CA=self.tls[0], PANGROVA_REST_CA=self.tls[0])
                common = ["--catalog", "lake", "--schema", "media", "--stage", "landing",
                          "--prefix", "phantom-fixture", "--worker-origin", worker,
                          "--report", self.work/"file-report.json"]
                self.invoke([self.corpus_script, *common, "--source-dir", target,
                             "--manifest", manifest, "--receipt-dir", self.work/"receipts"], env)
                for name in ("first-restore", "second-restore"):
                    restored = self.work/name
                    self.invoke([self.corpus_script, *common, "--restore-to", restored], env)
                    result = self.invoke([self.examples/"qualify_dicom_phantom.py", "verify",
                                          "--directory", restored, "--expected-report", expected], env)
                    self.assertEqual(json.loads(result.stdout)["source_sha256"], hashlib.sha256(data).hexdigest())
                    self.assertEqual((restored/"original.dcm").read_bytes(), data)

    def invoke(self, args, env):
        result = subprocess.run([sys.executable, *map(str, args)], env=env,
                                capture_output=True, text=True, timeout=45)
        self.assertEqual(result.returncode, 0, (result.stdout, result.stderr))
        return result


if __name__ == "__main__":
    unittest.main()
