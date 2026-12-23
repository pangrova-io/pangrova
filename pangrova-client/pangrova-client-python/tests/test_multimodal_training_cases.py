"""Run the documented case CLI through public authenticated FILE upload and replay."""

import hashlib
import importlib.util
import json
import os
import shutil
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from unittest.mock import patch

from test_client import coordinator
from test_multimodal_corpus_example import CorpusHttpFixture


class MultimodalTrainingCaseTest(unittest.TestCase):
    repo = Path(__file__).resolve().parents[3]
    examples = repo / "examples/python"
    tls_dir = repo / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
    tls = (str(tls_dir / "localhost-cert.pem"), str(tls_dir / "localhost-key.pem"))

    def invoke(self, script, args, *, env=None, expect_success=True):
        run = subprocess.run([sys.executable, str(self.examples / script), *map(str, args)],
                             env=env, capture_output=True, text=True, timeout=45)
        if expect_success:
            self.assertEqual(run.returncode, 0, (run.stdout, run.stderr))
        else:
            self.assertNotEqual(run.returncode, 0, (run.stdout, run.stderr))
        return run

    def roundtrip(self, case, expected):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            source, manifest = work / "input", work / "manifest.json"
            self.invoke("multimodal_training_cases.py",
                        ["prepare", case, "--directory", source, "--manifest", manifest])
            storage = work / "objects"
            storage.mkdir()
            fixture = CorpusHttpFixture(storage)
            with fixture.worker(self.tls) as worker:
                coord = fixture.coordinator(worker)
                with coordinator(coord, self.tls) as endpoint:
                    env = dict(os.environ, PANGROVA_URL=endpoint, PANGROVA_TOKEN="test-only",
                               PANGROVA_FILE_CA=self.tls[0], PANGROVA_REST_CA=self.tls[0])
                    connection = ["--catalog", "lake", "--schema", "media", "--stage", "landing",
                                  "--prefix", case, "--worker-origin", worker, "--report", work / "report.json"]
                    self.invoke("multimodal_corpus.py", connection + [
                        "--source-dir", source, "--manifest", manifest, "--receipt-dir", work / "receipts"],
                        env=env)
                    for name in ("restored", "after-restart"):
                        restored = work / name
                        self.invoke("multimodal_corpus.py", connection + ["--restore-to", restored], env=env)
                        verified = self.invoke("multimodal_training_cases.py",
                                               ["verify", case, "--directory", restored])
                        self.assertEqual(json.loads(verified.stdout), expected)
                        for item in json.loads(manifest.read_text()):
                            relative = item["path"]
                            self.assertEqual((restored / relative).read_bytes(),
                                             (source / relative).read_bytes())
            self.assertFalse(fixture.auth_forwarded)

    def test_ocr_hash_is_streamed_on_python_without_file_digest(self):
        spec = importlib.util.spec_from_file_location(
            "multimodal_document_video", self.examples / "multimodal_document_video.py")
        media = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(media)
        with tempfile.TemporaryDirectory() as temporary, patch.object(
                hashlib, "file_digest", side_effect=AttributeError("Python 3.10"), create=True):
            source = Path(temporary) / "rendered-page.png"
            for payload in (b"", bytes(range(256)) * 8193):
                source.write_bytes(payload)
                self.assertEqual(media._digest(source), hashlib.sha256(payload).hexdigest())

    def test_text_source_and_dialogue(self):
        self.roundtrip("text", {"pretraining_documents": 2, "supervised_dialogues": 1})

    def test_pinned_iceberg_manual_case_refuses_a_different_source(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            originals = directory / "originals"
            originals.mkdir()
            (originals / "maintenance.md").write_bytes(b"x" * 16_078)
            result = self.invoke("multimodal_iceberg_manuals.py",
                                 ["prepare", "--source", originals, "--directory", directory / "input",
                                  "--manifest", directory / "files.json"], expect_success=False)
            self.assertIn("pinned Apache Iceberg document", result.stderr)
            self.assertFalse((directory / "input").exists())
            self.assertFalse((directory / "files.json").exists())

    @unittest.skipUnless(importlib.util.find_spec("PIL"), "external image case requires Pillow")
    def test_contrastive_image_and_visual_dialogue(self):
        self.roundtrip("image-text", {"contrastive_pairs": 1, "visual_dialogues": 1})

    def test_pcm_sample_and_interval(self):
        self.roundtrip("audio", {"utterances": 1, "pcm_frames": 16000, "fixture": "synthetic-tone-not-asr"})

    def test_pinned_librispeech_case_rejects_other_data_before_creating_outputs(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            source = directory / "mislabeled.flac"
            source.write_bytes(b"fLaC" + bytes(120_037))
            for candidate in (source, directory / "alias.flac"):
                if candidate != source:
                    candidate.symlink_to(source)
                result = self.invoke("multimodal_librispeech.py",
                                     ["prepare", "--source", candidate, "--directory", directory / "input",
                                      "--manifest", directory / "manifest.json"], expect_success=False)
                self.assertIn("LibriSpeech", result.stderr)
                self.assertFalse((directory / "input").exists())
                self.assertFalse((directory / "manifest.json").exists())

    @unittest.skipUnless(importlib.util.find_spec("PIL") and shutil.which("tesseract") and shutil.which("pdftoppm"),
                         "external OCR case needs Pillow, Tesseract and Poppler")
    def test_ocr_citation_reopens_exact_raster(self):
        self.roundtrip("ocr", {"pdf_pages": 1, "ocr_chunks": 1, "citation": "policy-p1"})

    @unittest.skipUnless(shutil.which("ffmpeg"), "external video case requires FFmpeg")
    def test_video_reopens_exact_half_open_frame_window(self):
        self.roundtrip("video", {"source_frames": 40, "clip_frames": 20, "clip_id": "motion-01"})

    def test_source_pinned_hubble_pair_refuses_same_size_substitute(self):
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root)
            substitute = directory / "hubble_deep_field.jpg"
            substitute.write_bytes(b"\xff\xd8" + b"0" * (527_940 - 2))
            result = self.invoke("multimodal_hubble_pair.py",
                                 ["prepare", "--source", substitute, "--directory", directory / "prepared",
                                  "--manifest", directory / "files.json"], expect_success=False)
            self.assertIn("Expected exactly the pinned scikit-image Hubble JPEG", result.stderr)
            self.assertFalse((directory / "prepared").exists())

    def test_published_scan_refuses_lookalike_without_invoking_external_ocr(self):
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root)
            substitute = directory / "c03-29.pdf"
            substitute.write_bytes(b"%PDF-" + b"0" * (167_938 - 5))
            result = self.invoke("multimodal_published_scan.py",
                                 ["prepare", "--source", substitute, "--directory", directory / "prepared",
                                  "--manifest", directory / "files.json"], expect_success=False)
            self.assertIn("Expected the exact published OCRmyPDF historical scan", result.stderr)
            self.assertFalse((directory / "prepared").exists())

    def test_pinned_mdn_video_case_refuses_non_original_container(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            source = directory / "flower.mp4"
            source.write_bytes(b"not the pinned original")
            result = self.invoke("multimodal_mdn_video.py",
                                 ["prepare", "--source", source, "--directory", directory / "input",
                                  "--manifest", directory / "files.json"], expect_success=False)
            self.assertIn("pinned MDN original MP4", result.stderr)
            self.assertFalse((directory / "input").exists())
            self.assertFalse((directory / "files.json").exists())

    @unittest.skipUnless(importlib.util.find_spec("PIL"), "external defect example needs Pillow")
    def test_defect_and_mask_pixel_pairing(self):
        self.roundtrip("defect", {"class": "scratch", "images": 1, "mask_pixels": 15})

    @unittest.skipUnless(importlib.util.find_spec("tifffile") and importlib.util.find_spec("numpy"),
                         "external satellite example needs tifffile and NumPy")
    def test_geotiff_decode_band_order_and_spatial_reference(self):
        self.roundtrip("satellite", {"tiles": 1, "spectral_bands": 4, "crs": "EPSG:4326"})

    @unittest.skipUnless(importlib.util.find_spec("pydicom") and importlib.util.find_spec("numpy"),
                         "external DICOM example needs pydicom and NumPy")
    def test_dicom_independent_decode_and_unmodified_pixels(self):
        self.roundtrip("dicom", {"dicom_instances": 1, "pixels": 6,
                                 "transfer_syntax": "Explicit VR Little Endian"})

    @unittest.skipUnless(importlib.util.find_spec("mcap_ros2"), "external ROS case needs mcap-ros2-support")
    def test_ros2_cdr_rgbd_joint_telemetry_with_distinct_clocks(self):
        self.roundtrip("ros2-mcap", {"topics": 3, "messages": 9, "clock": "ros-header"})

    @unittest.skipUnless(importlib.util.find_spec("PIL") and importlib.util.find_spec("numpy"),
                         "external KITTI case needs Pillow and NumPy")
    def test_kitti_raw_projection_uses_original_calibration(self):
        self.roundtrip("kitti", {"frames": 3, "projected_points": 3, "behind_camera": 3})

    @unittest.skipUnless(importlib.util.find_spec("PIL"), "external nuScenes case needs Pillow")
    def test_nuscenes_camera_lidar_annotations_and_sensor_clock(self):
        self.roundtrip("nuscenes", {"scenes": 1, "camera_lidar_pairs": 1,
                                    "labelled_objects": 1, "sensor_offset_us": 2500})

    @unittest.skipUnless(importlib.util.find_spec("lerobot") and importlib.util.find_spec("pyarrow"),
                         "external robot example needs LeRobot and PyArrow")
    def test_lerobot_v3_actual_reader_reopens_two_cameras_across_episode_boundary(self):
        self.roundtrip("lerobot", {"episodes": 2, "ticks": 6, "rgbd_views": 12})

    def test_domain_failure_is_not_a_successful_replay(self):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            source, manifest = work / "input", work / "manifest.json"
            self.invoke("multimodal_training_cases.py",
                        ["prepare", "text", "--directory", source, "--manifest", manifest])
            dialogue = source / "dialogues.jsonl"
            dialogue.write_text(dialogue.read_text().replace("manual-7", "unpublished-manual"))
            failure = self.invoke("multimodal_training_cases.py",
                                  ["verify", "text", "--directory", source], expect_success=False)
            self.assertIn("unknown source", failure.stderr)
