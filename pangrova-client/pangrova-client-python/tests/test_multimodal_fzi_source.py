"""Synthetic original-format FZI fixture; official SDK and public FILE replay."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import numpy as np
from PIL import Image
import pyarrow as pa
import pyarrow.parquet as pq

from test_client import coordinator
from test_multimodal_corpus_example import CorpusHttpFixture


class FZISourceTest(unittest.TestCase):
    repo = Path(__file__).resolve().parents[3]
    examples = repo / "examples/python"
    corpus_script = examples / "multimodal_corpus.py"
    tls_dir = repo / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
    tls = (str(tls_dir / "localhost-cert.pem"), str(tls_dir / "localhost-key.pem"))
    scene_id = "fixture|0"
    stamp = 1000_200_000_000
    cameras = ("front", "side")
    lidar = "top"

    def setUp(self):
        sys.path.insert(0, str(self.examples))
        self.addCleanup(sys.path.pop, 0)
        import qualify_fzi_aura as fzi
        self.fzi = fzi
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.work = Path(self.temp.name)
        self.root = self.work / "original"
        self.prefix = self.root / "scenes" / "fixture"
        self.prefix.mkdir(parents=True)
        self.make_fixture()
        self.seal()

    def put(self, path, data):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data if isinstance(data, bytes) else json.dumps(data).encode())

    def make_fixture(self):
        fzi, p, stamp = self.fzi, self.prefix, self.stamp
        scene = self.scene_id
        dataset = {"format_version": fzi.FORMAT, "scene_count": 3,
                   "scenes": [{"scene_id": scene, "path": "scenes/fixture",
                               "counts": {"samples": 1}, "start_timestamp_ns": stamp, "end_timestamp_ns": stamp},
                              {"scene_id": "val|0", "path": "scenes/val"},
                              {"scene_id": "test|0", "path": "scenes/test"}]}
        self.put(self.root / "dataset.json", dataset)
        for split, sid in [("train", scene), ("val", "val|0"), ("test", "test|0")]:
            self.put(self.root / "splits/v1.0" / (split + ".txt"), (sid + "\n").encode())
        paths = {"samples": "samples.jsonl", "calibration": "calibration.json",
                 "ego_poses": "ego/poses.parquet", "boxes_3d": "labels/boxes_3d.jsonl",
                 "semantic_classes": "labels/semantic/classes.json"}
        self.put(p / "scene.json", {"format_version": fzi.FORMAT, "scene_id": scene, "name": "fixture",
                                    "sample_count": 1, "sensors": {"camera": list(self.cameras),
                                    "lidar": [self.lidar], "radar": []},
                                    "modalities": ["camera", "lidar_motion_compensated", "ego", "poses",
                                                   "labels_3d", "labels_semantic_lidar"], "paths": paths})
        sensors = {}
        for kind, name, offset in [("camera", "front", 0), ("camera", "side", 0.2), ("lidar", "top", 0)]:
            sensor = {"modality": kind, "sensor_id": name, "parent_frame": "base_link",
                      "frame": kind + "_" + name,
                      "transform_base_link_from_sensor": {"translation_xyz": [offset, 0, 0],
                                                           "rotation_xyzw": [0, 0, 0, 1]}}
            if kind == "camera":
                sensor["intrinsics"] = {"P": [2, 0, 4, 0, 0, 2, 3, 0, 0, 0, 1, 0]}
            sensors[kind + "/" + name] = sensor
        self.put(p / "calibration.json", {"format_version": fzi.FORMAT, "sensors": sensors})
        camera_paths = {}
        for camera, subsecond, color in [("front", "201000000", (10, 50, 100)),
                                         ("side", "199000000", (80, 90, 50))]:
            dest = f"camera/{camera}/1000_{subsecond}.jpg"
            camera_paths[camera] = dest
            (p / dest).parent.mkdir(parents=True)
            with Image.new("RGB", (8, 6), color) as image:
                image.save(p / dest, "JPEG")
        self.cloud_path = "lidar/motion_compensated/top/1000_200000000.pcd"
        header = (b"# .PCD v0.7\nVERSION .7\nFIELDS x y z intensity\nSIZE 4 4 4 4\nTYPE F F F F\n"
                  b"COUNT 1 1 1 1\nWIDTH 3\nHEIGHT 1\nPOINTS 3\nDATA binary\n")
        cloud = np.asarray([[0, 0, 2, 1], [1, 0, 2, 1], [0, 0, -1, 1]], dtype="<f4")
        self.put(p / self.cloud_path, header + cloud.tobytes())
        self.label_path = "labels/semantic/top/1000_200000000.label"
        self.put(p / self.label_path, np.array([1, 7 | (3 << 16), 1], dtype="<u4").tobytes())
        self.put(p / "labels/semantic/classes.json", {"semantic_classes": [{"id": 1, "name": "road"},
                                                                           {"id": 7, "name": "car"}],
                                                       "box_classes": ["car"]})
        self.put(p / "labels/boxes_3d.jsonl", (json.dumps({
            "timestamp_ns": stamp, "frame_index": 0, "category": "car", "object_id": "fixture:1",
            "box": {"center": [0, 0, 2], "size_lwh": [1, 1, 1], "rotation_xyzw": [0, 0, 0, 1],
                    "frame": "base_link"}}) + "\n").encode())
        self.sample = {"timestamp_ns": stamp, "frame_index": 0, "cameras": camera_paths,
                       "lidar": {"motion_compensated": {"top": self.cloud_path}},
                       "labels": {"boxes_3d": True, "boxes_3d_count": 1,
                                  "semantic_lidar": {"top": self.label_path}},
                       "ego_pose": {"path": "ego/poses.parquet", "position": [10, 0, 0],
                                    "orientation_xyzw": [0, 0, 0, 1]}}
        self.put(p / "samples.jsonl", (json.dumps(self.sample) + "\n").encode())
        pose = {"frame_index": [0], "timestamp_ns": [stamp], "translation_x": [10.0],
                "translation_y": [0.0], "translation_z": [0.0], "rotation_x": [0.0],
                "rotation_y": [0.0], "rotation_z": [0.0], "rotation_w": [1.0]}
        (p / "ego").mkdir()
        pq.write_table(pa.table(pose), p / "ego/poses.parquet")

    def seal(self):
        fzi = self.fzi
        members = {str(path.relative_to(self.root)): hashlib.sha256(path.read_bytes()).hexdigest()
                   for path in sorted(self.root.rglob("*")) if path.is_file()}
        member_sources = {}
        for path in members:
            layer = ("camera_keyframes" if "/camera/" in path else
                     "lidar_motion_compensated_keyframes" if "/lidar/motion_compensated/" in path
                     else "base_keyframes")
            member_sources[path] = f"chunks/v1.0/train/{layer}/block-fixture/source-fixture.tar"
        self.capture = {"publisher": fzi.RELEASE, "revision": fzi.REVISION, "license": fzi.LICENSE,
                        "members": members,
                        "archive_receipts": {archive: {"sha256": "1" * 64, "bytes": 5000}
                                             for archive in set(member_sources.values())},
                        "member_sources": member_sources}
        self.capture_file = self.work / "capture.json"
        self.capture_file.write_text(json.dumps(self.capture), encoding="utf-8")

    def qualify(self):
        return self.fzi.qualify(self.root, self.capture, self.scene_id, self.stamp, self.cameras, self.lidar)

    def test_independent_source_and_official_sdk_agree(self):
        result = self.qualify()
        self.assertTrue(result["official_sdk_checked"])
        self.assertEqual(result["boxes_3d"], 1)
        self.assertEqual(result["point_count"], 3)
        self.assertEqual(result["semantic_classes"], [1, 7])
        self.assertEqual(result["cameras"]["front"]["positive"], 2)
        self.assertEqual(result["cameras"]["side"]["in_frame"], 2)

    def test_mismatched_pose_and_missing_expected_label_rejected(self):
        self.sample["ego_pose"]["position"] = [9, 0, 0]
        self.put(self.prefix / "samples.jsonl", (json.dumps(self.sample) + "\n").encode())
        self.seal()
        with self.assertRaisesRegex(ValueError, "pose index"):
            self.qualify()
        self.sample["ego_pose"]["position"] = [10, 0, 0]
        self.put(self.prefix / "samples.jsonl", (json.dumps(self.sample) + "\n").encode())
        self.put(self.prefix / self.label_path, np.array([1, 7], dtype="<u4").tobytes())
        self.seal()
        with self.assertRaisesRegex(ValueError, "Point/label"):
            self.qualify()

    def test_same_scene_cross_split_and_duplicate_camera_fail(self):
        self.put(self.root / "splits/v1.0/test.txt", (self.scene_id+"\n").encode())
        self.seal()
        with self.assertRaisesRegex(ValueError, "leaking"):
            self.qualify()
        self.put(self.root / "splits/v1.0/test.txt", b"test|0\n")
        self.seal()
        with self.assertRaisesRegex(ValueError, "distinct source cameras"):
            self.fzi.qualify(self.root, self.capture, self.scene_id, self.stamp, ("front","front"), self.lidar)

    def test_missing_original_archive_provenance_fails(self):
        self.capture["archive_receipts"] = {}
        with self.assertRaisesRegex(ValueError, "object/member provenance"):
            self.qualify()

    def test_original_byte_identity_and_timestamp_skew_fail(self):
        path = self.prefix / self.cloud_path
        path.write_bytes(path.read_bytes() + b"x")
        with self.assertRaisesRegex(ValueError, "digest differs"):
            self.qualify()
        path.write_bytes(path.read_bytes()[:-1])
        original = self.sample["cameras"]["front"]
        shifted = original.replace("201000000", "900000000")
        (self.prefix / original).rename(self.prefix / shifted)
        self.sample["cameras"]["front"] = shifted
        self.put(self.prefix / "samples.jsonl", (json.dumps(self.sample) + "\n").encode())
        self.seal()
        with self.assertRaisesRegex(ValueError, "time skew"):
            self.qualify()

    def test_fixture_original_bytes_two_tls_file_restores(self):
        target, expected, manifest = self.work/"input", self.work/"expected.json", self.work/"files.json"
        self.fzi.prepare(self.root, self.capture_file, target, expected, manifest,
                         self.scene_id, self.stamp, self.cameras, self.lidar)
        storage = self.work / "objects"
        storage.mkdir()
        fixture = CorpusHttpFixture(storage)
        with fixture.worker(self.tls) as worker:
            with coordinator(fixture.coordinator(worker), self.tls) as endpoint:
                env = dict(os.environ, PANGROVA_URL=endpoint, PANGROVA_TOKEN="test-only",
                           PANGROVA_FILE_CA=self.tls[0], PANGROVA_REST_CA=self.tls[0])
                common = ["--catalog", "lake", "--schema", "media", "--stage", "landing",
                          "--prefix", "fzi-fixture", "--worker-origin", worker,
                          "--report", self.work / "file-report.json"]
                self.invoke([self.corpus_script, *common, "--source-dir", target,
                             "--manifest", manifest, "--receipt-dir", self.work/"receipts"], env)
                for name in ("first-restore", "second-restore"):
                    restored = self.work / name
                    self.invoke([self.corpus_script, *common, "--restore-to", restored], env)
                    out = self.invoke([self.examples/"qualify_fzi_aura.py", "verify",
                                       "--directory", restored, "--expected-report", expected], env)
                    self.assertTrue(json.loads(out.stdout)["official_sdk_checked"])
                    for entry in json.loads(manifest.read_text()):
                        path = entry["path"]
                        self.assertEqual((restored / path).read_bytes(), (target / path).read_bytes())

    def invoke(self, args, env):
        result = subprocess.run([sys.executable, *map(str, args)], env=env,
                                capture_output=True, text=True, timeout=45)
        self.assertEqual(result.returncode, 0, (result.stdout, result.stderr))
        return result


if __name__ == "__main__":
    unittest.main()
