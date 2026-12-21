"""Verify frozen sensor data, versioned FILE ranges and exact Lance feature retrieval."""

import hashlib
import json
import math
import os
from pathlib import Path
import struct
import subprocess
from tempfile import TemporaryDirectory
import sys
from unittest import TestCase

from pangrova import Client
from pangrova.dataset import DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest
from pangrova.files import FileClient, FileSpace


def connect():
    return Client(os.environ["PANGROVA_URL"], allow_insecure=True, timeout=60,
                  username=os.environ["PANGROVA_USERNAME"], password=os.environ["PANGROVA_PASSWORD"],
                  flight_ca_file=os.environ["PANGROVA_FLIGHT_CA"],
                  flight_certificate_file=os.environ["PANGROVA_FLIGHT_CERT"],
                  flight_key_file=os.environ["PANGROVA_FLIGHT_KEY"])


def verify_sample(check, sample):
    episode, within = divmod(sample.frame_id, 6)
    tick, camera = divmod(within, 2)
    frame = sample.frame
    check.assertEqual((frame.width, frame.height, frame.episode_id), (8, 6, f"ep_{episode}"))
    check.assertEqual(frame.timestamp_ns, 9007199254741101 + (10 * episode + tick) * 100000000)
    check.assertEqual(sample.camera_id, ("front", "wrist")[camera])
    check.assertEqual(sample.label, "sample" if tick else "start")
    check.assertEqual((sample.action_code, sample.joint_millirad), (3 * episode + tick, 1000 + episode * 10 + tick))
    check.assertEqual(sample.acceleration_mm_s2, (tick, -tick, 9807))
    check.assertEqual(sample.angular_velocity_mrad_s, (3, episode, -2))
    check.assertEqual(sample.intrinsics_mpx, (7200 + camera, 7300 + camera, 4000, 3000))
    base = 50 * episode + 11 * tick + 5 * camera
    check.assertEqual(bytes(frame.rgb8), bytes(range(base, base + 144)))
    depth = tuple(range(1025 + base, 1025 + base + 48 * 97, 97))
    check.assertEqual(struct.unpack("<48H", frame.depth_mm_le), depth)
    check.assertEqual(sample.center_feature(), (base + 84, base + 85, base + 86, base + 3741))
    return hashlib.sha256(bytes(frame.rgb8) + bytes(frame.depth_mm_le)).digest()


def verify_drive(origins, capture):
    """Cross-check real media and telemetry against the producer's independent three-frame export."""
    sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "examples/python"))
    from pangrova.dataset_client import iter_dataset_range
    from rgbd_episode import COLUMNS, read_frame
    from rgbd_observations import insert_features, nearest_frames

    check = TestCase()
    source = (capture / "drive.json").read_bytes()
    frames = json.loads(source)
    check.assertEqual(len(frames), 3)
    fields = ("frame_id", "camera_id", "depth_timestamp_ns", "imu_timestamp_ns", "label",
              "forward_mm_s", "turn_mrad_s", "heading_mrad", "ax_mm_s2", "ay_mm_s2", "az_mm_s2",
              "gx_mrad_s", "gy_mrad_s", "gz_mrad_s", "fx_mpx", "fy_mpx", "cx_mpx", "cy_mpx")
    columns = COLUMNS + fields
    with connect() as client:
        files = FileClient(client, worker_origins=origins.split(","), allow_insecure=True)
        space = FileSpace("stages", "spec_catalog", "default", "landing")
        manifest = get_materialized_dataset_manifest(client, "spec_catalog", "default", "drive_training", 1)
        check.assertEqual(manifest.row_count, len(frames))
        features = {}
        with iter_dataset_range(connect, DatasetRangeRequest(manifest, 0, len(frames), columns)) as batches:
            for _, _, batch in batches:
                for row in batch.to_pylist():
                    key = row["frame_id"]
                    check.assertIn(key, range(3))
                    check.assertNotIn(key, features)
                    expected = frames[key]
                    check.assertEqual({name: row[name] for name in expected}, expected)
                    check.assertEqual(row["object_path"], f"drive/{key}.rgbd")
                    check.assertEqual(row["frame_offset"], 0)
                    for clock in ("imu_timestamp_ns", "depth_timestamp_ns"):
                        check.assertLess(abs(row["timestamp_ns"] - row[clock]), 50_000_000)
                    frame = read_frame(files, space, *(row[name] for name in COLUMNS))
                    original = (capture / f"{key}.rgbd").read_bytes()
                    pixels = frame.width * frame.height
                    check.assertEqual(frame.rgb8, original[:3 * pixels])
                    check.assertEqual(frame.depth_mm_le, original[3 * pixels:])
                    # Sparse range images use zero for unobserved pixels. Choose a measured return.
                    cx, cy = row["cx_mpx"], row["cy_mpx"]
                    def distance(pixel):
                        y, x = divmod(pixel, frame.width)
                        return (x * 1000 - cx) ** 2 + (y * 1000 - cy) ** 2
                    valid = (i for i, (mm,) in enumerate(struct.iter_unpack("<H", frame.depth_mm_le)) if mm)
                    pixel = min(valid, key=distance)
                    depth, = struct.unpack_from("<H", frame.depth_mm_le, 2 * pixel)
                    features[key] = (*frame.rgb8[3 * pixel:3 * pixel + 3], depth)
        check.assertEqual(set(features), {0, 1, 2})
        check.assertEqual(len(set(features.values())), 3)
        table = ("lance_pilot", "default", "drive_features")
        insert_features(client, table, features)
        query, result = nearest_frames(client, table, features[1], 3)
        expected = sorted((math.dist(features[1], feature), key) for key, feature in features.items())
        check.assertEqual([key for key, _ in result], [key for _, key in expected])
        for (_, actual), (distance_value, _) in zip(result, expected):
            check.assertTrue(math.isclose(actual, distance_value, rel_tol=1e-5))
        print(f"Drive manifest={manifest.manifest_sha256} source={hashlib.sha256(source).hexdigest()} "
              f"frames=3 query={query}")


def main(origins, lerobot_python=None):
    sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "examples/python"))
    from rgbd_observations import OBSERVATION_COLUMNS, insert_features, nearest_frames, observations

    check = TestCase()
    with connect() as client:
        files = FileClient(client, worker_origins=origins.split(","), allow_insecure=True)
        manifest = get_materialized_dataset_manifest(client, "spec_catalog", "default", "rgbd_training", 1)
        check.assertEqual(manifest.row_count, 12)
        space = FileSpace("stages", "spec_catalog", "default", "landing")
        request = DatasetRangeRequest(manifest, 0, 12, OBSERVATION_COLUMNS)
        features, hashes = {}, {}
        with observations(connect, files, space, request) as stream:
            for index, (ordinal, sample) in enumerate(stream):
                check.assertEqual(index, ordinal)
                check.assertNotIn(sample.frame_id, features)
                hashes[sample.frame_id] = verify_sample(check, sample)
                features[sample.frame_id] = sample.center_feature()
                del sample
        check.assertEqual(set(features), set(range(12)))
        table = ("lance_pilot", "default", "frame_features")
        insert_features(client, table, features)
        query_id, result = nearest_frames(client, table, (139, 140, 141, 3796), 3)
        check.assertEqual(result, [(7, 0.0), (6, 10.0), (8, 12.0)])
        digest = hashlib.sha256(b"".join(hashes[i] for i in range(12))).hexdigest()
        trainer = ""
        if lerobot_python is not None:
            from lerobot_rgbd import export_snapshot

            with TemporaryDirectory() as temp:
                file = Path(temp) / "observations.arrow"
                checksum = export_snapshot(connect, files, space, manifest, file)
                # Run the external reader offline, without passing SDK credentials to the trainer.
                env = {name: os.environ[name] for name in ("HOME", "PATH", "TMPDIR") if name in os.environ}
                env.update(HF_HUB_OFFLINE="1", HF_DATASETS_OFFLINE="1", OMP_NUM_THREADS="1")
                result = subprocess.run(
                    [lerobot_python, "-I", str(Path(__file__).with_name("lerobot_reopen.py")),
                     str(file), checksum, manifest.manifest_sha256, digest],
                    env=env, check=True, timeout=90, stdout=subprocess.PIPE, text=True)
                report = result.stdout.splitlines()[-1]
                check.assertRegex(report, rf"^LeRobot [^ ]+ manifest={manifest.manifest_sha256} "
                                          rf"digest={digest} ipc={checksum} frames=12 max=[0-3]$")
                trainer = " " + report
    print(f"RGB-D manifest={manifest.manifest_sha256} digest={digest} frames=12 nearest=7 query={query_id}{trainer}")


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[2] == "--drive":
        verify_drive(sys.argv[1], Path(sys.argv[3]))
    else:
        main(*sys.argv[1:])
