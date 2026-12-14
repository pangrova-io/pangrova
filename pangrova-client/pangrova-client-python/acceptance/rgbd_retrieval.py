"""Verify frozen sensor data, versioned FILE ranges and exact Lance feature retrieval."""

import hashlib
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
    main(*sys.argv[1:])
