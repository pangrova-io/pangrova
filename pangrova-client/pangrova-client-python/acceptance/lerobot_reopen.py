"""Independently verify v3 Parquet, episodes, lossless images and decoded H.264 frames."""
import hashlib
from importlib.metadata import version
import json
from pathlib import Path
import sys
from unittest import TestCase

import numpy as np
from lerobot.datasets.lerobot_dataset import LeRobotDataset


def main(file, sha256, manifest, expected):
    sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "examples/python"))
    from lerobot_rgbd import convert_snapshot

    check = TestCase()
    maximum = 0
    for video in (False, True):
        root = Path(file).with_suffix(".video" if video else ".images")
        convert_snapshot(file, sha256, manifest, root, fps=10, video=video)
        provenance = json.loads((root / "meta" / "pangrova.json").read_text(encoding="utf-8"))
        check.assertEqual(provenance, {"manifest_sha256": manifest, "arrow_sha256": sha256,
                                       "episode_ids": ["ep_0", "ep_1"]})
        check.assertEqual(len(list(root.rglob("*.mp4"))), 2 if video else 0)
        dataset = LeRobotDataset("local/observations", root=root, download_videos=False, video_backend="pyav")
        check.assertEqual((len(dataset), dataset.num_episodes), (6, 2))
        hashes = {}
        for index in (5, 0, 3, 1, 4, 2):
            episode, tick = divmod(index, 3)
            row = dataset[index]
            check.assertEqual((int(row["episode_index"]), int(row["frame_index"])), (episode, tick))
            check.assertEqual(row["task"], "sample" if tick else "start")
            check.assertEqual(int(row["observation.time_ns"].item()),
                              9007199254741101 + (10 * episode + tick) * 100000000)
            check.assertEqual(int(row["action"].item()), index)
            check.assertEqual(int(row["observation.state"].item()), 1000 + 10 * episode + tick)
            check.assertEqual(row["observation.imu"].tolist(), [tick, -tick, 9807, 3, episode, -2])
            for camera, name in enumerate(("front", "wrist")):
                frame = 2 * index + camera
                check.assertEqual(int(row[f"observation.frame_id.{name}"].item()), frame)
                check.assertEqual(row[f"observation.intrinsics_mpx.{name}"].tolist(),
                                  [7200 + camera, 7300 + camera, 4000, 3000])
                base = 50 * episode + 11 * tick + 5 * camera
                rgb = row[f"observation.images.{name}"].permute(1, 2, 0).mul(255).round().numpy()
                depth = row[f"observation.depth_mm.{name}"].numpy()
                check.assertEqual((rgb.shape, depth.shape), ((6, 8, 3), (6, 8)))
                difference = int(np.abs(rgb.flatten() - np.arange(base, base + 144)).max())
                # The H.264 example converts the RGB ramp to YUV420 and back.
                check.assertLessEqual(difference, 3 if video else 0)
                maximum = max(difference, maximum)
                np.testing.assert_array_equal(depth.flatten(), 1025 + base + np.arange(48) * 97)
                hashes[frame] = hashlib.sha256(rgb.astype("uint8").tobytes() + depth.astype("<u2").tobytes()).digest()
        if not video:
            check.assertEqual(hashlib.sha256(b"".join(hashes[i] for i in range(12))).hexdigest(), expected)
    print(f"LeRobot {version('lerobot')} manifest={manifest} digest={expected} ipc={sha256} frames=12 max={maximum}")


if __name__ == "__main__":
    main(*sys.argv[1:])
