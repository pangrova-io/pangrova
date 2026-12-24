"""Replay a full two-camera LeRobot v3 dataset rather than a bare Parquet shard."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile


_BASE_TIME_NS = 1_000_000_000_000_000_000
_PERIOD_NS = 100_000_000


def prepare_lerobot(directory: Path):
    import pyarrow as pa
    from lerobot_rgbd import CAMERAS, _SCHEMA, convert_snapshot

    source_manifest = hashlib.sha256(b"pangrova-two-camera-lerobot-v3-fixture-v1").hexdigest()
    schema = _SCHEMA.with_metadata({b"manifest_sha256": source_manifest.encode("ascii")})
    with tempfile.TemporaryDirectory() as work:
        source = Path(work) / "observations.arrow"
        with pa.ipc.new_file(str(source), schema) as writer:
            for obs in range(6):
                episode, tick = divmod(obs, 3)
                for camera, name in enumerate(CAMERAS):
                    view = 2 * obs + camera
                    item = {"episode": f"episode-{episode}", "time_ns": _BASE_TIME_NS + obs * _PERIOD_NS,
                            "camera": name, "id": view, "label": "synthetic cube task", "action": tick,
                            "joint": 1000 + obs, "imu": [0, 1, 2, 3, 4, 5], "intrinsics": [50, 50, 4, 3],
                            "width": 8, "height": 6, "rgb": bytes([view]) * 144,
                            "depth": (750 + view).to_bytes(2, "little") * 48}
                    writer.write_batch(pa.RecordBatch.from_pylist([item], schema=schema))
        exact_bytes = hashlib.sha256(source.read_bytes()).hexdigest()
        convert_snapshot(source, exact_bytes, source_manifest, directory / "robot", fps=10, video=False)
    manifest = {}
    for item in sorted((directory / "robot").rglob("*")):
        if item.is_symlink():
            raise ValueError("Alleged LeRobot output contains a symbolic link")
        if item.is_file():
            manifest[item.relative_to(directory).as_posix()] = {
                ".parquet": "application/vnd.apache.parquet", ".json": "application/json",
                ".jsonl": "application/x-ndjson", ".png": "image/png",
            }.get(item.suffix, "application/octet-stream")
    if not any(item.startswith("robot/meta/") for item in manifest) or not any(
            item.startswith("robot/data/") for item in manifest):
        raise ValueError("LeRobot conversion did not produce both metadata and samples")
    return manifest


def verify_lerobot(directory: Path):
    import numpy as np
    from lerobot.datasets.lerobot_dataset import LeRobotDataset

    root = directory / "robot"
    provenance = json.loads((root / "meta" / "pangrova.json").read_text(encoding="utf-8"))
    if provenance["episode_ids"] != ["episode-0", "episode-1"]:
        raise ValueError("LeRobot provenance lost one of the original episodes")
    dataset = LeRobotDataset("local/observations", root=root, download_videos=False, video_backend="pyav")
    if (dataset.num_episodes, len(dataset)) != (2, 6):
        raise ValueError("LeRobot reopened with an unexpected episode or frame count")
    # Start across the boundary of two episodes, then deliberately read out of order.
    for obs in (2, 3, 0, 5, 1, 4):
        row = dataset[obs]
        indices = (int(row["episode_index"]), int(row["frame_index"]))
        if (indices != divmod(obs, 3) or int(row["action"].item()) != obs % 3
                or int(row["observation.state"].item()) != 1000 + obs
                or int(row["observation.time_ns"].item()) != _BASE_TIME_NS + obs * _PERIOD_NS
                or row["task"] != "synthetic cube task"):
            raise ValueError("LeRobot task, event time, action or episode index differs from the sample")
        for camera, name in enumerate(("front", "wrist")):
            view = 2 * obs + camera
            rgb = row[f"observation.images.{name}"].mul(255).round().numpy()
            depth = row[f"observation.depth_mm.{name}"].numpy()
            if (rgb.shape != (3, 6, 8) or depth.shape != (6, 8) or not np.all(rgb == view)
                    or not np.all(depth == 750 + view)
                    or int(row[f"observation.frame_id.{name}"].item()) != view):
                raise ValueError("LeRobot lost a camera frame identity or changed lossless RGB-D pixels")
    return {"episodes": 2, "ticks": 6, "rgbd_views": 12}
