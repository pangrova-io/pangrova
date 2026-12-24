"""Export a bounded, complete two-camera projection to an external LeRobot v3 dataset.

The SDK process writes Arrow IPC. An offline LeRobot application can use a
different PyArrow release to read the file, group cameras and encode the videos.
"""
from collections import defaultdict
import hashlib
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
from rgbd_metadata import nonnegative_i64, require_intrinsics, require_telemetry


CAMERAS = ("front", "wrist")
MAX_FRAMES = 4096
MAX_MEDIA_BYTES = 1024 * 1024 * 1024
MAX_FRAME_BYTES = 16 * 1024 * 1024
_SCHEMA = pa.schema([
    ("episode", pa.string()), ("time_ns", pa.int64()), ("camera", pa.string()),
    ("id", pa.int64()), ("label", pa.string()), ("action", pa.int32()), ("joint", pa.int32()),
    ("imu", pa.list_(pa.int32(), 6)), ("intrinsics", pa.list_(pa.int32(), 4)),
    ("width", pa.int32()), ("height", pa.int32()), ("rgb", pa.binary()), ("depth", pa.binary()),
])


def _digest(path):
    h = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def export_snapshot(factory, files, space, manifest, destination):
    """Read every ordinal and exact FILE range once. Return the completed IPC SHA-256."""
    from pangrova.dataset import DatasetRangeRequest
    from rgbd_observations import OBSERVATION_COLUMNS, observations

    if not 0 < manifest.row_count <= MAX_FRAMES:
        raise ValueError("Expected a bounded nonempty observation snapshot")
    request = DatasetRangeRequest(manifest, 0, manifest.row_count, OBSERVATION_COLUMNS)
    schema = _SCHEMA.with_metadata({b"manifest_sha256": manifest.manifest_sha256.encode("ascii")})
    target = Path(destination)
    with TemporaryDirectory(dir=target.parent) as temp:
        draft = Path(temp) / "frames.arrow"
        with observations(factory, files, space, request) as stream, pa.ipc.new_file(str(draft), schema) as writer:
            count = media_bytes = 0
            for ordinal, sample in stream:
                if ordinal != count:
                    raise ValueError("Unexpected observation ordinal")
                frame = sample.frame
                media_bytes += len(frame.rgb8) + len(frame.depth_mm_le)
                if media_bytes > MAX_MEDIA_BYTES:
                    raise ValueError("Observation snapshot exceeds the export media budget")
                row = [frame.episode_id, frame.timestamp_ns, sample.camera_id, sample.frame_id, sample.label,
                       sample.action_code, sample.joint_millirad,
                       sample.acceleration_mm_s2 + sample.angular_velocity_mrad_s, sample.intrinsics_mpx,
                       frame.width, frame.height, frame.rgb8, frame.depth_mm_le]
                writer.write_batch(pa.RecordBatch.from_pylist([dict(zip(schema.names, row))], schema=schema))
                count += 1
            if count != manifest.row_count:
                raise ValueError("Incomplete observation snapshot")
        digest = _digest(draft)
        target.hardlink_to(draft)
    return digest


def _index(reader, manifest_sha256, fps):
    if (not reader.schema.equals(_SCHEMA) or not 0 < reader.num_record_batches <= MAX_FRAMES
            or reader.schema.metadata is None
            or reader.schema.metadata.get(b"manifest_sha256") != manifest_sha256.encode("ascii")):
        raise ValueError("Observation file differs from its source manifest")
    if type(fps) is not int or fps <= 0 or 1_000_000_000 % fps:
        raise ValueError("Expected a positive integral nanosecond frame period")
    groups = defaultdict(dict)
    ids = set()
    shape = None
    media_bytes = 0
    for i in range(reader.num_record_batches):
        batch = reader.get_batch(i)
        if batch.num_rows != 1 or any(column.null_count for column in batch.columns):
            raise ValueError("Expected one complete observation per batch")
        row = batch.to_pylist()[0]
        width, height = row["width"], row["height"]
        shape = shape or (height, width)
        media_bytes += len(row["rgb"]) + len(row["depth"])
        if media_bytes > MAX_MEDIA_BYTES:
            raise ValueError("Observation snapshot exceeds the export media budget")
        if (min(width, height) <= 0 or shape != (height, width) or width * height * 5 > MAX_FRAME_BYTES
                or len(row["rgb"]) != width * height * 3 or len(row["depth"]) != width * height * 2):
            raise ValueError("Inconsistent RGB-D layout")
        if (not row["episode"] or not nonnegative_i64(row["time_ns"])
                or not nonnegative_i64(row["id"]) or not row["label"].strip()):
            raise ValueError("Incomplete observation identity")
        # Nested Arrow lists can contain null elements even when their outer
        # list validity is non-null. Validate the same source metadata as the
        # online RGB-D reader before constructing any external Dataset.
        require_telemetry(row["action"], row["joint"], row["imu"])
        require_intrinsics(width, height, row["intrinsics"])
        key = (row["episode"], row["time_ns"])
        camera = row["camera"]
        if camera not in CAMERAS or camera in groups[key] or row["id"] in ids:
            raise ValueError("Duplicate observation or unexpected camera")
        ids.add(row["id"])
        groups[key][camera] = i
    episodes = defaultdict(list)
    for (episode, timestamp), cameras in sorted(groups.items()):
        if cameras.keys() != set(CAMERAS):
            raise ValueError("Missing synchronized camera")
        ticks = episodes[episode]
        if ticks and timestamp - ticks[-1][0] != 1_000_000_000 // fps:
            raise ValueError("Capture timestamps differ from the declared cadence")
        ticks.append((timestamp, cameras))
    return shape, episodes


def _features(height, width, video):
    def scalar(dtype, name):
        return {"dtype": dtype, "shape": (1,), "names": [name]}

    features = {"action": scalar("int32", "action_code"),
                "observation.time_ns": scalar("int64", "timestamp_ns"),
                "observation.state": scalar("int32", "joint_millirad"),
                "observation.imu": {"dtype": "int32", "shape": (6,), "names": ["ax", "ay", "az", "gx", "gy", "gz"]}}
    for camera in CAMERAS:
        features[f"observation.images.{camera}"] = {
            "dtype": "video" if video else "image", "shape": (height, width, 3),
            "names": ["height", "width", "channels"]}
        features[f"observation.depth_mm.{camera}"] = {
            "dtype": "int32", "shape": (height, width), "names": ["height", "width"]}
        features[f"observation.intrinsics_mpx.{camera}"] = {
            "dtype": "int32", "shape": (4,), "names": ["fx", "fy", "cx", "cy"]}
        features[f"observation.frame_id.{camera}"] = scalar("int64", "frame_id")
    return features


def _tick(reader, cameras, shape):
    import numpy as np

    values = {}
    shared = None
    for camera in CAMERAS:
        row = reader.get_batch(cameras[camera]).to_pylist()[0]
        current = tuple(row[k] for k in ("time_ns", "joint", "action", "imu", "label"))
        if shared is not None and current != shared:
            raise ValueError("Camera records disagree on synchronized telemetry")
        shared = current
        values[f"observation.images.{camera}"] = np.frombuffer(row["rgb"], dtype=np.uint8).reshape(*shape, 3)
        values[f"observation.depth_mm.{camera}"] = np.frombuffer(row["depth"], dtype="<u2").reshape(shape).astype("int32")
        values[f"observation.intrinsics_mpx.{camera}"] = np.array(row["intrinsics"], dtype=np.int32)
        values[f"observation.frame_id.{camera}"] = np.array([row["id"]], dtype=np.int64)
    timestamp, joint, action, imu, label = shared
    values["task"] = label
    values["action"] = np.array([action], dtype=np.int32)
    values["observation.time_ns"] = np.array([timestamp], dtype=np.int64)
    values["observation.state"] = np.array([joint], dtype=np.int32)
    values["observation.imu"] = np.array(imu, dtype=np.int32)
    return values


def convert_snapshot(source, sha256, manifest_sha256, destination, *, fps, video=True):
    """Encode a fresh local dataset. Consume only a trusted export and independently supplied digests."""
    import json
    from lerobot.configs.video import RGBEncoderConfig
    from lerobot.datasets.lerobot_dataset import LeRobotDataset

    path, target = Path(source), Path(destination)
    if target.exists() or target.is_symlink():
        raise FileExistsError(target)
    if _digest(path) != sha256:
        raise ValueError("Unexpected observation file digest")
    with pa.memory_map(str(path), "r") as data, TemporaryDirectory(dir=target.parent) as temp:
        reader = pa.ipc.open_file(data)
        shape, episodes = _index(reader, manifest_sha256, fps)
        root = Path(temp) / "dataset"
        dataset = LeRobotDataset.create(repo_id="local/observations", fps=fps, root=root,
                                        features=_features(*shape, video), use_videos=video,
                                        video_backend="pyav", encoder_threads=1,
                                        rgb_encoder=RGBEncoderConfig(vcodec="h264", crf=0) if video else None)
        try:
            for ticks in episodes.values():
                for _, cameras in ticks:
                    dataset.add_frame(_tick(reader, cameras, shape))
                dataset.save_episode(parallel_encoding=False)
        finally:
            dataset.finalize()
        provenance = {"manifest_sha256": manifest_sha256, "arrow_sha256": sha256, "episode_ids": list(episodes)}
        (root / "meta" / "pangrova.json").write_text(json.dumps(provenance), encoding="utf-8")
        root.rename(target)
