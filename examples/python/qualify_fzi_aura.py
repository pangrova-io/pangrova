"""Local FZI-AURA single-keyframe source qualification; no download.

Original SDK source contract: revision 3cf8e15345eddf47abd99da9909fd68946ccee42.
This command checks already admitted original members, never makes source
authorization or full production claims.
"""
from __future__ import annotations

import argparse
from pathlib import Path
import hashlib
import io
import json
import re
import shutil

import numpy as np
from PIL import Image

from multimodal_robotics_cases import project_positive_depth
from multimodal_source_validation import bounded_file, from_root, relative

RELEASE = "https://huggingface.co/datasets/fzi-forschungszentrum-informatik/FZI-AURA"
REVISION = "c6a70da075f525f542c3f07a13981addb7410b39"
LICENSE = "https://creativecommons.org/licenses/by-sa/4.0/"
FORMAT = "v1.2.1"
MAX_META = 8 * 1024 * 1024
MAX_TOTAL = 64 * 1024 * 1024
MAX_SKEW_NS = 100_000_000
SHA = re.compile(r"[0-9a-f]{64}\Z")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def read_json(data):
    def unique(pairs):
        record = {}
        for key, value in pairs:
            if key in record:
                raise ValueError("Duplicate source metadata key")
            record[key] = value
        return record
    return json.loads(data, object_pairs_hook=unique)


def json_lines(data):
    return [read_json(line) for line in data.splitlines() if line.strip()]


def finite(value, shape):
    array = np.asarray(value, dtype=np.float64)
    if array.shape != shape or not np.isfinite(array).all():
        raise ValueError("Invalid or non-finite source calibration/pose")
    return array


def transform(translation, quaternion):
    t = finite(translation, (3,))
    q = finite(quaternion, (4,))
    norm = np.linalg.norm(q)
    if not 0.999 <= norm <= 1.001:
        raise ValueError("Invalid source quaternion norm")
    x, y, z, w = q / norm
    matrix = np.eye(4)
    matrix[:3, :3] = [
        [1-2*y*y-2*z*z, 2*x*y-2*z*w, 2*x*z+2*y*w],
        [2*x*y+2*z*w, 1-2*x*x-2*z*z, 2*y*z-2*x*w],
        [2*x*z-2*y*w, 2*y*z+2*x*w, 1-2*x*x-2*y*y],
    ]
    matrix[:3, 3] = t
    return matrix


def points_in(points, matrix):
    return points @ matrix[:3, :3].T + matrix[:3, 3]


def pcd_xyz(data):
    head = {}
    stream = io.BytesIO(data)
    for _ in range(24):
        line = stream.readline(4097)
        if not line or len(line) > 4096:
            raise ValueError("Missing or oversized PCD header")
        line = line.decode("ascii").strip()
        if not line or line.startswith("#"):
            continue
        key, *values = line.split()
        if key in head:
            raise ValueError("Duplicate PCD header field")
        head[key] = values
        if key == "DATA":
            break
    fields, sizes, types = head["FIELDS"], list(map(int, head["SIZE"])), head["TYPE"]
    counts = list(map(int, head.get("COUNT", ["1"] * len(fields))))
    n = int(head["POINTS"][0])
    if (not 1 <= n <= 1_000_000 or int(head["HEIGHT"][0]) != 1 or int(head["WIDTH"][0]) != n
            or head.get("DATA") != ["binary"] or not len(fields) == len(sizes) == len(types) == len(counts)
            or not 3 <= len(fields) <= 32 or len(set(fields)) != len(fields)
            or any(count != 1 for count in counts) or not {"x", "y", "z"} <= set(fields)):
        raise ValueError("Unsupported or malformed bounded FZI binary PCD")
    codes = {"F": "f", "I": "i", "U": "u"}
    dtype = []
    for name, size, typ in zip(fields, sizes, types):
        if typ not in codes or size not in {1, 2, 4, 8} or (typ == "F" and size not in {4, 8}):
            raise ValueError("Invalid PCD field type")
        dtype.append((name, "<" + codes[typ] + str(size)))
    dtype = np.dtype(dtype)
    body = stream.read()
    if len(body) != dtype.itemsize * n:
        raise ValueError("PCD payload length differs from declared point count")
    rows = np.frombuffer(body, dtype=dtype)
    if any(rows[name].dtype.kind != "f" for name in ("x", "y", "z")):
        raise ValueError("PCD coordinates are not floating point")
    return finite(np.column_stack((rows["x"], rows["y"], rows["z"])), (n, 3))


def sensor_time(path):
    # Publisher's raw source naming uses decimal seconds and nine nanosecond digits.
    match = re.fullmatch(r"(\d+)_(\d{9})", Path(path).stem)
    if not match:
        raise ValueError("Missing publisher sensor timestamp in source path")
    return int(match[1]) * 1_000_000_000 + int(match[2])


def integer(value):
    if type(value) is not int or value < 0:
        raise ValueError("Invalid original timestamp or ordinal")
    return value


def qualify(root, capture, scene_id, timestamp, cameras, lidar, *, require_sdk=True):
    if (not isinstance(capture, dict)
            or set(capture) != {"publisher", "revision", "license", "members", "archive_receipts", "member_sources"}
            or capture["publisher"] != RELEASE or capture["revision"] != REVISION
            or capture["license"] != LICENSE or not isinstance(capture["members"], dict)):
        raise ValueError("Original FZI source capture is not pinned to the eligible release")
    expected = capture["members"]
    if not 1 <= len(expected) <= 24:
        raise ValueError("Invalid bounded original member selection")
    receipts, member_sources = capture["archive_receipts"], capture["member_sources"]
    if (not isinstance(receipts, dict) or not isinstance(member_sources, dict)
            or set(member_sources) != set(expected) or set(member_sources.values()) != set(receipts)):
        raise ValueError("Original release object/member provenance is incomplete")
    for object_path, receipt in receipts.items():
        relative(object_path)
        if (not object_path.startswith(("chunks/v1.0/", "metadata/v1.0/", "updates/"))
                or not isinstance(receipt, dict) or set(receipt) != {"sha256", "bytes"}
                or not isinstance(receipt["sha256"], str) or SHA.fullmatch(receipt["sha256"]) is None
                or type(receipt["bytes"]) is not int or receipt["bytes"] <= 0):
            raise ValueError("Invalid fixed original release archive receipt")
    observed = {}
    total = 0

    def member(path, limit=MAX_META):
        nonlocal total
        if path not in expected:
            raise ValueError("Original member is absent from independent capture manifest")
        value = bounded_file(from_root(root, path), limit)
        if path not in observed:
            total += len(value)
        if total > MAX_TOTAL:
            raise ValueError("Original member selection exceeds byte budget")
        h = digest(value)
        if not isinstance(expected[path], str) or SHA.fullmatch(expected[path]) is None or expected[path] != h:
            raise ValueError("Original member digest differs")
        observed[path] = {"sha256": h, "bytes": len(value)}
        return value

    dataset = read_json(member("dataset.json"))
    if dataset["format_version"] != FORMAT:
        raise ValueError("Unsupported publisher data-format version")
    excluded = {row["scene_id"] for row in dataset.get("consumer_excluded_scenes", [])}
    if scene_id in excluded:
        raise ValueError("Publisher excluded this scene from consumer use")
    rows = dataset["scenes"]
    all_ids = [row["scene_id"] for row in rows]
    if len(set(all_ids)) != len(all_ids) or scene_id not in all_ids:
        raise ValueError("Duplicate or missing original scene")
    scene_meta = rows[all_ids.index(scene_id)]
    prefix = scene_meta["path"]
    if not prefix.startswith("scenes/") or len(relative(prefix).parts) != 2:
        raise ValueError("Invalid original scene directory")
    splits = {}
    for split in ("train", "val", "test"):
        for item in member("splits/v1.0/" + split + ".txt").decode().splitlines():
            if item in splits or item not in all_ids:
                raise ValueError("Missing or leaking publisher scene split")
            splits[item] = split
    if scene_id not in splits:
        raise ValueError("Original scene is absent from publisher split")
    for path, object_path in member_sources.items():
        if object_path.startswith("chunks/"):
            parts = relative(object_path).parts
            layer = ("camera_keyframes" if "/camera/" in path else
                     "lidar_motion_compensated_keyframes" if "/lidar/motion_compensated/" in path
                     else "base_keyframes")
            if len(parts) < 6 or parts[2] != splits[scene_id] or parts[3] != layer:
                raise ValueError("Member is bound to a mismatched source split or sensor layer")
        elif object_path.startswith("metadata/") and path != "dataset.json" and not path.startswith("splits/"):
            raise ValueError("Scene payload cannot come from release-wide metadata")

    def src(path):
        return prefix + "/" + str(relative(path))

    def take(path, limit=MAX_META):
        return member(src(path), limit)

    scene = read_json(take("scene.json"))
    if scene["scene_id"] != scene_id or scene["format_version"] != FORMAT:
        raise ValueError("Scene metadata identity or format mismatch")
    paths = scene["paths"]
    samples = json_lines(take(paths["samples"]))
    times = [integer(row["timestamp_ns"]) for row in samples]
    if (times != sorted(set(times)) or len(times) != scene["sample_count"]
            or times.count(timestamp) != 1
            or len({integer(row["frame_index"]) for row in samples}) != len(samples)):
        raise ValueError("Duplicate, absent or unordered original sample index")
    sample = samples[times.index(timestamp)]
    ordinal = integer(sample["frame_index"])
    if len(cameras) != 2 or len(set(cameras)) != 2 or not set(cameras) <= set(scene["sensors"]["camera"]):
        raise ValueError("Two distinct source cameras are required")
    if lidar not in scene["sensors"]["lidar"]:
        raise ValueError("Original scene lacks the selected LiDAR")
    calibration = read_json(take(paths["calibration"]))["sensors"]

    def sensor(kind, name):
        row = calibration[kind + "/" + name]
        if (row["modality"] != kind or row["sensor_id"] != name
                or row["parent_frame"] != "base_link"):
            raise ValueError("Calibration sensor identity/parent mismatch")
        tf = row["transform_base_link_from_sensor"]
        return row, transform(tf["translation_xyz"], tf["rotation_xyzw"])

    lidar_path = sample["lidar"]["motion_compensated"][lidar]
    if relative(lidar_path).parts[:-1] != ("lidar", "motion_compensated", lidar):
        raise ValueError("Original LiDAR sample sensor mismatch")
    lidar_timestamp = sensor_time(lidar_path)
    if abs(lidar_timestamp - timestamp) > MAX_SKEW_NS:
        raise ValueError("Source motion-compensated LiDAR is outside association budget")
    points = pcd_xyz(take(lidar_path, 32 * 1024 * 1024))
    _, base_from_lidar = sensor("lidar", lidar)
    base_points = points_in(points, base_from_lidar)

    import pyarrow.parquet as pq
    pose = sample["ego_pose"]
    if pose["path"] != paths["ego_poses"]:
        raise ValueError("Sample pose references a different original table")
    table = pq.ParquetFile(io.BytesIO(take(paths["ego_poses"])))
    if table.metadata.num_rows > 100_000:
        raise ValueError("Pose table exceeds bounded row budget")
    cols = ["frame_index", "timestamp_ns", "translation_x", "translation_y", "translation_z",
            "rotation_x", "rotation_y", "rotation_z", "rotation_w"]
    matches = [row for row in table.read(columns=cols).to_pylist() if row["timestamp_ns"] == timestamp]
    if len(matches) != 1 or matches[0]["frame_index"] != ordinal:
        raise ValueError("Original pose row is missing, duplicate or belongs to another frame")
    row = matches[0]
    pos = [row["translation_" + axis] for axis in "xyz"]
    quat = [row["rotation_" + axis] for axis in "xyzw"]
    if (not np.allclose(finite(pos, (3,)), finite(pose["position"], (3,)), rtol=0, atol=1e-10)
            or not np.allclose(finite(quat, (4,)), finite(pose["orientation_xyzw"], (4,)), rtol=0, atol=1e-10)):
        raise ValueError("Original pose index and Parquet row disagree")
    odom_from_base = transform(pos, quat)

    labels = sample["labels"]
    mask_path = labels["semantic_lidar"][lidar]
    if relative(mask_path).parts[:-1] != ("labels", "semantic", lidar) or sensor_time(mask_path) != lidar_timestamp:
        raise ValueError("Semantic label path does not bind the original LiDAR")
    mask = take(mask_path, 4_000_000)
    if len(mask) != 4 * len(points):
        raise ValueError("Point/label count mismatch")
    classes = read_json(take(paths["semantic_classes"]))["semantic_classes"]
    known = {int(row["id"]) for row in classes}
    semantic = np.frombuffer(mask, dtype="<u4") & 0xFFFF
    if not set(np.unique(semantic).tolist()) <= known:
        raise ValueError("Unknown source semantic class")
    count = integer(labels["boxes_3d_count"])
    boxes = [row for row in json_lines(take(paths["boxes_3d"])) if row["timestamp_ns"] == timestamp]
    if labels["boxes_3d"] is not True or count <= 0 or len(boxes) != count:
        raise ValueError("Original positive 3D annotation keyframe is required")
    ids = set()
    for box in boxes:
        row = box["box"]
        if (box["frame_index"] != ordinal or row["frame"] != "base_link"
                or box["object_id"] in ids or not box["category"]
                or np.any(finite(row["size_lwh"], (3,)) <= 0)):
            raise ValueError("Invalid or duplicate original 3D box")
        transform(row["center"], row["rotation_xyzw"])
        ids.add(box["object_id"])

    frame = None
    if require_sdk:
        from importlib.metadata import version
        from fzi_aura.scene import FZIAURAScene
        if version("fzi-aura") != "1.0.2":
            raise ValueError("Use the publisher's exact FZI-AURA SDK 1.0.2")
        sdk_scene = FZIAURAScene(root=Path(root), index=all_ids.index(scene_id), scene_id=scene_id,
                                name=scene["name"], path=Path(root) / prefix, metadata=scene_meta)
        frame = sdk_scene[times.index(timestamp)]
        cloud, sdk_labels = frame.load_lidar_semantic_pair(lidar, stage="motion_compensated")
        if (frame.timestamp_ns != timestamp
                or not np.array_equal(cloud.xyz, points)
                or not np.array_equal(sdk_labels.semantic_id, semantic)
                or not np.array_equal(sdk_labels.instance_id, np.frombuffer(mask, dtype="<u4") >> 16)
                or not np.allclose(frame.load_ego_pose(), odom_from_base, rtol=0, atol=1e-9)
                or len(frame.load_boxes(frame="base_link")) != count):
            raise ValueError("Independent parser and official FZI SDK differ")

    camera_results = {}
    for camera in cameras:
        path = sample["cameras"][camera]
        if relative(path).parts[:-1] != ("camera", camera):
            raise ValueError("Source camera path is attached to another sensor")
        camera_timestamp = sensor_time(path)
        if abs(camera_timestamp - timestamp) > MAX_SKEW_NS or abs(camera_timestamp-lidar_timestamp) > MAX_SKEW_NS:
            raise ValueError("Source camera/LiDAR association exceeds bounded time skew")
        with Image.open(io.BytesIO(take(path, 32 * 1024 * 1024))) as image:
            if image.format != "JPEG" or image.mode != "RGB" or not 0 < image.width * image.height <= 32_000_000:
                raise ValueError("Invalid bounded original RGB camera image")
            image.load()
            size = image.size
            pixels = digest(image.tobytes())
        row, base_from_camera = sensor("camera", camera)
        camera_points = points_in(base_points, np.linalg.inv(base_from_camera))
        projection = finite(row["intrinsics"]["P"], (12,)).reshape(3, 4)
        uv, positive = project_positive_depth(camera_points, projection)
        in_frame = (uv[:, 0] >= 0) & (uv[:, 0] < size[0]) & (uv[:, 1] >= 0) & (uv[:, 1] < size[1])
        if not in_frame.any():
            raise ValueError("Selected LiDAR/camera pair has no projected overlap")
        if frame is not None:
            official = frame.project_lidar_to_camera(lidar, camera, stage="motion_compensated",
                                                     min_depth=0.0)
            if (digest(frame.load_camera(camera).tobytes()) != pixels
                    or not np.array_equal(official["point_indices"], np.flatnonzero(positive))
                    or not np.allclose(official["uv"], uv, rtol=1e-8, atol=1e-7)):
                raise ValueError("Official FZI SDK camera/projected points differ")
        camera_results[camera] = {"path": path, "timestamp_ns": camera_timestamp,
                                  "pixel_sha256": pixels, "size": list(size),
                                  "positive": int(positive.sum()), "in_frame": int(in_frame.sum()),
                                  "projected_sha256": digest(uv.astype("<f8").tobytes())}
    if set(observed) != set(expected):
        raise ValueError("Source manifest has surplus or missing members")
    return {"qualification": "local_fusion_not_source_acquisition_or_production",
            "scene": scene_id, "split": splits[scene_id], "timestamp_ns": timestamp,
            "frame_index": ordinal, "lidar": lidar, "lidar_timestamp_ns": lidar_timestamp,
            "point_count": len(points), "semantic_classes": sorted(np.unique(semantic).tolist()),
            "boxes_3d": count, "cameras": camera_results, "official_sdk_checked": require_sdk,
            "official_sdk_version": "1.0.2" if require_sdk else None,
            "odom_points_sha256": digest(points_in(base_points, odom_from_base).astype("<f8").tobytes()),
            "members": observed, "source_capture": capture}



def write_json(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write("\n")


def prepare(root, capture_path, target, expected_report, manifest, scene, timestamp, cameras, lidar,
            *, require_sdk=True):
    if (target.exists() or target.is_symlink() or expected_report.exists() or manifest.exists()
            or expected_report.resolve() == manifest.resolve()
            or expected_report.resolve().is_relative_to(target.resolve())
            or manifest.resolve().is_relative_to(target.resolve())):
        raise ValueError("Use fresh, separate source and output paths")
    capture_bytes = bounded_file(capture_path, MAX_META)
    capture = read_json(capture_bytes)
    evidence = qualify(root, capture, scene, timestamp, cameras, lidar, require_sdk=require_sdk)
    evidence["source_capture_sha256"] = digest(capture_bytes)
    target.mkdir(mode=0o700)
    created = []
    try:
        for path in evidence["members"]:
            destination = target / path
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(bounded_file(from_root(root, path)))
        (target / "source-capture.json").write_bytes(capture_bytes)
        reopened = qualify(target, capture, scene, timestamp, cameras, lidar, require_sdk=require_sdk)
        reopened["source_capture_sha256"] = digest((target / "source-capture.json").read_bytes())
        if reopened != evidence:
            raise ValueError("Source members changed during preparation")
        mimes = {".jpg": "image/jpeg", ".json": "application/json", ".jsonl": "application/x-ndjson",
                 ".txt": "text/plain", ".parquet": "application/vnd.apache.parquet"}
        entries = [{"path": path, "mimeType": mimes.get(Path(path).suffix, "application/octet-stream")}
                   for path in sorted(evidence["members"])]
        entries.append({"path": "source-capture.json", "mimeType": "application/json"})
        write_json(expected_report, evidence)
        created.append(expected_report)
        write_json(manifest, entries)
        created.append(manifest)
    except Exception:
        shutil.rmtree(target)
        for path in created:
            path.unlink()
        raise
    return evidence


def verify(directory, expected_report, *, require_sdk=True):
    previous = read_json(bounded_file(expected_report, MAX_META))
    capture_bytes = bounded_file(from_root(directory, "source-capture.json"), MAX_META)
    result = qualify(directory, read_json(capture_bytes), previous["scene"], previous["timestamp_ns"],
                     tuple(previous["cameras"]), previous["lidar"], require_sdk=require_sdk)
    result["source_capture_sha256"] = digest(capture_bytes)
    if previous != result:
        raise ValueError("Restored original source or semantic evidence differs")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="operation", required=True)
    prep = sub.add_parser("prepare")
    for name in ("source-root", "capture-manifest", "directory", "report", "manifest"):
        prep.add_argument("--" + name, type=Path, required=True)
    prep.add_argument("--scene", required=True)
    prep.add_argument("--timestamp-ns", type=int, required=True)
    prep.add_argument("--camera", action="append", required=True)
    prep.add_argument("--lidar", required=True)
    replay = sub.add_parser("verify")
    replay.add_argument("--directory", type=Path, required=True)
    replay.add_argument("--expected-report", type=Path, required=True)
    args = parser.parse_args()
    if args.operation == "prepare":
        result = prepare(args.source_root, args.capture_manifest, args.directory, args.report, args.manifest,
                         args.scene, args.timestamp_ns, args.camera, args.lidar)
    else:
        result = verify(args.directory, args.expected_report)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (ImportError, OSError, ValueError, KeyError, TypeError) as error:
        raise SystemExit("FZI-AURA local fusion qualification failed: " + type(error).__name__) from None
