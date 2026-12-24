"""Read-only external fixtures for ROS 2 MCAP and camera/LiDAR sample replay."""

from __future__ import annotations

import json
import struct


_STAMP_NS = 1_000_000_000_000_000_000
_HEADER = """
================================================================================
MSG: std_msgs/Header
builtin_interfaces/Time stamp
string frame_id
================================================================================
MSG: builtin_interfaces/Time
int32 sec
uint32 nanosec
"""


def _json(path, body):
    path.write_text(json.dumps(body), encoding="utf-8")


def _stamp(tick, frame_id):
    second, nanos = divmod(_STAMP_NS + tick * 100_000_000, 1_000_000_000)
    return {"stamp": {"sec": second, "nanosec": nanos}, "frame_id": frame_id}


def prepare_mcap(directory):
    from mcap_ros2.writer import Writer

    image_schema = """std_msgs/Header header
uint32 height
uint32 width
string encoding
uint8 is_bigendian
uint32 step
uint8[] data
""" + _HEADER
    joint_schema = """std_msgs/Header header
string[] name
float64[] position
float64[] velocity
float64[] effort
""" + _HEADER
    topics = ["/rgb/image_raw", "/depth/image_raw", "/joint_states"]
    with (directory / "capture.mcap").open("xb") as stream, Writer(stream) as writer:
        image = writer.register_msgdef("sensor_msgs/msg/Image", image_schema)
        joints = writer.register_msgdef("sensor_msgs/msg/JointState", joint_schema)
        for tick in (2, 0, 1):
            header = _stamp(tick, "camera")
            writer.write_message(topics[0], image, {"header": header, "height": 1, "width": 2,
                "encoding": "rgb8", "is_bigendian": 0, "step": 6, "data": [tick, 2, 4, 6, 8, 10]},
                log_time=_STAMP_NS + (2 - tick) * 100 + 1,
                publish_time=_STAMP_NS + tick * 100_000_000 + 40, sequence=tick)
            writer.write_message(topics[1], image, {"header": header, "height": 1, "width": 2,
                "encoding": "16UC1", "is_bigendian": 0, "step": 4,
                "data": list(struct.pack("<HH", 750 + tick, 800 + tick))},
                log_time=_STAMP_NS + (2 - tick) * 100 + 2,
                publish_time=_STAMP_NS + tick * 100_000_000 + 50, sequence=tick)
            writer.write_message(topics[2], joints, {"header": _stamp(tick, "base"),
                "name": ["joint_1"], "position": [tick / 8], "velocity": [], "effort": []},
                log_time=_STAMP_NS + (2 - tick) * 100 + 3,
                publish_time=_STAMP_NS + tick * 100_000_000 + 60, sequence=tick)
    _json(directory / "capture.json", {"container": "capture.mcap", "required_topics": topics,
                                      "capture_clock": "ros-header", "position_unit": "rad"})
    return {"capture.mcap": "application/x-mcap", "capture.json": "application/json"}


def verify_mcap(directory):
    from mcap.reader import make_reader
    from mcap_ros2.decoder import DecoderFactory

    declaration = json.loads((directory / "capture.json").read_text(encoding="utf-8"))
    topics = ["/rgb/image_raw", "/depth/image_raw", "/joint_states"]
    if declaration != {"container": "capture.mcap", "required_topics": topics,
                       "capture_clock": "ros-header", "position_unit": "rad"}:
        raise ValueError("ROS capture metadata does not declare the expected data and clock")
    observed = set()
    with (directory / "capture.mcap").open("rb") as stream:
        reader = make_reader(stream, validate_crcs=True, decoder_factories=[DecoderFactory()])
        if reader.get_header().profile != "ros2":
            raise ValueError("MCAP is not a ROS 2 archive")
        for _, channel, record, message in reader.iter_decoded_messages():
            stamp = message.header.stamp.sec * 1_000_000_000 + message.header.stamp.nanosec
            tick, remainder = divmod(stamp - _STAMP_NS, 100_000_000)
            key = (channel.topic, tick)
            if (channel.topic not in topics or remainder or tick not in (0, 1, 2) or key in observed
                    or record.sequence != tick or record.publish_time <= stamp
                    or record.log_time == stamp or record.log_time == record.publish_time):
                raise ValueError("Conflicting ROS topic, sequence or clock evidence")
            if channel.topic == topics[0]:
                if ((message.encoding, message.width, message.height, message.step) != ("rgb8", 2, 1, 6)
                        or bytes(message.data) != bytes([tick, 2, 4, 6, 8, 10])):
                    raise ValueError("RGB CDR payload does not match the capture event")
            elif channel.topic == topics[1]:
                if ((message.encoding, message.width, message.height, message.step) != ("16UC1", 2, 1, 4)
                        or struct.unpack("<HH", bytes(message.data)) != (750 + tick, 800 + tick)):
                    raise ValueError("Depth CDR payload does not match the capture event")
            elif list(message.name) != ["joint_1"] or list(message.position) != [tick / 8]:
                raise ValueError("Joint telemetry does not match the capture event")
            observed.add(key)
    if observed != {(topic, tick) for topic in topics for tick in range(3)}:
        raise ValueError("The ROS capture is missing a sensor observation")
    return {"topics": len(topics), "messages": len(observed), "clock": "ros-header"}


def prepare_kitti(directory):
    """Generate a tiny KITTI-raw-shaped synchronized drive with a known projection."""
    from PIL import Image

    images = directory / "image_02" / "data"
    points = directory / "velodyne_points" / "data"
    images.mkdir(parents=True)
    points.mkdir(parents=True)
    (directory / "calib_cam_to_cam.txt").write_text(
        "R_rect_00: 1 0 0 0 1 0 0 0 1\nP_rect_02: 8 0 4 0 0 8 4 0 0 0 1 0\n", encoding="ascii")
    (directory / "calib_velo_to_cam.txt").write_text("R: 1 0 0 0 1 0 0 0 1\nT: 0 0 0\n", encoding="ascii")
    manifest = {"calib_cam_to_cam.txt": "text/plain", "calib_velo_to_cam.txt": "text/plain"}
    times = []
    for tick in range(3):
        basename = f"{tick:010d}"
        with Image.new("RGB", (10, 10)) as frame:
            frame.putpixel((4 + tick, 4), (255, 0, 0))
            frame.save(images / (basename + ".png"))
        (points / (basename + ".bin")).write_bytes(struct.pack("<8f", tick / 4, 0, 2, 0.5, 0, 0, -1, 0.25))
        manifest[f"image_02/data/{basename}.png"] = "image/png"
        manifest[f"velodyne_points/data/{basename}.bin"] = "application/octet-stream"
        times.append(_STAMP_NS + tick * 100_000_000)
    _json(directory / "drive.json", {"drive": "synthetic-drive", "timestamp_ns": times})
    return manifest | {"drive.json": "application/json"}


def _calibration(path, fields):
    rows = {}
    for line in path.read_text(encoding="ascii").splitlines():
        name, values = line.split(":", 1)
        if name not in fields or name in rows:
            raise ValueError("Unexpected KITTI calibration field")
        vector = tuple(map(float, values.split()))
        if len(vector) != fields[name]:
            raise ValueError("Invalid KITTI calibration matrix dimensions")
        rows[name] = vector
    if rows.keys() != fields.keys():
        raise ValueError("Incomplete KITTI calibration")
    return rows


def project_positive_depth(points_camera, projection):
    """Project finite positive-depth camera points using a finite 3x4 matrix."""
    import numpy as np

    points_camera = np.asarray(points_camera, dtype=np.float64)
    projection = np.asarray(projection, dtype=np.float64)
    if (points_camera.ndim != 2 or points_camera.shape[1] != 3
            or projection.shape != (3, 4) or not np.isfinite(points_camera).all()
            or not np.isfinite(projection).all()):
        raise ValueError("Invalid camera points or projection matrix")
    positive = points_camera[:, 2] > 0
    visible = points_camera[positive]
    projected = (projection @ np.column_stack((visible, np.ones(len(visible)))).T).T
    if not np.isfinite(projected).all() or np.any(projected[:, 2] <= 0):
        raise ValueError("Positive camera depth has invalid homogeneous projection")
    return projected[:, :2] / projected[:, 2:3], positive


def verify_kitti(directory):
    import numpy as np
    from PIL import Image

    manifest = json.loads((directory / "drive.json").read_text(encoding="utf-8"))
    if manifest != {"drive": "synthetic-drive", "timestamp_ns": [_STAMP_NS + i * 100_000_000 for i in range(3)]}:
        raise ValueError("Unexpected KITTI drive ID or nanosecond timestamps")
    cam = _calibration(directory / "calib_cam_to_cam.txt", {"R_rect_00": 9, "P_rect_02": 12})
    velo = _calibration(directory / "calib_velo_to_cam.txt", {"R": 9, "T": 3})
    transform = np.asarray(velo["R"]).reshape(3, 3)
    rect = np.asarray(cam["R_rect_00"]).reshape(3, 3)
    projection = np.asarray(cam["P_rect_02"]).reshape(3, 4)
    rejected = 0
    for tick in range(3):
        basename = f"{tick:010d}"
        points = np.fromfile(directory / "velodyne_points" / "data" / (basename + ".bin"), dtype="<f4")
        if len(points) != 8:
            raise ValueError("Incomplete KITTI XYZI records")
        cloud = points.reshape(-1, 4)[:, :3]
        camera = (rect @ ((transform @ cloud.T).T + np.asarray(velo["T"])).T).T
        coordinates, positive = project_positive_depth(camera, projection)
        rejected += len(camera) - int(positive.sum())
        coordinates = coordinates.tolist()
        with Image.open(directory / "image_02" / "data" / (basename + ".png")) as frame:
            if coordinates != [[4.0 + tick, 4.0]] or frame.getpixel((4 + tick, 4)) != (255, 0, 0):
                raise ValueError("Projected LiDAR point does not match the left-camera reference pixel")
    return {"frames": 3, "projected_points": 3, "behind_camera": rejected}


def prepare_nuscenes(directory):
    """Generate synthetic nuScenes-shaped sample data, poses and annotation references."""
    from PIL import Image

    samples = directory / "samples"
    samples.mkdir()
    with Image.new("RGB", (8, 8), (20, 30, 40)) as camera:
        camera.save(samples / "front.jpg")
    points = [(2.0, 0.0, 1.0, 128.0, 0.0), (4.0, 0.0, 1.0, 64.0, 1.0)]
    (samples / "top.bin").write_bytes(b"".join(struct.pack("<5f", *row) for row in points))
    data_root = directory / "v1.0-synthetic"
    data_root.mkdir()
    epoch_us = _STAMP_NS // 1000
    sample_data = [
        {"token": "cam-1", "sample_token": "sample-1", "ego_pose_token": "pose-1",
         "calibrated_sensor_token": "cam-cal", "filename": "samples/front.jpg", "is_key_frame": True,
         "timestamp": epoch_us},
        {"token": "lidar-1", "sample_token": "sample-1", "ego_pose_token": "pose-1",
         "calibrated_sensor_token": "lidar-cal", "filename": "samples/top.bin", "is_key_frame": True,
         "timestamp": epoch_us + 2500},
    ]
    rotation = [1.0, 0.0, 0.0, 0.0]
    tables = {
        "sample": [{"token": "sample-1", "timestamp": epoch_us, "scene_token": "scene-1"}],
        "sample_data": sample_data,
        "ego_pose": [{"token": "pose-1", "translation": [100, 4, 0], "rotation": rotation}],
        "calibrated_sensor": [{"token": "cam-cal", "translation": [0, 0, 0], "rotation": rotation},
                              {"token": "lidar-cal", "translation": [1, 0, 0], "rotation": rotation}],
        "sample_annotation": [{"token": "ann-1", "sample_token": "sample-1", "instance_token": "object-1",
                               "translation": [103, 4, 1], "size": [1, 1, 1], "rotation": rotation}],
    }
    for name, items in tables.items():
        _json(data_root / (name + ".json"), items)
    return {"samples/front.jpg": "image/jpeg", "samples/top.bin": "application/octet-stream"} | {
        f"v1.0-synthetic/{name}.json": "application/json" for name in tables}


def _token_table(directory, name):
    source = json.loads((directory / (name + ".json")).read_text(encoding="utf-8"))
    table = {row["token"]: row for row in source}
    if len(table) != len(source):
        raise ValueError("Duplicate nuScenes token")
    return table


def verify_nuscenes(directory):
    from PIL import Image

    data = directory / "v1.0-synthetic"
    sample = _token_table(data, "sample")["sample-1"]
    streams = _token_table(data, "sample_data")
    cameras, lidar = streams["cam-1"], streams["lidar-1"]
    if (sample["scene_token"] != "scene-1" or any(
            leaf["sample_token"] != sample["token"] or not leaf["is_key_frame"] for leaf in (cameras, lidar))
            or (cameras["filename"], lidar["filename"]) != ("samples/front.jpg", "samples/top.bin")):
        raise ValueError("nuScenes keyframe join is not tied to one sample")
    delta = lidar["timestamp"] - cameras["timestamp"]
    if cameras["timestamp"] != sample["timestamp"] or delta != 2_500:
        raise ValueError("nuScenes camera/LiDAR time offset differs in microseconds")
    with Image.open(directory / cameras["filename"]) as frame:
        if frame.format != "JPEG" or frame.size != (8, 8):
            raise ValueError("Invalid independent camera decode")
        frame.load()
    points = list(struct.iter_unpack("<5f", (directory / lidar["filename"]).read_bytes()))
    if len(points) != 2:
        raise ValueError("Invalid nuScenes XYZIR point records")
    ego = _token_table(data, "ego_pose")[lidar["ego_pose_token"]]
    sensor = _token_table(data, "calibrated_sensor")[lidar["calibrated_sensor_token"]]
    annotation = _token_table(data, "sample_annotation")["ann-1"]
    if (ego["rotation"] != [1, 0, 0, 0] or sensor["rotation"] != [1, 0, 0, 0]
            or annotation["sample_token"] != sample["token"] or annotation["instance_token"] != "object-1"):
        raise ValueError("This synthetic fixture requires the exact identity rotations and label binding")
    globally_located = [sum(values) for values in zip(points[0][:3], ego["translation"], sensor["translation"])]
    if globally_located != annotation["translation"]:
        raise ValueError("Sensor-to-ego-to-global position does not match the annotation")
    return {"scenes": 1, "camera_lidar_pairs": 1, "labelled_objects": 1, "sensor_offset_us": delta}
