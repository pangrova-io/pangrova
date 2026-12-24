"""Read synchronized RGB-D and inertial samples from one frozen training projection."""

from contextlib import contextmanager
from dataclasses import dataclass
import struct

from pangrova.dataset import DatasetRangeRequest
from pangrova.dataset_client import iter_dataset_range
from rgbd_episode import COLUMNS, RGBDFrame, read_frame
from rgbd_metadata import nonnegative_i64, require_intrinsics, require_telemetry
from rgbd_normalization import NormalizationManifest, NormalizedObservation, PROVENANCE_COLUMNS

SENSORS = ("frame_id", "camera_id", "label", "action_code", "joint_millirad",
           "ax_mm_s2", "ay_mm_s2", "az_mm_s2", "gx_mrad_s", "gy_mrad_s", "gz_mrad_s",
           "fx_mpx", "fy_mpx", "cx_mpx", "cy_mpx")
OBSERVATION_COLUMNS = COLUMNS + SENSORS
NORMALIZED_OBSERVATION_COLUMNS = OBSERVATION_COLUMNS + PROVENANCE_COLUMNS


@dataclass(frozen=True)
class Observation:
    frame: RGBDFrame
    frame_id: int
    camera_id: str
    label: str
    action_code: int
    joint_millirad: int
    acceleration_mm_s2: tuple[int, int, int]
    angular_velocity_mrad_s: tuple[int, int, int]
    intrinsics_mpx: tuple[int, int, int, int]
    normalization: NormalizedObservation | None = None

    def center_feature(self):
        """A deterministic four-component feature at the calibrated principal point."""
        _, _, cx, cy = self.intrinsics_mpx
        pixel = (cy // 1000) * self.frame.width + cx // 1000
        depth, = struct.unpack_from("<H", self.frame.depth_mm_le, 2 * pixel)
        return (*self.frame.rgb8[3 * pixel:3 * pixel + 3], depth)


def observation(files, space, row, *, normalization=None):
    """Reject incomplete telemetry or invalid calibration before requesting media."""
    frame_id, camera, label, action, joint, *values = (row.get(name) for name in SENSORS)
    if (not nonnegative_i64(frame_id)
            or not all(type(value) is str and value.strip() for value in (camera, label))):
        raise ValueError("Missing or invalid synchronized observation identity")
    require_telemetry(action, joint, values[:6])
    require_intrinsics(row.get("width"), row.get("height"), values[6:])
    provenance = None
    if normalization is not None or any(name in row for name in PROVENANCE_COLUMNS):
        if not isinstance(normalization, NormalizationManifest):
            raise ValueError("An exact independent normalization manifest is required for provenance-bearing rows")
        provenance = normalization.verify(row)
    frame = read_frame(files, space, *(row[name] for name in COLUMNS))
    return Observation(frame, frame_id, camera, label, action, joint, tuple(values[:3]),
                       tuple(values[3:6]), tuple(values[6:]), provenance)


@contextmanager
def observations(factory, files, space, request, *, normalization=None):
    """Keep one projected Arrow batch and one verified media frame live while iterating."""
    if normalization is not None and not isinstance(normalization, NormalizationManifest):
        raise ValueError("An exact independent normalization manifest is required")
    expected = NORMALIZED_OBSERVATION_COLUMNS if normalization is not None else OBSERVATION_COLUMNS
    if not isinstance(request, DatasetRangeRequest) or request.columns != expected:
        raise ValueError("An exact synchronized observation projection is required")
    with iter_dataset_range(factory, request) as batches:
        def stream():
            for start, _, batch in batches:
                columns = [batch.column(name) for name in expected]
                for ordinal, cells in enumerate(zip(*columns), start):
                    row = {name: cell.as_py() for name, cell in zip(expected, cells)}
                    yield ordinal, observation(files, space, row, normalization=normalization)
        rows = stream()
        try:
            yield rows
        finally:
            rows.close()


def _table_name(parts):
    if (not isinstance(parts, (tuple, list)) or len(parts) != 3
            or not all(type(part) is str and part.strip() and part.isprintable() for part in parts)):
        raise ValueError("Use catalog, schema and table as separate names")
    return ".".join('"' + part.replace('"', '""') + '"' for part in parts)


def _feature(values):
    if (not isinstance(values, (list, tuple)) or len(values) != 4
            or any(type(value) is not int or not 0 <= value <= limit
                   for value, limit in zip(values, (255, 255, 255, 65535)))):
        raise ValueError("Expected an RGB8 and uint16 depth feature")
    return tuple(map(float, values))


def insert_features(client, table, features):
    """Write a single bounded batch to a dedicated Lance table for this Dataset version."""
    if not isinstance(features, dict) or not 1 <= len(features) <= 256:
        raise ValueError("Expected one to 256 frame features")
    values = []
    for frame_id, feature in features.items():
        if type(frame_id) is not int or not 0 <= frame_id < (1 << 63):
            raise ValueError("Invalid frame identity")
        values.extend((frame_id, *_feature(feature)))
    tuples = ", ".join("(?, ARRAY[?, ?, ?, ?])" for _ in features)
    return client.execute_update(f"INSERT INTO {_table_name(table)} (frame_id, embedding) VALUES {tuples}", values)


def nearest_frames(client, table, feature, count):
    """Return the query identity and up to count (frame_id, L2 distance) pairs."""
    if type(count) is not int or not 1 <= count <= 256:
        raise ValueError("Expected a neighbor count from one to 256")
    vector = _feature(feature)
    distance = "l2_distance(embedding, ARRAY[?, ?, ?, ?])"
    sql = f"SELECT frame_id, {distance} FROM {_table_name(table)} ORDER BY {distance} ASC LIMIT ?"
    with client.submit(sql, (*vector, *vector, count)) as query, query.batches() as stream:
        results = []
        for batch in stream:
            if batch.num_columns != 2 or len(results) + batch.num_rows > count:
                raise ValueError("Invalid feature result shape")
            results.extend((key.as_py(), value.as_py()) for key, value in zip(*batch.columns))
        return query.query_id, results
