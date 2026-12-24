"""External producer-declared RGB-D clock and frame qualification.

A pinned independent mapping manifest is checked against existing SQL scalar
observation descriptors. No clock estimation, coordinate conversion, calibration
fitting, or access control is implemented here.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import re
from types import MappingProxyType
from typing import Mapping

from rgbd_metadata import nonnegative_i64, require_intrinsics

PROVENANCE_COLUMNS = ("capture_version", "raw_time_ns", "raw_clock", "clock_segment",
                      "clock_correction_version", "clock_offset_ns", "aligned_clock",
                      "calibration_version", "sensor_frame", "coordinate_frame", "coordinate_unit",
                      "axes", "pose_version", "transform_version", "normalization_sha256")
_MAX_BYTES = 4 * 1024 * 1024
_MAX_MAPPINGS = 4096
_AXIS_FAMILY = dict(right=0, left=0, east=0, west=0, forward=1, backward=1,
                    north=1, south=1, up=2, down=2)


def _identity(value):
    return type(value) is str and re.fullmatch(r"[A-Za-z0-9_.:/-]{1,160}", value) is not None


def _signed_ns(value):
    return type(value) is int and -(1 << 63) <= value < (1 << 63)


def _interval(start, stop, *, signed=False):
    predicate = _signed_ns if signed else nonnegative_i64
    if not predicate(start) or not predicate(stop) or start >= stop:
        raise ValueError("Expected a nonempty signed-int64 half-open validity interval")


def _identities(*values):
    if not all(_identity(value) for value in values):
        raise ValueError("Expected explicit bounded immutable normalization identities")


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate normalization manifest key")
        result[key] = value
    return result


def _axes(value):
    # Explicit three oriented orthogonal families, in producer-supplied order.
    if type(value) is not str:
        return False
    axes = value.split(",")
    return len(axes) == 3 and {_AXIS_FAMILY.get(axis) for axis in axes} == {0, 1, 2}


@dataclass(frozen=True)
class ClockMapping:
    episode_id: str
    camera_id: str
    capture_version: str
    raw_clock: str
    clock_segment: str
    clock_correction_version: str
    aligned_clock: str
    raw_start_ns: int
    raw_stop_ns: int
    clock_offset_ns: int

    def __post_init__(self):
        _identities(*self.key, self.aligned_clock)
        _interval(self.raw_start_ns, self.raw_stop_ns, signed=True)
        if (not _signed_ns(self.clock_offset_ns)
                or not nonnegative_i64(self.raw_start_ns + self.clock_offset_ns)
                or not nonnegative_i64(self.raw_stop_ns - 1 + self.clock_offset_ns)):
            raise ValueError("Clock mapping yields negative or overflowing aligned nanoseconds")

    @property
    def key(self):
        return (self.episode_id, self.camera_id, self.capture_version, self.raw_clock,
                self.clock_segment, self.clock_correction_version)


@dataclass(frozen=True)
class Calibration:
    episode_id: str
    camera_id: str
    capture_version: str
    aligned_clock: str
    calibration_version: str
    sensor_frame: str
    sensor_unit: str
    sensor_axes: str
    coordinate_frame: str
    coordinate_unit: str
    axes: str
    pose_version: str
    transform_version: str
    calibration_start_ns: int
    calibration_stop_ns: int
    transform_start_ns: int
    transform_stop_ns: int
    width: int
    height: int
    intrinsics_mpx: tuple[int, int, int, int]

    def __post_init__(self):
        _identities(*self.key, self.sensor_frame, self.coordinate_frame, self.pose_version,
                    self.transform_version)
        _interval(self.calibration_start_ns, self.calibration_stop_ns)
        _interval(self.transform_start_ns, self.transform_stop_ns)
        if (any(type(unit) is not str or unit not in ("m", "cm", "mm", "deg")
                for unit in (self.sensor_unit, self.coordinate_unit)) or not _axes(self.sensor_axes)
                or not _axes(self.axes)):
            raise ValueError("Coordinate frame requires explicit units and oriented axes")
        require_intrinsics(self.width, self.height, self.intrinsics_mpx)
        object.__setattr__(self, "intrinsics_mpx", tuple(self.intrinsics_mpx))

    @property
    def key(self):
        return (self.episode_id, self.camera_id, self.capture_version, self.aligned_clock,
                self.calibration_version, self.pose_version, self.transform_version)


@dataclass(frozen=True)
class NormalizedObservation:
    normalization_sha256: str
    raw_time_ns: int
    aligned_time_ns: int
    clock: ClockMapping
    calibration: Calibration


@dataclass(frozen=True, init=False)
class NormalizationManifest:
    sha256: str
    clocks: Mapping[tuple[str, ...], ClockMapping]
    calibrations: Mapping[tuple[str, ...], Calibration]

    def __init__(self, data, trusted_sha256):
        if (type(data) is not bytes or not 0 < len(data) <= _MAX_BYTES
                or type(trusted_sha256) is not str or re.fullmatch("[0-9a-f]{64}", trusted_sha256) is None
                or hashlib.sha256(data).hexdigest() != trusted_sha256):
            raise ValueError("Normalization manifest does not match its independent SHA-256 or size bound")
        body = json.loads(data, object_pairs_hook=_unique_pairs)
        if (type(body) is not dict or set(body) != {"contract", "clocks", "calibrations"}
                or body["contract"] != "rgbd-producer-normalization-v1"):
            raise ValueError("Unknown normalization manifest contract")
        object.__setattr__(self, "sha256", trusted_sha256)
        object.__setattr__(self, "clocks", self._mappings(body["clocks"], ClockMapping))
        object.__setattr__(self, "calibrations", self._mappings(body["calibrations"], Calibration))

    @classmethod
    def from_bytes(cls, data, trusted_sha256):
        return cls(data, trusted_sha256)

    @classmethod
    def from_path(cls, path, trusted_sha256):
        with path.open("rb") as source:
            return cls.from_bytes(source.read(_MAX_BYTES + 1), trusted_sha256)

    @staticmethod
    def _mappings(rows, model):
        if type(rows) is not list or not 1 <= len(rows) <= _MAX_MAPPINGS:
            raise ValueError("Normalization manifest mappings exceed their bounded roster")
        result = {}
        for row in rows:
            try:
                mapping = model(**row)
            except TypeError as exc:
                raise ValueError("Malformed normalization mapping") from exc
            if mapping.key in result:
                raise ValueError("Duplicate normalization mapping scope and version")
            result[mapping.key] = mapping
        return MappingProxyType(result)

    def verify(self, row):
        if row.get("normalization_sha256") != self.sha256 or any(name not in row for name in PROVENANCE_COLUMNS):
            raise ValueError("Observation does not bind the complete fixed normalization manifest")
        scope = tuple(row.get(name) for name in ("episode_id", "camera_id", "capture_version"))
        clock_key = (*scope, row["raw_clock"], row["clock_segment"], row["clock_correction_version"])
        calibration_key = (*scope, row["aligned_clock"], row["calibration_version"],
                           row["pose_version"], row["transform_version"])
        _identities(*clock_key, *calibration_key)
        clock, calibration = self.clocks.get(clock_key), self.calibrations.get(calibration_key)
        if clock is None or calibration is None:
            raise ValueError("Observation clock or calibration is outside its exact capture scope")
        raw, aligned = row["raw_time_ns"], row.get("timestamp_ns")
        offset = row["clock_offset_ns"]
        if (not _signed_ns(raw) or not _signed_ns(offset) or not nonnegative_i64(aligned)
                or not clock.raw_start_ns <= raw < clock.raw_stop_ns
                or clock.clock_offset_ns != offset or raw + offset != aligned or clock.aligned_clock != row["aligned_clock"]):
            raise ValueError("Observation differs from its fixed raw clock, segment or alignment")
        if (not calibration.calibration_start_ns <= aligned < calibration.calibration_stop_ns
                or not calibration.transform_start_ns <= aligned < calibration.transform_stop_ns):
            raise ValueError("Observation falls outside its calibration or transform validity")
        names = ("sensor_frame", "coordinate_frame", "coordinate_unit", "axes", "pose_version", "transform_version")
        if (any(row[name] != getattr(calibration, name) for name in names)
                or (row.get("width"), row.get("height")) != (calibration.width, calibration.height)
                or tuple(row.get(name) for name in ("fx_mpx", "fy_mpx", "cx_mpx", "cy_mpx")) != calibration.intrinsics_mpx):
            raise ValueError("Observation differs from its fixed frame, units, axes, pose or intrinsics")
        return NormalizedObservation(self.sha256, raw, aligned, clock, calibration)
