"""Shared scalar metadata contract for the existing RGB-D and LeRobot examples.

This validates a producer's already aligned event time and millimetre/milliradian/
millipixel fields. It does not estimate clock offsets or transform coordinate frames.
"""

_MAX_I64 = (1 << 63) - 1
_MIN_I32 = -(1 << 31)
_MAX_I32 = (1 << 31) - 1


def nonnegative_i64(value):
    return type(value) is int and 0 <= value <= _MAX_I64


def _i32(value):
    return type(value) is int and _MIN_I32 <= value <= _MAX_I32


def require_telemetry(action_code, joint_millirad, imu):
    """Validate six integer acceleration (mm/s²) and angular velocity (mrad/s) values."""
    if (type(imu) not in (tuple, list) or len(imu) != 6
            or not all(_i32(value) for value in (action_code, joint_millirad, *imu))):
        raise ValueError("Missing or invalid synchronized int32 telemetry")


def require_intrinsics(width, height, intrinsics_mpx):
    """Require positive focal lengths and a half-open principal point in millipixels."""
    if (type(width) is not int or type(height) is not int or min(width, height) <= 0
            or type(intrinsics_mpx) not in (tuple, list) or len(intrinsics_mpx) != 4
            or not all(_i32(value) for value in intrinsics_mpx)):
        raise ValueError("Invalid millipixel camera calibration")
    fx, fy, cx, cy = intrinsics_mpx
    if min(fx, fy) <= 0 or not 0 <= cx < width * 1000 or not 0 <= cy < height * 1000:
        raise ValueError("Invalid millipixel camera calibration")
