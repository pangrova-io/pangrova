"""Observe only an operator-seeded synthetic fixture on a private read-only FUSE mount.

No mount, credentials, cache activation, source selection or production qualification.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import time

FIXTURE_NAME = "pangrova-acceleration-preflight-v1.bin"
FIXTURE_BYTES = bytes(range(256)) * 16
FIXTURE_SHA256 = hashlib.sha256(FIXTURE_BYTES).hexdigest()
_RANGE_OFFSET = 251
_RANGE_LENGTH = 1031
_FILESYSTEMS = {
    "juicefs-ce": {"fuse.juicefs"},
    "alluxio": {"fuse.alluxio", "fuse.alluxio-fuse"},
}
_MAX_MOUNTINFO_BYTES = 4 * 1024 * 1024


def _unescape(value):
    return re.sub(r"\\(040|011|012|134)", lambda m: chr(int(m.group(1), 8)), value)


def mount_record(data, mount, provider):
    """Demand an exact, unstacked, kernel-read-only provider mount."""
    if provider not in _FILESYSTEMS:
        raise ValueError("Unsupported acceleration provider")
    candidates = []
    for line in data.splitlines():
        left, sep, right = line.partition(" - ")
        fields, tail = left.split(), right.split()
        if not sep or len(fields) < 6 or len(tail) < 3:
            raise ValueError("Malformed kernel mountinfo")
        if _unescape(fields[4]) != mount:
            continue
        mount_options = set(fields[5].split(","))
        super_options = set(tail[2].split(","))
        candidates.append((fields[0], tail[0], mount_options, super_options))
    if len(candidates) != 1:
        raise ValueError("An exact, unstacked mount point is required")
    mount_id, fs_type, mount_options, super_options = candidates[0]
    if not mount_id.isascii() or not mount_id.isdecimal() or fs_type not in _FILESYSTEMS[provider]:
        raise ValueError("Kernel mount type does not match the selected provider")
    if "ro" not in mount_options or "rw" in mount_options:
        raise ValueError("Kernel mount must be read-only")
    if {"allow_other", "allow_root"} & (mount_options | super_options):
        raise ValueError("Shared FUSE access is outside this private qualification")
    return int(mount_id), fs_type


def kernel_mountinfo():
    with open("/proc/self/mountinfo", "rb") as source:
        data = source.read(_MAX_MOUNTINFO_BYTES + 1)
    if len(data) > _MAX_MOUNTINFO_BYTES:
        raise ValueError("Kernel mountinfo exceeds preflight budget")
    return os.fsdecode(data)


def _fd_mount_id(fd):
    with open(f"/proc/self/fdinfo/{fd}", encoding="ascii") as info:
        values = [line.split()[1] for line in info if line.startswith("mnt_id:")]
    if len(values) != 1:
        raise ValueError("Kernel file mount identity is unavailable")
    return int(values[0])


def _private(info):
    if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) & 0o077:
        raise ValueError("Synthetic fixture and root must be private to the effective UID")


def _open_mount(mount):
    """Never traverse a symlink, including ancestor components of the mount."""
    if not mount.startswith("/") or mount == "/" or os.path.normpath(mount) != mount:
        raise ValueError("Use an exact non-root absolute mount path")
    fd = os.open("/", os.O_RDONLY | os.O_DIRECTORY)
    try:
        for part in mount.split("/")[1:]:
            next_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = next_fd
        _private(os.fstat(fd))
        return fd
    except BaseException:
        os.close(fd)
        raise


def read_fixture(root_fd, mount_id, probe="whole"):
    """Read the fixed synthetic whole fixture or its one bounded non-aligned window."""
    if probe not in ("whole", "exact-range"):
        raise ValueError("Unsupported synthetic read probe")
    start = time.monotonic_ns()
    fd = os.open(FIXTURE_NAME, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=root_fd)
    try:
        before = os.fstat(fd)
        if (not stat.S_ISREG(before.st_mode) or before.st_nlink != 1
                or before.st_size != len(FIXTURE_BYTES)):
            raise ValueError("Expected an exact regular synthetic fixture")
        _private(before)
        if _fd_mount_id(fd) != mount_id:
            raise ValueError("Synthetic fixture is on another mount")
        result = bytearray()
        if probe == "exact-range":
            expected = FIXTURE_BYTES[_RANGE_OFFSET:_RANGE_OFFSET + _RANGE_LENGTH]
            while len(result) < len(expected):
                part = os.pread(fd, len(expected) - len(result), _RANGE_OFFSET + len(result))
                if not part:
                    raise ValueError("Synthetic fixture range is truncated")
                result.extend(part)
        else:
            expected = FIXTURE_BYTES
            while len(result) <= len(expected):
                part = os.read(fd, len(expected) + 1 - len(result))
                if not part:
                    break
                result.extend(part)
        after = os.fstat(fd)
        fields = ("st_dev", "st_ino", "st_size", "st_nlink", "st_mtime_ns", "st_ctime_ns")
        if any(getattr(before, f) != getattr(after, f) for f in fields) or result != expected:
            raise ValueError("Synthetic fixture changed or differs from independently known bytes")
        return time.monotonic_ns() - start, (after.st_dev, after.st_ino)
    finally:
        os.close(fd)


def observe(mount, provider, probe="whole"):
    if os.geteuid() == 0:
        raise ValueError("Run only as the dedicated non-root qualification UID")
    mount_id, fs_type = mount_record(kernel_mountinfo(), mount, provider)
    fd = _open_mount(mount)
    try:
        if _fd_mount_id(fd) != mount_id:
            raise ValueError("Opened directory differs from its kernel mount identity")
        before = read_fixture(fd, mount_id, probe)
        after = read_fixture(fd, mount_id, probe)
        if before[1] != after[1] or mount_record(kernel_mountinfo(), mount, provider) != (mount_id, fs_type):
            raise ValueError("Mount or fixture identity changed between reads")
        return {
            "status": "observed-synthetic-mount-read-only",
            "provider": provider, "filesystem_type": fs_type,
            "fixture_sha256": FIXTURE_SHA256,
            "fixture_bytes_per_read": _RANGE_LENGTH if probe == "exact-range" else len(FIXTURE_BYTES),
            "probe": probe, "window_offset": _RANGE_OFFSET if probe == "exact-range" else 0,
            "window_sha256": hashlib.sha256(FIXTURE_BYTES[_RANGE_OFFSET:_RANGE_OFFSET + _RANGE_LENGTH]).hexdigest()
            if probe == "exact-range" else FIXTURE_SHA256,
            "initial_ns": before[0], "repeated_ns": after[0],
            "production_qualified": False,
            "not_proved": ["provider immutable version or authorized range receipt",
                           "actual cache state, provider request count or cold/warm throughput",
                           "tenant authorization or revoke, controller ownership, remote durability",
                           "failure deadlines, restart, production-scale or production activation"],
        }
    finally:
        os.close(fd)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--provider", required=True, choices=sorted(_FILESYSTEMS))
    parser.add_argument("--mount", required=True, type=Path)
    parser.add_argument("--confirm-synthetic-read-only", action="store_true", required=True,
                        help="Operator permits two reads of only the fixed synthetic fixture")
    parser.add_argument("--probe", choices=("whole", "exact-range"), default="whole",
                        help="Two reads of the fixed whole fixture or its fixed non-aligned range")
    args = parser.parse_args()
    print(json.dumps(observe(str(args.mount), args.provider, args.probe), sort_keys=True))


if __name__ == "__main__":
    main()
