"""Fail-closed read-only mount replica provider for authorized media cache.

A replica mount is admitted only with an injected, verified
:class:`MountQualification` and a live :class:`MountProbe`. Qualification pins
the exact provider, provider version, canonical private mount path, kernel
read-only flag, filesystem type and mount id. Every replica read re-observes
the live mount, refuses symlinks and unstable/private POSIX identities, and
verifies bounded exact length and SHA-256 before returning bytes. Any mismatch,
unmount or tamper falls back to the original authorized SDK loader.

The provider never creates, writes, repairs, locks, unlinks or chmods anything
on the mount: it only traverses with ``O_NOFOLLOW`` and opens replica entries
``O_RDONLY``. Replica entries are pre-seeded externally and named
``<ExactFileIdentity.cache_key>.bin`` directly under the private mount.

Real JuiceFS CE / Alluxio FUSE mounts, kernel mountinfo probes, Kubernetes
deployments, provider versions, revocation and performance remain external
validation. The local unit tests only simulate a mount qualification/probe over
temporary directories; they do not prove real JuiceFS or Alluxio behavior.
"""
from __future__ import annotations

import os
import stat
from dataclasses import dataclass
from hashlib import sha256
from typing import Protocol, runtime_checkable

from ...errors import ProtocolError
from ._contract import (AuthorizationCheck, BoundedVerifiedHandle, ExactFileIdentity, Loader,
                        VerifiedHandle, authorize_then)

_CHUNK = 64 * 1024
_DEFAULT_MAX_ENTRY = 64 * 1024 * 1024
_LONG_MAX = (1 << 63) - 1
_FILESYSTEMS = {
    "JUICEFS": frozenset({"fuse.juicefs"}),
    "ALLUXIO": frozenset({"fuse.alluxio", "fuse.alluxio-fuse"}),
}
_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)
_DIRECTORY = getattr(os, "O_DIRECTORY", 0)
_CLOEXEC = getattr(os, "O_CLOEXEC", 0)
_NONBLOCK = getattr(os, "O_NONBLOCK", 0)


class _ReplicaMiss(Exception):
    """The replica cannot prove an exact qualified read; fall back to the loader."""


def _canonical_text(value: object, name: str, maximum: int = 4096) -> str:
    if (type(value) is not str or not value or len(value.encode("utf-8")) > maximum
            or "\x00" in value or value.strip() != value):
        raise ValueError(f"{name} must be one bounded canonical identity")
    return value


def _mount_path(value: object) -> str:
    if (type(value) is not str or not value.startswith("/") or value == "/"
            or os.path.normpath(value) != value
            or any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in value)):
        raise ValueError("Use an exact normalized non-root absolute mount path")
    return value


@dataclass(frozen=True, slots=True)
class MountQualification:
    """Injected exact facts proven by a separate mount qualification probe.

    ``read_only`` and ``private`` must be literal ``True``; an unqualified or
    generic writable/shared mount cannot be represented by this value.
    """

    provider: str
    provider_version: str
    mount: str
    filesystem_type: str
    read_only: bool
    private: bool
    mount_id: int

    def __post_init__(self) -> None:
        if type(self.provider) is not str or self.provider not in _FILESYSTEMS:
            raise ValueError("Unsupported acceleration provider")
        _canonical_text(self.provider_version, "provider_version", 256)
        _mount_path(self.mount)
        if (type(self.filesystem_type) is not str
                or self.filesystem_type not in _FILESYSTEMS[self.provider]):
            raise ValueError("Kernel mount type does not match the selected provider")
        if self.read_only is not True:
            raise ValueError("Kernel mount must be read-only")
        if self.private is not True:
            raise ValueError("Replica mount must be private to the effective UID")
        if type(self.mount_id) is not int or not 0 <= self.mount_id <= _LONG_MAX:
            raise ValueError("Mount identity must be a nonnegative kernel mount id")


@dataclass(frozen=True, slots=True)
class MountObservation:
    """Live observed mount facts returned by an injected MountProbe."""

    provider: str
    provider_version: str
    mount: str
    filesystem_type: str
    read_only: bool
    private: bool
    mount_id: int
    root_device: int
    root_inode: int

    def __post_init__(self) -> None:
        if type(self.provider) is not str or self.provider not in _FILESYSTEMS:
            raise ValueError("Unsupported acceleration provider")
        _canonical_text(self.provider_version, "provider_version", 256)
        _mount_path(self.mount)
        if (type(self.filesystem_type) is not str
                or self.filesystem_type not in _FILESYSTEMS[self.provider]):
            raise ValueError("Kernel mount type does not match the selected provider")
        if self.read_only is not True or self.private is not True:
            raise ValueError("Observed replica mount must be read-only and private")
        if type(self.mount_id) is not int or not 0 <= self.mount_id <= _LONG_MAX:
            raise ValueError("Mount identity must be a nonnegative kernel mount id")
        if (type(self.root_device) is not int or self.root_device < 0
                or type(self.root_inode) is not int or self.root_inode < 0):
            raise ValueError("Observed root device and inode identities are required")

    def matches(self, qualification: MountQualification) -> bool:
        return (isinstance(qualification, MountQualification)
                and (self.provider, self.provider_version, self.mount, self.filesystem_type,
                     self.read_only, self.private, self.mount_id)
                == (qualification.provider, qualification.provider_version, qualification.mount,
                    qualification.filesystem_type, qualification.read_only, qualification.private,
                    qualification.mount_id))


@runtime_checkable
class MountProbe(Protocol):
    """Live verification injected by the deployment qualification owner."""

    def observe(self, qualification: MountQualification) -> MountObservation: ...


def _open_mount_root(mount: str) -> int:
    """Open every component of an exact absolute mount without following links."""
    _mount_path(mount)
    flags = os.O_RDONLY | _DIRECTORY
    fd = os.open("/", flags)
    try:
        for part in mount.split("/")[1:]:
            if part in ("", ".", ".."):
                raise _ReplicaMiss("Replica mount path is not canonical")
            next_fd = os.open(part, flags | _NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = next_fd
        return fd
    except BaseException:
        os.close(fd)
        raise


def _require_private(info: os.stat_result) -> None:
    if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) & 0o077:
        raise _ReplicaMiss("Replica mount and entries must be private to the effective UID")


class ReadOnlyReplicaCache:
    """Base provider for a pre-seeded, verified read-only provider mount."""

    kind = ""
    provider = ""
    filesystem_types: frozenset[str] = frozenset()
    available = True

    def __init__(self, qualification: MountQualification, probe: MountProbe, *,
                 max_entry_bytes: int = _DEFAULT_MAX_ENTRY):
        if not isinstance(qualification, MountQualification):
            raise TypeError("An injected verified mount qualification is required")
        if qualification.provider != self.provider:
            raise ValueError("Mount qualification provider differs from this adapter")
        if qualification.filesystem_type not in self.filesystem_types:
            raise ValueError("Mount qualification filesystem type differs from this adapter")
        if not callable(getattr(probe, "observe", None)):
            raise TypeError("An injected live mount probe is required")
        if type(max_entry_bytes) is not int or not 0 < max_entry_bytes <= _DEFAULT_MAX_ENTRY:
            raise ValueError("Replica entry bound must be positive and bounded")
        self.qualification = qualification
        self.probe = probe
        self.max_entry_bytes = max_entry_bytes
        self.provider_version = qualification.provider_version
        self.hits = 0
        self.misses = 0
        self.failures = 0
        try:
            self._verify_mount()
        except Exception as exc:
            raise ValueError(f"Replica mount qualification is not live for {self.kind}") from exc

    @property
    def version(self) -> str:
        return f"{self.kind.lower()}-readonly-replica-v1"

    def diagnostic(self) -> str:
        qualification = self.qualification
        return (f"Media cache {self.kind} read-only replica {qualification.provider} "
                f"{qualification.provider_version} mount={qualification.mount} "
                f"filesystem={qualification.filesystem_type} read_only=True private=True "
                f"max={self.max_entry_bytes}")

    def _observe(self) -> MountObservation:
        try:
            observation = self.probe.observe(self.qualification)
        except Exception as exc:
            raise _ReplicaMiss("Replica mount probe could not observe the qualified mount") from exc
        if not isinstance(observation, MountObservation) or not observation.matches(self.qualification):
            raise _ReplicaMiss("Live replica mount differs from its injected qualification")
        return observation

    def _verify_mount(self) -> MountObservation:
        observation = self._observe()
        root_fd = _open_mount_root(self.qualification.mount)
        try:
            info = os.fstat(root_fd)
            if (not stat.S_ISDIR(info.st_mode)
                    or info.st_dev != observation.root_device
                    or info.st_ino != observation.root_inode):
                raise _ReplicaMiss("Replica mount root differs from its observed qualification")
            _require_private(info)
            return observation
        finally:
            os.close(root_fd)

    def _load_replica(self, identity: ExactFileIdentity) -> bytes:
        if identity.length > self.max_entry_bytes:
            raise _ReplicaMiss("Replica entry exceeds the bounded read budget")
        observation = self._observe()
        root_fd = _open_mount_root(self.qualification.mount)
        try:
            root_info = os.fstat(root_fd)
            if (not stat.S_ISDIR(root_info.st_mode)
                    or root_info.st_dev != observation.root_device
                    or root_info.st_ino != observation.root_inode):
                raise _ReplicaMiss("Opened replica root differs from the observed mount")
            _require_private(root_info)
            name = identity.cache_key + ".bin"
            flags = os.O_RDONLY | _NOFOLLOW | _CLOEXEC | _NONBLOCK
            try:
                fd = os.open(name, flags, dir_fd=root_fd)
            except OSError as exc:
                raise _ReplicaMiss("Replica entry is absent or cannot be opened safely") from exc
            try:
                before = os.fstat(fd)
                if (not stat.S_ISREG(before.st_mode) or before.st_nlink != 1
                        or before.st_size != identity.length):
                    raise _ReplicaMiss("Replica entry differs from the exact identity extent")
                _require_private(before)
                chunks = []
                remaining = identity.length
                while remaining:
                    block = os.read(fd, min(_CHUNK, remaining))
                    if not block:
                        raise _ReplicaMiss("Replica entry is truncated")
                    chunks.append(block)
                    remaining -= len(block)
                if os.read(fd, 1):
                    raise _ReplicaMiss("Replica entry is longer than its exact extent")
                after = os.fstat(fd)
                fields = ("st_dev", "st_ino", "st_size", "st_nlink", "st_mtime_ns", "st_ctime_ns")
                if any(getattr(before, field) != getattr(after, field) for field in fields):
                    raise _ReplicaMiss("Replica entry changed during the bounded read")
                data = b"".join(chunks)
                if sha256(data).hexdigest() != identity.sha256:
                    raise _ReplicaMiss("Replica entry digest differs from the exact identity")
                if self._observe() != observation:
                    raise _ReplicaMiss("Replica mount identity changed during the bounded read")
                return data
            finally:
                os.close(fd)
        finally:
            os.close(root_fd)

    def read(self, identity: ExactFileIdentity, loader: Loader,
             authorize: AuthorizationCheck) -> VerifiedHandle:
        if not isinstance(identity, ExactFileIdentity):
            raise ValueError("A media cache read requires one exact file identity")
        if not callable(loader) or not callable(authorize):
            raise ValueError("A media cache read requires its original loader and authorization check")
        authorize(identity)
        replica = None
        try:
            replica = self._load_replica(identity)
        except (_ReplicaMiss, OSError, ValueError, ProtocolError):
            self.failures += 1
        if replica is not None:
            authorize(identity)
            self.hits += 1
            return BoundedVerifiedHandle(identity, replica, authorize)
        self.misses += 1
        authorize(identity)
        data = authorize_then(identity, authorize, lambda: loader(identity))
        authorize(identity)
        return BoundedVerifiedHandle(identity, data, authorize)
