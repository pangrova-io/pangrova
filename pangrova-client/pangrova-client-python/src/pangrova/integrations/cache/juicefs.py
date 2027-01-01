"""JuiceFS CE read-only mount replica adapter.

This adapter never invokes the ``juicefs`` binary, creates or mounts a
filesystem, writes replica data, or claims JuiceFS behavior from local tests.
It requires an injected verified :class:`MountQualification` for the exact
JuiceFS CE provider/version and private kernel-read-only ``fuse.juicefs`` mount,
plus a live :class:`MountProbe`. Real FUSE/Kubernetes mounts remain external
validation.
"""
from __future__ import annotations

from .replica import MountProbe, MountQualification, ReadOnlyReplicaCache, _DEFAULT_MAX_ENTRY

JUICEFS_CE_FILESYSTEM_TYPES = frozenset({"fuse.juicefs"})


class JuiceFSReadOnlyReplicaCache(ReadOnlyReplicaCache):
    """Fail-closed pre-seeded read-only replica on a qualified JuiceFS CE mount."""

    kind = "JUICEFS"
    provider = "JUICEFS"
    filesystem_types = JUICEFS_CE_FILESYSTEM_TYPES

    def __init__(self, qualification: MountQualification, probe: MountProbe, *,
                 max_entry_bytes: int = _DEFAULT_MAX_ENTRY):
        super().__init__(qualification, probe, max_entry_bytes=max_entry_bytes)


__all__ = ["JUICEFS_CE_FILESYSTEM_TYPES", "JuiceFSReadOnlyReplicaCache"]
