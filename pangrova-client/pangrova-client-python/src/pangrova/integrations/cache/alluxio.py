"""Alluxio read-only mount replica adapter.

This adapter never starts or configures an Alluxio cluster, mounts a
filesystem, writes replica data, or claims Alluxio read-through/DORA support.
It requires an injected verified :class:`MountQualification` for the exact
Alluxio provider/version and private kernel-read-only ``fuse.alluxio`` or
``fuse.alluxio-fuse`` mount, plus a live :class:`MountProbe`. Real FUSE and
Kubernetes deployments remain external validation; enterprise DORA, shared
caches and server-side SPI decorators are not implemented here.
"""
from __future__ import annotations

from .replica import MountProbe, MountQualification, ReadOnlyReplicaCache, _DEFAULT_MAX_ENTRY

ALLUXIO_FILESYSTEM_TYPES = frozenset({"fuse.alluxio", "fuse.alluxio-fuse"})


class AlluxioReadOnlyReplicaCache(ReadOnlyReplicaCache):
    """Fail-closed pre-seeded read-only replica on a qualified Alluxio mount."""

    kind = "ALLUXIO"
    provider = "ALLUXIO"
    filesystem_types = ALLUXIO_FILESYSTEM_TYPES

    def __init__(self, qualification: MountQualification, probe: MountProbe, *,
                 max_entry_bytes: int = _DEFAULT_MAX_ENTRY):
        super().__init__(qualification, probe, max_entry_bytes=max_entry_bytes)


__all__ = ["ALLUXIO_FILESYSTEM_TYPES", "AlluxioReadOnlyReplicaCache"]
