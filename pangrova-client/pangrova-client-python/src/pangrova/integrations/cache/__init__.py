"""Optional authorization-bound verified media cache for SDK FILE/Blob reads."""

from __future__ import annotations

import os
from enum import Enum

from ._contract import (Authorization, BoundedVerifiedHandle, ExactFileIdentity, Loader, MediaCache,
                        VerifiedHandle)
from .alluxio import ALLUXIO_FILESYSTEM_TYPES, AlluxioReadOnlyReplicaCache
from .juicefs import JUICEFS_CE_FILESYSTEM_TYPES, JuiceFSReadOnlyReplicaCache
from .local import DisabledCache, LocalVerifiedMediaCache, UnavailableCache, WarmupResult
from .read import (BlobWindowExpectation, ExternalMediaWindowExpectation, MediaIdentityBinding,
                   VerifiedMediaRead, blob_window_identity, external_media_identity,
                   file_range_identity, read_verified_media)
from .replica import MountObservation, MountProbe, MountQualification, ReadOnlyReplicaCache


class CacheProviderKind(str, Enum):
    NONE = "NONE"
    LOCAL = "LOCAL"
    JUICEFS = "JUICEFS"
    ALLUXIO = "ALLUXIO"


def create_cache(kind: CacheProviderKind | str = CacheProviderKind.NONE, *,
                 root: os.PathLike | str | None = None,
                 backend: MediaCache | None = None,
                 qualification: MountQualification | None = None,
                 probe: MountProbe | None = None) -> MediaCache:
    """Build the configured cache provider; provider NONE is the safe default.

    A configured JuiceFS/Alluxio kind without a qualified backend or injected
    verified mount qualification returns an unavailable provider that performs
    the original authorized read without caching. Mount adapters require both
    the exact qualification and a live probe; they never invent a second
    storage path or fall back to another version.
    """
    if isinstance(kind, str):
        try:
            selected = CacheProviderKind(kind.upper())
        except ValueError as failure:
            raise ValueError(f"Unknown media cache provider: {kind}") from failure
    elif isinstance(kind, CacheProviderKind):
        selected = kind
    else:
        raise ValueError("Media cache provider must be one configured kind")
    if backend is not None:
        if not callable(getattr(backend, "read", None)) or not hasattr(backend, "diagnostic"):
            raise ValueError("Media cache backend does not implement the verified cache contract")
    if selected is CacheProviderKind.NONE:
        if backend is not None or root is not None or qualification is not None or probe is not None:
            raise ValueError("Provider NONE accepts no cache root, backend or mount qualification")
        return DisabledCache()
    if selected is CacheProviderKind.LOCAL:
        if backend is not None or qualification is not None or probe is not None:
            raise ValueError("Provider LOCAL requires its verified local root only")
        if root is None:
            raise ValueError("Provider LOCAL requires an explicit local cache root")
        return LocalVerifiedMediaCache(root)
    if root is not None:
        raise ValueError("External cache backend owns its own configuration")
    if backend is not None:
        if qualification is not None or probe is not None:
            raise ValueError("Choose one qualified backend adapter or mount qualification")
        if getattr(backend, "kind", None) != selected.value or getattr(backend, "available", False) is not True:
            raise ValueError(f"Media cache {selected.value} backend is not qualified and available")
        return backend
    if qualification is None and probe is None:
        return UnavailableCache(selected.value,
                                f"Media cache {selected.value} requires a qualified read-only backend adapter")
    if qualification is None or probe is None:
        raise ValueError(f"Media cache {selected.value} requires both verified mount qualification and live probe")
    if not isinstance(qualification, MountQualification):
        raise ValueError("Media cache mount qualification must be one verified MountQualification")
    if not callable(getattr(probe, "observe", None)):
        raise ValueError("Media cache mount probe must implement observe()")
    if selected is CacheProviderKind.JUICEFS:
        return JuiceFSReadOnlyReplicaCache(qualification, probe)
    return AlluxioReadOnlyReplicaCache(qualification, probe)


__all__ = [
    "ALLUXIO_FILESYSTEM_TYPES", "AlluxioReadOnlyReplicaCache", "Authorization",
    "BlobWindowExpectation", "BoundedVerifiedHandle", "CacheProviderKind", "DisabledCache",
    "ExactFileIdentity", "ExternalMediaWindowExpectation", "JUICEFS_CE_FILESYSTEM_TYPES",
    "JuiceFSReadOnlyReplicaCache", "Loader", "LocalVerifiedMediaCache", "MediaCache",
    "MediaIdentityBinding", "MountObservation", "MountProbe", "MountQualification",
    "ReadOnlyReplicaCache", "UnavailableCache", "VerifiedHandle", "VerifiedMediaRead",
    "WarmupResult", "blob_window_identity", "create_cache", "external_media_identity",
    "file_range_identity", "read_verified_media",
]
