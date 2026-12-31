"""Optional authorization-bound verified media cache for SDK FILE/Blob reads."""

from __future__ import annotations

import os
from enum import Enum

from ._contract import (Authorization, BoundedVerifiedHandle, ExactFileIdentity, Loader, MediaCache,
                        VerifiedHandle)
from .local import DisabledCache, LocalVerifiedMediaCache, UnavailableCache, WarmupResult


class CacheProviderKind(str, Enum):
    NONE = "NONE"
    LOCAL = "LOCAL"
    JUICEFS = "JUICEFS"
    ALLUXIO = "ALLUXIO"


def create_cache(kind: CacheProviderKind | str = CacheProviderKind.NONE, *,
                 root: os.PathLike | str | None = None,
                 backend: MediaCache | None = None) -> MediaCache:
    """Build the configured cache provider; provider NONE is the safe default.

    A configured JuiceFS/Alluxio kind without a qualified backend returns an unavailable
    provider that performs the original authorized read without caching. It never invents
    a second storage path or falls back to another version.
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
        if backend is not None or root is not None:
            raise ValueError("Provider NONE accepts no cache root or backend")
        return DisabledCache()
    if selected is CacheProviderKind.LOCAL:
        if backend is not None:
            raise ValueError("Provider LOCAL requires its verified local root only")
        if root is None:
            raise ValueError("Provider LOCAL requires an explicit local cache root")
        return LocalVerifiedMediaCache(root)
    if backend is None:
        return UnavailableCache(selected.value,
                                f"Media cache {selected.value} requires a qualified read-only backend adapter")
    if getattr(backend, "kind", None) != selected.value or getattr(backend, "available", False) is not True:
        raise ValueError(f"Media cache {selected.value} backend is not qualified and available")
    if root is not None:
        raise ValueError("External cache backend owns its own configuration")
    return backend


__all__ = [
    "Authorization", "BoundedVerifiedHandle", "CacheProviderKind", "DisabledCache",
    "ExactFileIdentity", "Loader", "LocalVerifiedMediaCache", "MediaCache", "UnavailableCache",
    "VerifiedHandle", "WarmupResult", "create_cache",
]
