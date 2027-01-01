"""Explicit opt-in verified-media cache hooks for authorized FILE and Blob reads.

The SDK never derives cache authority from paths, names, tokens, URLs or mutable
storage metadata. A caller opts in by passing a :class:`VerifiedMediaRead` with:

* an exact cache provider (the default factory still produces NONE),
* the identity binding supplied by the application's original authorization
  evidence (tenant, store incarnation, schema, ACL generation and retention
  generation), and
* a per-read authorization check that rechecks the current subject, tenant,
  policy/ACL generation and retention generation.

The original authorized SDK read remains the loader for misses and fallback.
Every miss and every cached handle read rechecks authorization; bytes are
accepted only when the exact length and SHA-256 match the frozen identity.
Real remote providers stay disabled until separately qualified.
"""
from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
from re import fullmatch

from ...dataset import SnapshotDatasetManifest
from ...dataset_external_media import ExternalMediaManifest, ExternalMediaMember
from ...errors import ProtocolError
from ...files import VerifiedFileRangeRequest
from ._contract import AuthorizationCheck, ExactFileIdentity, Loader, MediaCache

_LONG_MAX = (1 << 63) - 1
_MAX_TEXT = 4096
_DIGEST = "[0-9a-f]{64}"


def _text(value: object, name: str) -> str:
    if (type(value) is not str or not value or len(value.encode("utf-8")) > _MAX_TEXT
            or "\x00" in value or value.strip() != value):
        raise ValueError(f"{name} must be one bounded canonical identity")
    return value


def _digest(value: object, name: str) -> str:
    if type(value) is not str or fullmatch(_DIGEST, value) is None:
        raise ValueError(f"{name} must be one exact lowercase SHA-256 digest")
    return value


def _coordinate(value: object, name: str) -> int:
    if type(value) is not int or not 0 <= value <= _LONG_MAX:
        raise ValueError(f"{name} must be a nonnegative BIGINT")
    return value


@dataclass(frozen=True, slots=True)
class MediaIdentityBinding:
    """Caller-owned exact identity coordinates from original authorization evidence.

    These values must never be inferred from a path, ETag, token, listing or
    current object metadata. A changed ACL or retention generation is a new
    binding and therefore a different exact cache key.
    """

    tenant: str
    store_incarnation: str
    schema_identity: str
    acl_generation: str
    retention_generation: str

    def __post_init__(self) -> None:
        for name in ("tenant", "store_incarnation", "schema_identity", "acl_generation",
                     "retention_generation"):
            _text(getattr(self, name), name)


@dataclass(frozen=True, slots=True)
class BlobWindowExpectation:
    """Independent exact facts for one retained Blob window.

    The source manifest, complete object size and expected range digest are
    supplied by trusted release evidence, not read from the response being
    verified.
    """

    source_manifest_sha256: str
    size_bytes: int
    sha256: str

    def __post_init__(self) -> None:
        _digest(self.source_manifest_sha256, "source_manifest_sha256")
        _digest(self.sha256, "sha256")
        _coordinate(self.size_bytes, "size_bytes")


@dataclass(frozen=True, slots=True)
class ExternalMediaWindowExpectation:
    """Independent expected digest for one retained external media window."""

    sha256: str

    def __post_init__(self) -> None:
        _digest(self.sha256, "sha256")


@dataclass(frozen=True, slots=True)
class VerifiedMediaRead:
    """Explicit opt-in cache hook: provider, exact binding and authorization check."""

    cache: MediaCache
    binding: MediaIdentityBinding
    authorize: AuthorizationCheck

    def __post_init__(self) -> None:
        if not isinstance(self.binding, MediaIdentityBinding):
            raise TypeError("An exact media identity binding is required")
        if not callable(self.authorize):
            raise TypeError("A per-read authorization check is required")
        cache = self.cache
        if (not isinstance(getattr(cache, "kind", None), str) or not cache.kind
                or type(getattr(cache, "available", None)) is not bool
                or not callable(getattr(cache, "diagnostic", None))
                or not callable(getattr(cache, "read", None))):
            raise TypeError("A verified media cache provider is required")


def file_range_identity(binding: MediaIdentityBinding,
                        request: VerifiedFileRangeRequest) -> ExactFileIdentity:
    """Derive the exact cached range identity from an authorized FILE request."""
    if not isinstance(binding, MediaIdentityBinding) or not isinstance(request, VerifiedFileRangeRequest):
        raise TypeError("Exact media binding and verified FILE range request are required")
    return ExactFileIdentity(
        tenant=binding.tenant,
        store_incarnation=binding.store_incarnation,
        object_version=request.version.version,
        sha256=request.sha256,
        size=request.version.size,
        offset=request.start,
        length=request.stop - request.start,
        schema_identity=binding.schema_identity,
        acl_generation=binding.acl_generation,
        retention_generation=binding.retention_generation,
    )


def blob_window_identity(binding: MediaIdentityBinding, manifest: SnapshotDatasetManifest,
                         column: str, row_id: int, expectation: BlobWindowExpectation,
                         *, offset: int, length: int) -> ExactFileIdentity:
    """Derive the exact retained Blob window identity from trusted expectations."""
    if (not isinstance(binding, MediaIdentityBinding) or not isinstance(manifest, SnapshotDatasetManifest)
            or not isinstance(expectation, BlobWindowExpectation)
            or type(column) is not str or len(column) > 256 or column not in manifest.columns
            or type(row_id) is not int or not 0 <= row_id <= _LONG_MAX
            or type(offset) is not int or type(length) is not int or not 0 <= offset
            or not 1 <= length <= _LONG_MAX - offset
            or offset + length > expectation.size_bytes):
        raise ValueError("Invalid exact retained Blob window identity")
    object_version = (f"dataset-blob-v1:{manifest.manifest_sha256}:"
                      f"{expectation.source_manifest_sha256}:{row_id}:{column}")
    return ExactFileIdentity(
        tenant=binding.tenant,
        store_incarnation=binding.store_incarnation,
        object_version=object_version,
        sha256=expectation.sha256,
        size=expectation.size_bytes,
        offset=offset,
        length=length,
        schema_identity=binding.schema_identity,
        acl_generation=binding.acl_generation,
        retention_generation=binding.retention_generation,
    )


def external_media_identity(binding: MediaIdentityBinding, manifest: ExternalMediaManifest,
                            member: ExternalMediaMember, expectation: ExternalMediaWindowExpectation,
                            *, offset: int, length: int) -> ExactFileIdentity:
    """Derive the exact retained external media window identity from trusted expectations."""
    if (not isinstance(binding, MediaIdentityBinding) or not isinstance(manifest, ExternalMediaManifest)
            or not isinstance(member, ExternalMediaMember)
            or not isinstance(expectation, ExternalMediaWindowExpectation)
            or not any(member is item or member == item for item in manifest.members)
            or type(offset) is not int or type(length) is not int
            or not member.offset <= offset <= member.offset + member.length - length
            or not 1 <= length <= _LONG_MAX):
        raise ValueError("Invalid exact external media window identity")
    relative = offset - member.offset
    object_version = (f"external-media-v1:{manifest.dataset.manifest_sha256}:"
                      f"{manifest.media_root_sha256}:{member.member_id}:{member.offset}:"
                      f"{member.length}:{member.object_sha256}:{member.source_id or '-'}")
    return ExactFileIdentity(
        tenant=binding.tenant,
        store_incarnation=binding.store_incarnation,
        object_version=object_version,
        sha256=expectation.sha256,
        size=member.length,
        offset=relative,
        length=length,
        schema_identity=binding.schema_identity,
        acl_generation=binding.acl_generation,
        retention_generation=binding.retention_generation,
    )


def _require_provider(cache: MediaCache) -> MediaCache:
    if (not isinstance(getattr(cache, "kind", None), str) or not cache.kind
            or type(getattr(cache, "available", None)) is not bool
            or not callable(getattr(cache, "diagnostic", None))
            or not callable(getattr(cache, "read", None))):
        raise ValueError("A verified media cache provider is required")
    return cache


def read_verified_media(identity: ExactFileIdentity, *, loader: Loader,
                        authorize: AuthorizationCheck, cache: MediaCache | None = None) -> bytes:
    """Read one exact range through an explicit provider, verifying every delivered byte.

    When ``cache`` is omitted the disabled NONE provider still uses the original
    authorized loader and verifies exact length and SHA-256. The provider
    rechecks ``authorize`` before and after lookup and on every cached handle
    read; a revocation always fails closed instead of falling back around it.
    """
    if not isinstance(identity, ExactFileIdentity):
        raise ValueError("An exact frozen media identity is required")
    if not callable(loader) or not callable(authorize):
        raise ValueError("A verified media read requires its original loader and authorization check")
    if cache is None:
        from .local import DisabledCache
        cache = DisabledCache()
    _require_provider(cache)
    handle = cache.read(identity, lambda _: loader(identity), authorize)
    closer = getattr(handle, "close", None)
    try:
        if getattr(handle, "identity", None) != identity:
            raise ProtocolError("Verified media cache returned another exact identity")
        if not callable(getattr(handle, "read_at", None)) or not callable(closer):
            raise ProtocolError("Verified media cache did not return a bounded read-only handle")
        data = handle.read_at(0, identity.length)
    finally:
        if callable(closer):
            closer()
    if (type(data) is not bytes or len(data) != identity.length
            or sha256(data).hexdigest() != identity.sha256):
        raise ProtocolError("Verified media bytes differ from the exact cache identity")
    return data
