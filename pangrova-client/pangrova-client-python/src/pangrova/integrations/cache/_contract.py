"""Exact, authorization-bound media cache contracts for SDK read paths."""

from __future__ import annotations

import hashlib
import re
import struct
from dataclasses import dataclass
from typing import Callable, Protocol

from pangrova.errors import ProtocolError

_DIGEST = re.compile(r"[0-9a-f]{64}")
_MAX_TEXT = 4096
_LONG_MAX = (1 << 63) - 1


def _text(value: object, name: str) -> str:
    if (type(value) is not str or not value or len(value.encode("utf-8")) > _MAX_TEXT
            or "\x00" in value or value.strip() != value):
        raise ValueError(f"{name} must be one bounded canonical identity")
    return value


def _coordinate(value: object, name: str) -> int:
    if type(value) is not int or not 0 <= value <= _LONG_MAX:
        raise ValueError(f"{name} must be a nonnegative BIGINT")
    return value


@dataclass(frozen=True, slots=True)
class ExactFileIdentity:
    """The complete identity of one authorized bounded byte range.

    Paths, mtimes, ETags and latest names are never part of this key.
    """

    tenant: str
    store_incarnation: str
    object_version: str
    sha256: str
    size: int
    offset: int
    length: int
    schema_identity: str
    acl_generation: str
    retention_generation: str

    def __post_init__(self) -> None:
        for name in ("tenant", "store_incarnation", "object_version", "schema_identity",
                     "acl_generation", "retention_generation"):
            _text(getattr(self, name), name)
        if type(self.sha256) is not str or _DIGEST.fullmatch(self.sha256) is None:
            raise ValueError("sha256 must be one exact lowercase SHA-256 digest")
        _coordinate(self.size, "size")
        _coordinate(self.offset, "offset")
        _coordinate(self.length, "length")
        if self.length <= 0 or self.offset + self.length > self.size:
            raise ValueError("Cache identity must select a nonempty range inside its object")

    def canonical_bytes(self) -> bytes:
        values = (self.tenant, self.store_incarnation, self.object_version, self.sha256,
                  self.schema_identity, self.acl_generation, self.retention_generation)
        encoded = b"".join(struct.pack(">Q", len(value.encode("utf-8")))
                           + value.encode("utf-8") for value in values)
        return encoded + struct.pack(">QQQ", self.size, self.offset, self.length)

    @property
    def cache_key(self) -> str:
        """Collision-free bounded key: only this hash is ever used as a path segment."""
        return hashlib.sha256(b"PANGROVA-MEDIA-CACHE-V1\0" + self.canonical_bytes()).hexdigest()


Authorization = Callable[[ExactFileIdentity], None]
Loader = Callable[[ExactFileIdentity], bytes]
AuthorizationCheck = Callable[[ExactFileIdentity], None]


class VerifiedHandle(Protocol):
    identity: ExactFileIdentity

    def read_at(self, offset: int, length: int) -> bytes: ...

    def close(self) -> None: ...


class MediaCache(Protocol):
    kind: str
    available: bool

    def diagnostic(self) -> str: ...

    def read(self, identity: ExactFileIdentity, loader: Loader,
             authorize: AuthorizationCheck) -> VerifiedHandle: ...


class BoundedVerifiedHandle:
    """A short-lived read-only handle that rechecks the original authorization per range."""

    __slots__ = ("identity", "_data", "_authorize", "_closed")

    def __init__(self, identity: ExactFileIdentity, data: bytes, authorize: AuthorizationCheck):
        if type(data) is not bytes or len(data) != identity.length:
            raise ProtocolError("Verified media cache data differs from its exact range")
        if hashlib.sha256(data).hexdigest() != identity.sha256:
            raise ProtocolError("Verified media cache data differs from its exact digest")
        self.identity = identity
        self._data = data
        self._authorize = authorize
        self._closed = False

    def _check_open(self) -> None:
        if self._closed:
            raise ValueError("Media cache handle is closed")

    def read_at(self, offset: int, length: int) -> bytes:
        self._check_open()
        _coordinate(offset, "offset")
        _coordinate(length, "length")
        if length == 0:
            self._authorize(self.identity)
            return b""
        if offset + length > self.identity.length:
            raise ValueError("Range exceeds the verified media handle")
        self._authorize(self.identity)
        return self._data[offset:offset + length]

    def read_all(self) -> bytes:
        self._check_open()
        self._authorize(self.identity)
        return self._data

    def __len__(self) -> int:
        return self.identity.length

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._data = b""

    def __enter__(self) -> "BoundedVerifiedHandle":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()


def require_verified(identity: ExactFileIdentity, data: object) -> bytes:
    if type(data) is not bytes:
        raise ProtocolError("Authorized media loader must return exact bytes")
    if len(data) != identity.length or hashlib.sha256(data).hexdigest() != identity.sha256:
        raise ProtocolError("Authorized media bytes differ from the exact cache identity")
    return data


def authorize_then(identity: ExactFileIdentity, authorize: AuthorizationCheck,
                   action: Callable[[], bytes]) -> bytes:
    authorize(identity)
    data = require_verified(identity, action())
    authorize(identity)
    return data
