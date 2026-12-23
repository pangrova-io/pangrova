"""Bounded immutable declaration pages for the original retained Dataset owner."""
from __future__ import annotations

import hashlib
import json
import struct
from re import fullmatch
from typing import TYPE_CHECKING

from .dataset_client import _dataset_deadline, _remaining_timeout, _version_path
from .errors import ProtocolError

if TYPE_CHECKING:
    from .client import Client

FORMAT = "dataset-media-declarations-v2"
MAX_MEMBERS = 100_000_000
_PAGE_MEMBERS = 8


def _digest(value: object) -> bool:
    return type(value) is str and fullmatch("[0-9a-f]{64}", value) is not None


def canonical_declaration(declaration: dict) -> bytes:
    """Normalize at most eight declared members exactly as the immutable server declaration."""
    if (type(declaration) is not dict or not {"members"} <= set(declaration)
            or set(declaration) - {"members", "managedPublications"}
            or type(declaration["members"]) is not list
            or not 1 <= len(declaration["members"]) <= _PAGE_MEMBERS):
        raise ValueError("Invalid bounded Dataset media declaration")
    members = declaration["members"]
    if any(type(member) is not dict or type(member.get("memberId")) is not str
           or not member["memberId"].strip() for member in members):
        raise ValueError("Original media member identity is required")
    members = sorted(members, key=lambda member: member["memberId"].encode("utf-8"))
    ids = {member["memberId"] for member in members}
    managed = declaration.get("managedPublications", {})
    if len(ids) != len(members) or type(managed) is not dict or not set(managed) <= ids:
        raise ValueError("Invalid original managed publication or duplicate member")
    canonical = {"members": members}
    if managed:
        canonical["managedPublications"] = managed
    wire = json.dumps(canonical, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if len(wire) > 65536:
        raise ValueError("Dataset declaration page exceeds its byte bound")
    return wire


def leaf_sha256(ordinal: int, declaration: dict) -> str:
    """Canonical declaration leaf used by both the Java and PostgreSQL owner."""
    wire = canonical_declaration(declaration)
    if type(ordinal) is not int or not 0 <= ordinal < MAX_MEMBERS // _PAGE_MEMBERS:
        raise ValueError("Invalid declaration page ordinal")
    return hashlib.sha256(b"\x00" + struct.pack(">II", ordinal, len(declaration["members"]))
                          + hashlib.sha256(wire).digest()).hexdigest()


def combine(left: str, right: str) -> str:
    """Domain-separated ordered binary branch."""
    if not _digest(left) or not _digest(right):
        raise ValueError("Invalid declaration branch SHA-256")
    return hashlib.sha256(b"\x01" + bytes.fromhex(left) + bytes.fromhex(right)).hexdigest()


def empty_sha256(level: int) -> str:
    if type(level) is not int or not 0 <= level <= 24:
        raise ValueError("Invalid declaration tree depth")
    digest = hashlib.sha256(b"\x02").hexdigest()
    for _ in range(level):
        digest = combine(digest, digest)
    return digest


def append_media_declaration(client: Client, catalog: str, schema: str, name: str, version: int,
                             header: dict, ordinal: int, declaration: dict, siblings: tuple[str, ...],
                             *, timeout: float | None = None) -> dict:
    """Append one page, never upload media bytes or mutate an already verified root."""
    if (type(header) is not dict or set(header) != {"format", "memberCount", "rootSha256"}
            or header["format"] != FORMAT or type(header["memberCount"]) is not int
            or not 1 <= header["memberCount"] <= MAX_MEMBERS or not _digest(header["rootSha256"])):
        raise ValueError("Invalid original declaration root")
    count = header["memberCount"]
    pages = (count + _PAGE_MEMBERS - 1) // _PAGE_MEMBERS
    depth = (pages - 1).bit_length()
    current = leaf_sha256(ordinal, declaration)
    if ordinal >= pages or len(declaration["members"]) != min(_PAGE_MEMBERS, count - ordinal * _PAGE_MEMBERS):
        raise ValueError("Declaration differs from its immutable page shape")
    if not isinstance(siblings, tuple) or len(siblings) != depth:
        raise ValueError("Invalid original declaration membership path")
    for level, sibling in enumerate(siblings):
        position = ordinal >> level
        if ((position ^ 1) << level) >= pages and sibling != empty_sha256(level):
            raise ValueError("Noncanonical declaration padding")
        current = combine(sibling, current) if position & 1 else combine(current, sibling)
    if current != header["rootSha256"]:
        raise ValueError("Declaration differs from its original root")
    deadline = _dataset_deadline(timeout)
    path = _version_path(catalog, schema, name, version) + f"/external-media/declaration/{ordinal}"
    _, result = client._request_json("PUT", path,
                                     body={"declaration": json.loads(canonical_declaration(declaration)),
                                           "siblings": list(siblings)},
                                     timeout=_remaining_timeout(deadline), response_limit=8192)
    if result != header:
        raise ProtocolError("Declaration response differs from its original immutable root")
    return result
