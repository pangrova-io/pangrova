"""Exact, bounded external media reads for separately qualified Snapshot Datasets."""
from __future__ import annotations

from base64 import b64decode
from binascii import Error as Base64Error
from dataclasses import dataclass
from hashlib import sha256
from re import fullmatch
from typing import TYPE_CHECKING
from urllib.parse import urlencode

from .dataset import SnapshotDatasetManifest, _check_expiry
from .dataset_client import _dataset_deadline, _remaining_timeout, _version_path
from .errors import ProtocolError

if TYPE_CHECKING:
    from .client import Client

_MAX_BYTES = 64 * 1024
_LONG_MAX = (1 << 63) - 1


def _digest(value: object) -> bool:
    return type(value) is str and fullmatch("[0-9a-f]{64}", value) is not None


@dataclass(frozen=True, slots=True)
class ExternalMediaMember:
    member_id: str
    offset: int
    length: int
    object_sha256: str

    def __post_init__(self) -> None:
        if (type(self.member_id) is not str or not self.member_id.strip()
                or len(self.member_id.encode("utf-8")) > 128
                or type(self.offset) is not int or type(self.length) is not int
                or not 0 <= self.offset <= _LONG_MAX
                or not 0 <= self.length <= _LONG_MAX - self.offset or not _digest(self.object_sha256)):
            raise ValueError("Invalid external media member")


@dataclass(frozen=True, slots=True)
class ExternalMediaManifest:
    dataset: SnapshotDatasetManifest
    media_root_sha256: str
    members: tuple[ExternalMediaMember, ...]

    def __post_init__(self) -> None:
        if (not isinstance(self.dataset, SnapshotDatasetManifest) or not _digest(self.media_root_sha256)
                or not 1 <= len(self.members) <= 128
                or any(not isinstance(member, ExternalMediaMember) for member in self.members)
                or len({member.member_id for member in self.members}) != len(self.members)):
            raise ValueError("Invalid retained Dataset external media manifest")


def _path(dataset: SnapshotDatasetManifest) -> str:
    if not isinstance(dataset, SnapshotDatasetManifest) or len(dataset.source_versions) != 1:
        raise ValueError("External retained media requires its original singleton Snapshot Dataset")
    return _version_path(dataset.catalog, dataset.schema, dataset.name, dataset.version) + "/external-media"


def discover_external_media(
    client: Client, dataset: SnapshotDatasetManifest, *, timeout: float | None = None,
) -> ExternalMediaManifest:
    """Discover only the original authorized member IDs, extents and digests, never object locations."""
    path = _path(dataset)
    deadline = _dataset_deadline(timeout)
    _check_expiry(dataset.retention_until)
    root = None
    members: list[ExternalMediaMember] = []
    previous = b""
    for page in range(16):
        _check_expiry(dataset.retention_until)
        parameters = {"manifestSha256": dataset.manifest_sha256, "page": page}
        if root is not None:
            parameters["mediaRootSha256"] = root
        _, response = client._request_json("GET", path + "?" + urlencode(parameters),
                                          timeout=_remaining_timeout(deadline), response_limit=8192)
        _remaining_timeout(deadline)
        _check_expiry(dataset.retention_until)
        try:
            fields = {"manifestSha256", "mediaRootSha256", "page", "nextPage", "members"}
            if (type(response) is not dict or set(response) != fields
                    or response["manifestSha256"] != dataset.manifest_sha256
                    or type(response["page"]) is not int or response["page"] != page
                    or not _digest(response["mediaRootSha256"])
                    or (root is not None and root != response["mediaRootSha256"])
                    or type(response["members"]) is not list or not 1 <= len(response["members"]) <= 8):
                raise ValueError
            root = response["mediaRootSha256"]
            for member in response["members"]:
                if type(member) is not dict or set(member) != {"memberId", "offset", "length", "objectSha256"}:
                    raise ValueError
                item = ExternalMediaMember(member["memberId"], member["offset"], member["length"],
                                           member["objectSha256"])
                selected = item.member_id.encode("utf-8")
                if previous >= selected:
                    raise ValueError
                previous = selected
                members.append(item)
            successor = response["nextPage"]
            if successor is None:
                return ExternalMediaManifest(dataset, root, tuple(members))
            if type(successor) is not int or successor != page + 1 or len(response["members"]) != 8:
                raise ValueError
        except (ValueError, TypeError) as exc:
            raise ProtocolError("Invalid authorized external Dataset media manifest page") from exc
    raise ProtocolError("External Dataset media page chain exceeds its bound")


def read_external_media_window(
    client: Client, manifest: ExternalMediaManifest, member_id: str, *,
    offset: int, length: int, timeout: float | None = None,
) -> bytes:
    """Read one original protected interval; no fallback or retry may substitute a different object."""
    if not isinstance(manifest, ExternalMediaManifest):
        raise ValueError("An authorized retained Dataset media manifest is required")
    member = next((item for item in manifest.members if item.member_id == member_id), None)
    if (member is None or type(offset) is not int or type(length) is not int or not 1 <= length <= _MAX_BYTES
            or not member.offset <= offset <= member.offset + member.length - length):
        raise ValueError("External media window exceeds its original member interval")
    dataset = manifest.dataset
    deadline = _dataset_deadline(timeout)
    _check_expiry(dataset.retention_until)
    body = {"manifestSha256": dataset.manifest_sha256, "mediaRootSha256": manifest.media_root_sha256,
            "memberId": member_id, "offset": offset, "length": length}
    encoded_size = 4 * ((length + 2) // 3)
    _, response = client._request_json("POST", _path(dataset) + "/window", body=body,
                                      timeout=_remaining_timeout(deadline), response_limit=encoded_size + 4096)
    _remaining_timeout(deadline)
    _check_expiry(dataset.retention_until)
    try:
        if (type(response) is not dict
                or set(response) != {"manifestSha256", "mediaRootSha256", "memberId", "offset", "data", "windowSha256"}
                or any(response[key] != body[key] for key in ("manifestSha256", "mediaRootSha256", "memberId"))
                or type(response["offset"]) is not int or response["offset"] != offset
                or type(response["data"]) is not str or len(response["data"]) != encoded_size
                or not _digest(response["windowSha256"])):
            raise ValueError
        data = b64decode(response["data"], validate=True)
        if len(data) != length or sha256(data).hexdigest() != response["windowSha256"]:
            raise ValueError
        return data
    except (Base64Error, ValueError, TypeError) as exc:
        raise ProtocolError("Worker media response differs from the authorized immutable window") from exc
