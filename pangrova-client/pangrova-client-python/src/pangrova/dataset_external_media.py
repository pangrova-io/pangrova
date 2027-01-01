"""Exact, bounded external media reads for separately qualified Snapshot Datasets."""
from __future__ import annotations

from base64 import b64decode
from binascii import Error as Base64Error
from collections.abc import Iterator
from dataclasses import dataclass
from hashlib import sha256
from re import fullmatch
from typing import TYPE_CHECKING
from urllib.parse import urlencode

from ._http import RestTransport
from .dataset import SnapshotDatasetManifest, _check_expiry
from .dataset_client import _dataset_deadline, _remaining_timeout, _version_path
from .errors import ProtocolError

if TYPE_CHECKING:
    from .client import Client

_PAGE_MEMBERS = 8
_MAX_PAGES = 32
_MAX_MEMBERS = _PAGE_MEMBERS * _MAX_PAGES
_PAGED_PROOF_FORMAT = "dataset-proof-external-s3-v2"
_MAX_PAGED_MEMBERS = 100_000_000
_MAX_PAGED_PAGES = _MAX_PAGED_MEMBERS // _PAGE_MEMBERS
_MAX_BYTES = 64 * 1024
_LONG_MAX = (1 << 63) - 1
_BATCH_CONTENT_TYPE = "application/vnd.pangrova.dataset-media-windows"
_BATCH_HEADER = b"PGMW0001"
_BATCH_RECEIPT_LIMIT = 40 * 1024
_BATCH_PREFIX_LENGTH = len(_BATCH_HEADER) + 4


def _digest(value: object) -> bool:
    return type(value) is str and fullmatch("[0-9a-f]{64}", value) is not None


@dataclass(frozen=True, slots=True)
class ExternalMediaMember:
    member_id: str
    offset: int
    length: int
    object_sha256: str
    source_id: str | None = None

    def __post_init__(self) -> None:
        if (type(self.member_id) is not str or not self.member_id.strip()
                or len(self.member_id.encode("utf-8")) > 128
                or type(self.offset) is not int or type(self.length) is not int
                or not 0 <= self.offset <= _LONG_MAX
                or not 0 <= self.length <= _LONG_MAX - self.offset or not _digest(self.object_sha256)
                or (self.source_id is not None and (type(self.source_id) is not str
                    or len(self.source_id.encode("utf-8")) > 2048
                    or len(self.source_id.split(".")) != 3
                    or any(not part.strip() for part in self.source_id.split("."))))):
            raise ValueError("Invalid external media member")


@dataclass(frozen=True, slots=True)
class ExternalMediaManifest:
    dataset: SnapshotDatasetManifest
    media_root_sha256: str
    members: tuple[ExternalMediaMember, ...]
    proof_format: str | None = None
    member_count: int | None = None

    def __post_init__(self) -> None:
        if (not isinstance(self.dataset, SnapshotDatasetManifest) or not _digest(self.media_root_sha256)
                or not 1 <= len(self.members) <= _MAX_MEMBERS
                or (self.proof_format is not None and (self.proof_format != _PAGED_PROOF_FORMAT
                    or type(self.member_count) is not int or not len(self.members) <= self.member_count <= _MAX_PAGED_MEMBERS))
                or (self.proof_format is None and self.member_count is not None)
                or any(not isinstance(member, ExternalMediaMember) for member in self.members)
                or len({member.member_id for member in self.members}) != len(self.members)):
            raise ValueError("Invalid retained Dataset external media manifest")
        sources = {source.source_id for source in self.dataset.source_versions}
        if (len(sources) == 1 and any(member.source_id is not None for member in self.members)
                or len(sources) > 1 and any(member.source_id not in sources for member in self.members)):
            raise ValueError("External media members differ from the original source vector")


@dataclass(frozen=True, slots=True)
class ExternalMediaPageSelection(ExternalMediaManifest):
    """One bounded authorized page, usable by the same exact window methods, not a full roster."""

    def __post_init__(self) -> None:
        ExternalMediaManifest.__post_init__(self)
        if len(self.members) > _PAGE_MEMBERS:
            raise ValueError("External media page selection exceeds its original page width")


@dataclass(frozen=True, slots=True)
class ExternalMediaPageCheckpoint:
    """Caller-owned progress, not a read grant; resume revalidates the prior boundary on the server."""

    manifest_sha256: str
    media_root_sha256: str
    next_page: int
    last_member_id: str
    proof_format: str | None = None
    member_count: int | None = None

    def __post_init__(self) -> None:
        maximum = _MAX_PAGES
        if self.proof_format is not None:
            if (self.proof_format != _PAGED_PROOF_FORMAT or type(self.member_count) is not int
                    or not 1 <= self.member_count <= _MAX_PAGED_MEMBERS):
                raise ValueError("Invalid paged external media checkpoint")
            maximum = (self.member_count + _PAGE_MEMBERS - 1) // _PAGE_MEMBERS
        elif self.member_count is not None:
            raise ValueError("Legacy external media checkpoint cannot claim paged proof cardinality")
        if (not _digest(self.manifest_sha256) or not _digest(self.media_root_sha256)
                or type(self.next_page) is not int or not 1 <= self.next_page < maximum
                or not isinstance(self.last_member_id, str) or not self.last_member_id
                or len(self.last_member_id.encode("utf-8")) > 128):
            raise ValueError("Invalid external media checkpoint")


def _path(dataset: SnapshotDatasetManifest) -> str:
    if not isinstance(dataset, SnapshotDatasetManifest):
        raise ValueError("External retained media requires its original Snapshot Dataset")
    return _version_path(dataset.catalog, dataset.schema, dataset.name, dataset.version) + "/external-media"


def discover_external_media(
    client: Client, dataset: SnapshotDatasetManifest, *, timeout: float | None = None,
) -> ExternalMediaManifest:
    """Discover the complete bounded original roster; no manifest escapes after a failed page."""
    members = []
    root = None
    for root, page, proof_format, member_count in _iter_external_media_pages(client, dataset, timeout=timeout):
        if len(members) + len(page) > _MAX_MEMBERS:
            raise ValueError("Large retained media requires bounded page selections, not eager roster discovery")
        members.extend(page)
    if root is None:
        raise ProtocolError("Missing authorized external Dataset media manifest")
    return ExternalMediaManifest(dataset, root, tuple(members), proof_format, member_count)


def _iter_external_media_pages(
    client: Client, dataset: SnapshotDatasetManifest, *, timeout: float | None = None,
    resume_after: ExternalMediaPageCheckpoint | None = None,
) -> Iterator[tuple[str, tuple[ExternalMediaMember, ...], str | None, int | None]]:
    """Yield root and one validated page at a time; normal exhaustion confirms the complete roster."""
    path = _path(dataset)
    sources = {source.source_id for source in dataset.source_versions}
    multi = len(sources) > 1
    deadline = _dataset_deadline(timeout)
    _check_expiry(dataset.retention_until)
    if resume_after is not None and (
            not isinstance(resume_after, ExternalMediaPageCheckpoint)
            or resume_after.manifest_sha256 != dataset.manifest_sha256):
        raise ValueError("External media checkpoint differs from the immutable Dataset manifest")
    root = None if resume_after is None else resume_after.media_root_sha256
    previous = b""
    boundary = -1 if resume_after is None else resume_after.next_page - 1
    proof_format = None if resume_after is None else resume_after.proof_format
    member_count = None if resume_after is None else resume_after.member_count
    format_seen = resume_after is not None
    for page in range(max(0, boundary), _MAX_PAGED_PAGES):
        _check_expiry(dataset.retention_until)
        parameters = {"manifestSha256": dataset.manifest_sha256, "page": page}
        if root is not None:
            parameters["mediaRootSha256"] = root
        _, response = client._request_json("GET", path + "?" + urlencode(parameters),
                                          timeout=_remaining_timeout(deadline), response_limit=32768 if multi else 8192)
        _remaining_timeout(deadline)
        _check_expiry(dataset.retention_until)
        try:
            if type(response) is not dict:
                raise ValueError
            observed_format = response.get("proofFormat")
            observed_count = response.get("memberCount")
            fields = {"manifestSha256", "mediaRootSha256", "page", "nextPage", "members"}
            if observed_format is not None:
                fields |= {"proofFormat", "memberCount"}
                if (observed_format != _PAGED_PROOF_FORMAT or type(observed_count) is not int
                        or not 1 <= observed_count <= _MAX_PAGED_MEMBERS):
                    raise ValueError
            elif observed_count is not None:
                raise ValueError
            if format_seen and (proof_format != observed_format or member_count != observed_count):
                raise ValueError
            proof_format, member_count, format_seen = observed_format, observed_count, True
            maximum = _MAX_PAGES if member_count is None else (member_count + _PAGE_MEMBERS - 1) // _PAGE_MEMBERS
            if (set(response) != fields or page >= maximum
                    or response["manifestSha256"] != dataset.manifest_sha256
                    or type(response["page"]) is not int or response["page"] != page
                    or not _digest(response["mediaRootSha256"])
                    or (root is not None and root != response["mediaRootSha256"])
                    or type(response["members"]) is not list or not 1 <= len(response["members"]) <= _PAGE_MEMBERS):
                raise ValueError
            root = response["mediaRootSha256"]
            members = []
            for member in response["members"]:
                expected_member_fields = {"memberId", "offset", "length", "objectSha256"}
                if multi:
                    expected_member_fields.add("sourceId")
                if type(member) is not dict or set(member) != expected_member_fields:
                    raise ValueError
                item = ExternalMediaMember(member["memberId"], member["offset"], member["length"],
                                           member["objectSha256"], member.get("sourceId"))
                if multi and item.source_id not in sources:
                    raise ValueError
                selected = item.member_id.encode("utf-8")
                if previous >= selected:
                    raise ValueError
                previous = selected
                members.append(item)
            successor = response["nextPage"]
            if successor is not None and (type(successor) is not int or successor != page + 1
                                            or len(response["members"]) != _PAGE_MEMBERS):
                raise ValueError
            if successor is not None and page + 1 == maximum:
                raise ProtocolError("External Dataset media page chain exceeds its bound")
            if member_count is not None and (
                    len(members) != min(_PAGE_MEMBERS, member_count - page * _PAGE_MEMBERS)
                    or (successor is None) != (page + 1 == maximum)):
                raise ValueError
            if page == boundary:
                if successor != resume_after.next_page or members[-1].member_id != resume_after.last_member_id:
                    raise ProtocolError("External media checkpoint differs from its authorized prior page")
                continue
            yield root, tuple(members), proof_format, member_count
            if successor is None:
                return
        except (ValueError, TypeError) as exc:
            raise ProtocolError("Invalid authorized external Dataset media manifest page") from exc
    raise ProtocolError("External Dataset media page chain exceeds its bound")


def iter_external_media_pages(
    client: Client, dataset: SnapshotDatasetManifest, *, timeout: float | None = None,
    resume_after: ExternalMediaPageCheckpoint | None = None,
) -> Iterator[tuple[str, tuple[ExternalMediaMember, ...]]]:
    """Yield one original validated page at a time."""
    for root, members, _, _ in _iter_external_media_pages(
            client, dataset, timeout=timeout, resume_after=resume_after):
        yield root, members


def iter_external_media_selections(
    client: Client, dataset: SnapshotDatasetManifest, *, timeout: float | None = None,
    resume_after: ExternalMediaPageCheckpoint | None = None,
) -> Iterator[ExternalMediaPageSelection]:
    """Yield bounded original pages usable directly by exact read_external_media_* calls."""
    for root, members, proof_format, member_count in _iter_external_media_pages(
            client, dataset, timeout=timeout, resume_after=resume_after):
        yield ExternalMediaPageSelection(dataset, root, members, proof_format, member_count)


def _validate_external_media_window(
    manifest: ExternalMediaManifest, member_id: str, offset: int, length: int,
) -> tuple[ExternalMediaManifest, ExternalMediaMember]:
    if not isinstance(manifest, ExternalMediaManifest):
        raise ValueError("An authorized retained Dataset media manifest is required")
    member = next((item for item in manifest.members if item.member_id == member_id), None)
    if (member is None or type(offset) is not int or type(length) is not int or not 1 <= length <= _MAX_BYTES
            or not member.offset <= offset <= member.offset + member.length - length):
        raise ValueError("External media window exceeds its original member interval")
    return manifest, member


def _load_external_media_window(
    client: Client, manifest: ExternalMediaManifest, member_id: str,
    *, offset: int, length: int, timeout: float | None = None,
) -> bytes:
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


def read_external_media_window(
    client: Client, manifest: ExternalMediaManifest, member_id: str, *,
    offset: int, length: int, timeout: float | None = None,
    media_cache=None, expectation=None,
) -> bytes:
    """Read one original protected interval; no fallback or retry may substitute a different object.

    The optional explicit ``VerifiedMediaRead`` hook opts into the verified
    media cache for this exact member window. ``expectation`` must carry the
    independent expected window SHA-256. Misses and cached handle reads recheck
    authorization; mismatch falls back only to this original authorized route.
    The default ``None`` keeps the original path unchanged.
    """
    if media_cache is None:
        if expectation is not None:
            raise ValueError("An external media cache expectation requires an explicit VerifiedMediaRead")
        _validate_external_media_window(manifest, member_id, offset, length)
        return _load_external_media_window(client, manifest, member_id, offset=offset, length=length,
                                           timeout=timeout)
    from .integrations.cache import (ExternalMediaWindowExpectation, VerifiedMediaRead,
                                     external_media_identity, read_verified_media)
    if not isinstance(media_cache, VerifiedMediaRead):
        raise TypeError("External media cache hook must be one explicit VerifiedMediaRead")
    if not isinstance(expectation, ExternalMediaWindowExpectation):
        raise ValueError("Verified external media cache read requires an exact window expectation")
    _, member = _validate_external_media_window(manifest, member_id, offset, length)
    identity = external_media_identity(media_cache.binding, manifest, member, expectation,
                                       offset=offset, length=length)

    def loader(_):
        data = _load_external_media_window(client, manifest, member_id, offset=offset, length=length,
                                           timeout=timeout)
        if len(data) != length or sha256(data).hexdigest() != expectation.sha256:
            raise ProtocolError("External media window differs from its exact cache expectation")
        return data

    return read_verified_media(identity, loader=loader, authorize=media_cache.authorize,
                               cache=media_cache.cache)


@dataclass(frozen=True, slots=True)
class ExternalMediaWindowRequest:
    """A caller-local ID and an absolute interval within one retained member."""

    request_id: str
    offset: int
    length: int

    def __post_init__(self) -> None:
        if (type(self.request_id) is not str or fullmatch("[a-zA-Z0-9_.-]{1,80}", self.request_id) is None
                or type(self.offset) is not int or type(self.length) is not int
                or not 1 <= self.length <= _MAX_BYTES or not 0 <= self.offset <= _LONG_MAX - self.length):
            raise ValueError("Invalid retained media batch interval")


def read_external_media_windows(
    client: Client, manifest: ExternalMediaManifest, member_id: str,
    windows: tuple[ExternalMediaWindowRequest, ...], *, timeout: float | None = None,
) -> tuple[bytes, ...]:
    """Read bounded intervals of the same immutable member, in request order and without partial results."""
    if type(windows) is not tuple or not 1 <= len(windows) <= 32:
        raise ValueError("Invalid retained media batch count")
    return read_external_media_members(client, manifest, tuple((member_id, item) for item in windows),
                                       timeout=timeout)


def read_external_media_members(
    client: Client, manifest: ExternalMediaManifest,
    windows: tuple[tuple[str, ExternalMediaWindowRequest], ...], *, timeout: float | None = None,
) -> tuple[bytes, ...]:
    """Read ordered intervals from frozen members, with one global bounded batch and no partial result."""
    if not isinstance(manifest, ExternalMediaManifest):
        raise ValueError("An authorized retained Dataset media manifest is required")
    if type(windows) is not tuple or not 1 <= len(windows) <= 32:
        raise ValueError("Invalid retained media batch count")
    members = {item.member_id: item for item in manifest.members}
    ids = set()
    requested = []
    for selected in windows:
        if type(selected) is not tuple or len(selected) != 2:
            raise ValueError("Invalid retained media member and interval")
        member_id, item = selected
        member = members.get(member_id) if type(member_id) is str else None
        if (member is None or not isinstance(item, ExternalMediaWindowRequest)
                or not member.offset <= item.offset <= member.offset + member.length - item.length
                or item.request_id in ids):
            raise ValueError("Retained media batch exceeds its authorized extent or reply budget")
        ids.add(item.request_id)
        requested.append({"memberId": member_id, "requestId": item.request_id, "offset": item.offset,
                          "length": item.length})
    total = sum(item.length for _, item in windows)
    if total > 256 * 1024:
        raise ValueError("Retained media batch exceeds its authorized extent or reply budget")

    dataset = manifest.dataset
    identity = {"manifestSha256": dataset.manifest_sha256, "mediaRootSha256": manifest.media_root_sha256}
    body = {**identity, "windows": requested}
    deadline = _dataset_deadline(timeout)
    _check_expiry(dataset.retention_until)
    raw = client._post_binary(_path(dataset) + "/windows", body=body, timeout=_remaining_timeout(deadline),
                              content_type=_BATCH_CONTENT_TYPE,
                              response_limit=_BATCH_PREFIX_LENGTH + _BATCH_RECEIPT_LIMIT + total)
    _remaining_timeout(deadline)
    _check_expiry(dataset.retention_until)
    result = _read_window_envelope(raw, identity, windows)
    _remaining_timeout(deadline)
    _check_expiry(dataset.retention_until)
    return result


def _read_window_envelope(raw: bytes, identity: dict,
                          windows: tuple[tuple[str, ExternalMediaWindowRequest], ...]) -> tuple[bytes, ...]:
    result = []
    try:
        if len(raw) < _BATCH_PREFIX_LENGTH or not raw.startswith(_BATCH_HEADER):
            raise ValueError
        metadata_size = int.from_bytes(raw[len(_BATCH_HEADER):_BATCH_PREFIX_LENGTH], byteorder="big")
        cursor = _BATCH_PREFIX_LENGTH + metadata_size
        if not 1 <= metadata_size <= _BATCH_RECEIPT_LIMIT or len(raw) != cursor + sum(item.length for _, item in windows):
            raise ValueError
        response = RestTransport._decode(raw[_BATCH_PREFIX_LENGTH:cursor])
        if (set(response) != set(identity) | {"windows"}
                or any(response[key] != value for key, value in identity.items())
                or type(response["windows"]) is not list or len(response["windows"]) != len(windows)):
            raise ValueError
        for part, (member_id, request) in zip(response["windows"], windows):
            if (type(part) is not dict or set(part) != {"requestId", "memberId", "offset", "length", "windowSha256", "status"}
                    or part["memberId"] != member_id or part["requestId"] != request.request_id or type(part["offset"]) is not int
                    or part["offset"] != request.offset or type(part["length"]) is not int
                    or part["length"] != request.length or part["status"] != "complete"
                    or not _digest(part["windowSha256"])):
                raise ValueError
            data = raw[cursor:cursor + request.length]
            if sha256(data).hexdigest() != part["windowSha256"]:
                raise ValueError
            result.append(data)
            cursor += request.length
    except (ValueError, TypeError, ProtocolError) as exc:
        raise ProtocolError("Worker media batch differs from the authorized immutable windows") from exc
    return tuple(result)


@dataclass(frozen=True, slots=True)
class ExternalMediaSimilarityReview:
    """Producer-attested model and reviewed-report identity, not unchecked candidate approvals."""

    model_sha256: str
    report_sha256: str
    index_generation: str
    metric: str
    threshold: int
    modalities: tuple[str, ...]
    source_binding_sha256: str | None = None


def _similarity_review(wire: object) -> ExternalMediaSimilarityReview:
    if type(wire) is not dict or set(wire) - {"sourceBindingSha256"} != {
        "modelSha256", "reportSha256", "indexGeneration", "metric", "threshold", "modalities",
    }:
        raise ValueError("Expected one complete similarity evidence record")
    if "sourceBindingSha256" in wire and not _digest(wire["sourceBindingSha256"]):
        raise ValueError("Invalid retained similarity content binding")
    model, report, generation = wire["modelSha256"], wire["reportSha256"], wire["indexGeneration"]
    metric, threshold, modalities = wire["metric"], wire["threshold"], wire["modalities"]
    maximum = 64 if metric == "HAMMING_64" else 2_000_000 if metric == "COSINE_DISTANCE_PPM" else -1
    if (not _digest(model) or not _digest(report) or not isinstance(generation, str)
            or fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}", generation) is None
            or type(threshold) is not int or not 0 <= threshold <= maximum
            or type(modalities) is not list or not 1 <= len(modalities) <= 5
            or any(not isinstance(item, str) or item not in (
                "TEXT", "IMAGE", "AUDIO", "VIDEO", "POINT_CLOUD") for item in modalities)
            or modalities != sorted(set(modalities)) or (metric == "HAMMING_64" and modalities != ["IMAGE"])):
        raise ValueError("Invalid immutable similarity evidence")
    return ExternalMediaSimilarityReview(model, report, generation, metric, threshold, tuple(modalities),
                                         wire.get("sourceBindingSha256"))


@dataclass(frozen=True, slots=True)
class ExternalMediaQualityDecision:
    """The stored passing quality evidence, not an independent access grant."""

    algorithm: str
    definition_sha256: str
    media_root_sha256: str
    policy_sha256: str
    allowed_uses: tuple[str, ...]
    split_counts: tuple[tuple[str, int], ...]
    similarity_evidence: ExternalMediaSimilarityReview | None = None
    slice_digests_sha256: str | None = None


def get_external_media_quality(
    client: Client, manifest: ExternalMediaManifest, *, timeout: float | None = None,
) -> ExternalMediaQualityDecision:
    """Read exact metadata-only passing quality evidence under the current Dataset authorization."""
    if not isinstance(manifest, ExternalMediaManifest):
        raise ValueError("An authorized retained Dataset media manifest is required")
    dataset = manifest.dataset
    deadline = _dataset_deadline(timeout)
    _check_expiry(dataset.retention_until)
    query = urlencode({"manifestSha256": dataset.manifest_sha256, "mediaRootSha256": manifest.media_root_sha256})
    page_count = 1 if manifest.member_count is None else (manifest.member_count + _PAGE_MEMBERS - 1) // _PAGE_MEMBERS
    previous = None
    for _ in range(2 * page_count + 1):
        status, response = client._request_json("GET", _path(dataset) + "/quality?" + query,
                timeout=_remaining_timeout(deadline), response_limit=4096, accepted=(200, 202))
        if status == 200:
            break
        if (manifest.proof_format != _PAGED_PROOF_FORMAT or type(response) is not dict
                or set(response) != {"manifestSha256", "authorizationGeneration", "authorizationCheckedPages", "totalPages"}
                or response["manifestSha256"] != dataset.manifest_sha256 or response["totalPages"] != page_count
                or type(response["authorizationGeneration"]) is not int or response["authorizationGeneration"] < 1
                or type(response["authorizationCheckedPages"]) is not int
                or not 0 <= response["authorizationCheckedPages"] < page_count):
            raise ProtocolError("Invalid original quality authorization progress")
        current = (response["authorizationGeneration"], response["authorizationCheckedPages"])
        if previous is not None and current <= previous:
            raise ProtocolError("Original quality authorization did not advance")
        previous = current
    else:
        raise ProtocolError("Original quality authorization exceeded bounded progress")
    _remaining_timeout(deadline)
    _check_expiry(dataset.retention_until)
    try:
        if (set(response) != {"manifestSha256", "decision"}
                or response["manifestSha256"] != dataset.manifest_sha256):
            raise ValueError
        decision = response["decision"]
        fields = {"algorithm", "definitionSha256", "proofRootSha256", "policySha256", "allowedUses", "splitCounts"}
        if (type(decision) is not dict or set(decision) - {"similarityEvidence", "sliceDigestsSha256"} != fields
                or decision["algorithm"] != ("dataset-media-exact-v2" if manifest.proof_format == _PAGED_PROOF_FORMAT
                    else "dataset-media-exact-v1")
                or (manifest.proof_format == _PAGED_PROOF_FORMAT and "sliceDigestsSha256" not in decision)
                or not _digest(decision["definitionSha256"]) or not _digest(decision["policySha256"])
                or ("sliceDigestsSha256" in decision and not _digest(decision["sliceDigestsSha256"]))
                or decision["proofRootSha256"] != manifest.media_root_sha256):
            raise ValueError
        uses, counts = decision["allowedUses"], decision["splitCounts"]
        if (type(uses) is not list or not uses or len(uses) > 2
                or any(type(item) is not str or item not in {"TRAINING", "EVALUATION"} for item in uses)
                or uses != sorted(set(uses)) or type(counts) is not dict or not counts
                or not set(counts) <= {"TRAIN", "VALIDATION", "TEST"}
                or any(type(count) is not int or not 1 <= count <= (_MAX_PAGED_MEMBERS if manifest.proof_format else _MAX_MEMBERS)
                       for count in counts.values())
                or sum(counts.values()) != (manifest.member_count if manifest.proof_format else len(manifest.members))):
            raise ValueError
        review = _similarity_review(decision["similarityEvidence"]) if "similarityEvidence" in decision else None
        if manifest.proof_format == _PAGED_PROOF_FORMAT and review is not None and review.source_binding_sha256 is None:
            raise ValueError("Original paged similarity review requires verified retained content binding")
        if review is not None and review.source_binding_sha256 is not None and "sliceDigestsSha256" not in decision:
            raise ValueError("Source-bound similarity evidence requires its verified slice roster")
        return ExternalMediaQualityDecision(decision["algorithm"], decision["definitionSha256"],
                decision["proofRootSha256"], decision["policySha256"], tuple(uses), tuple(sorted(counts.items())),
                review,
                decision.get("sliceDigestsSha256"))
    except (ValueError, TypeError) as exc:
        raise ProtocolError("Dataset media quality response differs from its original immutable proof") from exc
