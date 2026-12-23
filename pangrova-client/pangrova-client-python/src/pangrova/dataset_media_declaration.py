"""Bounded immutable declaration pages for the original retained Dataset owner."""
from __future__ import annotations

import hashlib
import json
import sqlite3
import struct
from collections.abc import Iterable, Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from uuid import UUID
from datetime import datetime
from tempfile import TemporaryDirectory
from re import compile as compile_regex, fullmatch
from typing import TYPE_CHECKING

from .dataset_client import _dataset_deadline, _remaining_timeout, _version_path
from .errors import ProtocolError

if TYPE_CHECKING:
    from .client import Client

FORMAT = "dataset-media-declarations-v2"
QUALITY_FORMAT = "dataset-media-quality-declarations-v2"
MAX_MEMBERS = 100_000_000
_PAGE_MEMBERS = 8


def _digest(value: object) -> bool:
    return type(value) is str and fullmatch("[0-9a-f]{64}", value) is not None


def _canonical_uuid(value: object) -> bool:
    try:
        return type(value) is str and str(UUID(value)) == value
    except (ValueError, TypeError):
        return False


def _bounded_text(value: object, maximum: int) -> bool:
    return type(value) is str and bool(value.strip()) and len(value.encode("utf-8")) <= maximum


def _canonical_instant(value: object) -> bool:
    if type(value) is not str or fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
                                         r"(?:\.[0-9]{3}(?:[0-9]{3})?(?:[0-9]{3})?)?Z", value) is None:
        return False
    if "." in value and value[:-1].endswith("000"):
        return False
    try:
        # Java Instant's UTC suffix and nanosecond groups were checked above.
        # Python 3.10's fromisoformat cannot parse those; only check the calendar here.
        datetime.fromisoformat(value[:19])
        return True
    except ValueError:
        return False


def _validate_member(member: dict) -> None:
    fields = {"memberId", "stageId", "stageRevision", "profileName", "profileIncarnation",
              "profileRevision", "path", "object", "objectSha256", "offset", "length"}
    if (type(member) is not dict or set(member) != fields
            or not _bounded_text(member["memberId"], 128) or not _canonical_uuid(member["stageId"])
            or not _canonical_instant(member["stageRevision"]) or not _bounded_text(member["profileName"], 255)
            or not _canonical_uuid(member["profileIncarnation"]) or not _bounded_text(member["path"], 1024)
            or type(member["profileRevision"]) is not int or not 1 <= member["profileRevision"] < (1 << 63)
            or not _digest(member["objectSha256"])):
        raise ValueError("Invalid original declared Stage member")
    obj = member["object"]
    if (type(obj) is not dict or set(obj) != {"provider", "scopeSha256", "objectKey", "versionId", "sizeBytes"}
            or obj["provider"] != "S3" or not _digest(obj["scopeSha256"])
            or not _bounded_text(obj["objectKey"], 1024) or not _bounded_text(obj["versionId"], 1024)
            or obj["versionId"] == "null" or any(ord(char) < 32 or char == " " for char in obj["versionId"])
            or any(char in obj["objectKey"] for char in ("%", "\\", "?", "#", " "))
            or any(ord(char) < 32 or ord(char) == 127 for char in obj["objectKey"])
            or any(not part or part in (".", "..") for part in obj["objectKey"].split("/"))
            or type(obj["sizeBytes"]) is not int
            or not 0 <= obj["sizeBytes"] < (1 << 63) or type(member["offset"]) is not int
            or type(member["length"]) is not int or not 0 <= member["offset"] <= obj["sizeBytes"]
            or not 0 <= member["length"] <= obj["sizeBytes"] - member["offset"]):
        raise ValueError("Invalid original declared immutable object extent")


# Jackson uses upper-case hexadecimal control escapes. Consume complete escape tokens
# so that the literal characters "\\u000b" are never mistaken for an actual escape.
_JSON_ESCAPE = compile_regex(r'\\(?:["\\/bfnrt]|u[0-9a-f]{4})')


def _java_order(value):
    """Mirror the original Java definition's UTF-16 field ordering, not member ID ordering."""
    if isinstance(value, dict):
        return {key: _java_order(value[key]) for key in sorted(value, key=lambda name: name.encode("utf-16-be"))}
    if isinstance(value, list):
        return [_java_order(item) for item in value]
    return value


def _canonical_java_json(value) -> bytes:
    wire = json.dumps(_java_order(value), ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    if "\\u" in wire:
        wire = _JSON_ESCAPE.sub(lambda match: match[0][:2] + match[0][2:].upper()
                                if match[0].startswith("\\u") else match[0], wire)
    return wire.encode("utf-8")


def canonical_declaration(declaration: dict) -> bytes:
    """Normalize at most eight declared members exactly as the immutable server declaration."""
    if (type(declaration) is not dict or not {"members"} <= set(declaration)
            or set(declaration) - {"members", "managedPublications", "sourceAssociations"}
            or type(declaration["members"]) is not list
            or not 1 <= len(declaration["members"]) <= _PAGE_MEMBERS):
        raise ValueError("Invalid bounded Dataset media declaration")
    members = declaration["members"]
    for member in members:
        _validate_member(member)
    members = sorted(members, key=lambda member: member["memberId"].encode("utf-8"))
    ids = {member["memberId"] for member in members}
    managed = declaration.get("managedPublications", {})
    if (len(ids) != len(members) or type(managed) is not dict or not set(managed) <= ids
            or any(not _canonical_uuid(value) for value in managed.values())):
        raise ValueError("Invalid original managed publication or duplicate member")
    associations = declaration.get("sourceAssociations", {})
    if (type(associations) is not dict
            or (associations and (set(associations) != ids or managed
                or any(type(value) is not str or not value.strip()
                       or len(value.encode("utf-8")) > 2048
                       or len(value.split(".")) != 3 or any(not part.strip() for part in value.split("."))
                       for value in associations.values())))):
        raise ValueError("Paged media source association must cover every ordinary member")
    targets = set()
    bytes_to_verify = 0
    for member in members:
        if member["memberId"] in managed:
            continue
        target = tuple(member[key] for key in ("stageId", "stageRevision", "profileName", "profileIncarnation",
                                              "profileRevision", "path", "objectSha256")) + tuple(
            member["object"][key] for key in ("provider", "scopeSha256", "objectKey", "versionId", "sizeBytes"))
        if target not in targets:
            bytes_to_verify += member["object"]["sizeBytes"]
            targets.add(target)
    if bytes_to_verify > 64 * 1024 * 1024:
        raise ValueError("Dataset declaration exceeds the original page proof work budget")
    canonical = {"members": members}
    if managed:
        canonical["managedPublications"] = managed
    if associations:
        canonical["sourceAssociations"] = associations
    wire = _canonical_java_json(canonical)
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


_VALIDATOR_THRESHOLDS = {
    "minimumMemberRequiredPpm", "minimumRequiredPpm", "maximumMemberMissingSensorPpm",
    "maximumMissingSensorPpm", "maximumClockDeviationNanos", "minimumCategories", "minimumSources",
    "minimumRegions", "minimumScenes",
}
_VALIDATOR_OBSERVATIONS = {
    "memberId", "sliceSha256", "mediaValid", "sourceAllowed", "labelConsistent", "requiredFields",
    "presentFields", "expectedSensors", "missingSensors", "clockDeviationNanos",
    "category", "source", "region", "scene",
}


_MIN_EVENT_MILLIS = -62_135_596_800_000
_MAX_EVENT_MILLIS = 253_402_300_799_999


def _epoch_millis(value) -> bool:
    return type(value) is int and _MIN_EVENT_MILLIS <= value <= _MAX_EVENT_MILLIS


def _validate_time_coverage(rule: dict) -> None:
    fields = {"windowStartEpochMillis", "windowEndEpochMillis", "bucketMillis", "minimumBuckets"}
    if (type(rule) is not dict or set(rule) != fields
            or not _epoch_millis(rule["windowStartEpochMillis"])
            or not _epoch_millis(rule["windowEndEpochMillis"])
            or type(rule["bucketMillis"]) is not int or type(rule["minimumBuckets"]) is not int):
        raise ValueError("Invalid original UTC time coverage horizon")
    duration = rule["windowEndEpochMillis"] - rule["windowStartEpochMillis"]
    if (not 1 <= rule["bucketMillis"] <= duration
            or not 1 <= rule["minimumBuckets"] <= min(256, 1 + (duration - 1) // rule["bucketMillis"])):
        raise ValueError("Invalid original UTC time coverage bounds")


def _require_event_time(assignment: dict, plan: dict | None) -> None:
    observation = assignment.get("validatorObservation")
    rule = plan["thresholds"].get("timeCoverage") if plan is not None else None
    event = observation.get("eventTime") if observation is not None else None
    if (rule is None) != (event is None):
        raise ValueError("Frozen time coverage requires every original event observation")
    if rule is not None and not rule["windowStartEpochMillis"] <= event["epochMillis"] < rule["windowEndEpochMillis"]:
        raise ValueError("Original event time is outside the frozen UTC horizon")


def _validate_validator_plan(plan: dict) -> None:
    if (type(plan) is not dict or set(plan) != {"producerIdentitySha256", "validatorArtifactSha256", "thresholds"}
            or not _digest(plan["producerIdentitySha256"]) or not _digest(plan["validatorArtifactSha256"])
            or type(plan["thresholds"]) is not dict
            or not _VALIDATOR_THRESHOLDS <= set(plan["thresholds"]) <= _VALIDATOR_THRESHOLDS | {"timeCoverage"}):
        raise ValueError("Invalid original producer-attested validator plan")
    for key, value in plan["thresholds"].items():
        if key == "timeCoverage":
            _validate_time_coverage(value)
            continue
        maximum = 1_000_000 if key.endswith("Ppm") else (2**63 - 1 if key == "maximumClockDeviationNanos" else 256)
        if type(value) is not int or not 0 <= value <= maximum:
            raise ValueError("Invalid bounded original validator thresholds")


def _validate_validator_observation(observation: dict, member_id: str) -> None:
    if (type(observation) is not dict
            or not _VALIDATOR_OBSERVATIONS <= set(observation) <= _VALIDATOR_OBSERVATIONS | {"eventTime"}
            or observation["memberId"] != member_id or not _digest(observation["sliceSha256"])
            or any(type(observation[key]) is not bool for key in ("mediaValid", "sourceAllowed", "labelConsistent"))
            or any(type(observation[key]) is not int for key in ("requiredFields", "presentFields",
                                                               "expectedSensors", "missingSensors", "clockDeviationNanos"))
            or not 1 <= observation["requiredFields"] <= 1_000_000
            or not 0 <= observation["presentFields"] <= observation["requiredFields"]
            or not 0 <= observation["expectedSensors"] <= 1_000_000
            or not 0 <= observation["missingSensors"] <= observation["expectedSensors"]
            or not 0 <= observation["clockDeviationNanos"] <= 2**63 - 1
            or any(type(observation[key]) is not str or not fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}",
                    observation[key]) for key in ("category", "source", "region", "scene"))):
        raise ValueError("Invalid bounded original validator observation")
    if "eventTime" in observation:
        event = observation["eventTime"]
        if (type(event) is not dict or set(event) != {"epochMillis", "evidenceSliceSha256"}
                or not _epoch_millis(event["epochMillis"])
                or event["evidenceSliceSha256"] != observation["sliceSha256"]):
            raise ValueError("Invalid original event time evidence")


def canonical_quality_declaration(value: dict) -> bytes:
    """Canonical bounded assignments for the exact original media page."""
    if (type(value) is not dict or set(value) != {"assignments"} or type(value["assignments"]) is not list
            or not 1 <= len(value["assignments"]) <= _PAGE_MEMBERS):
        raise ValueError("Invalid bounded original quality assignment page")
    assignments = value["assignments"]
    if any(type(item) is not dict or not {"memberId", "groupId", "split"} <= set(item) <= {"memberId", "groupId", "split", "cohorts", "validatorObservation"}
           or not _bounded_text(item["memberId"], 128) or not _bounded_text(item["groupId"], 128)
           or item["split"] not in ("TRAIN", "VALIDATION", "TEST") for item in assignments):
        raise ValueError("Invalid frozen original media quality assignment")
    canonical = []
    for item in assignments:
        if "validatorObservation" in item:
            _validate_validator_observation(item["validatorObservation"], item["memberId"])
        if "cohorts" not in item:
            canonical.append(item)
            continue
        cohorts = item["cohorts"]
        if (type(cohorts) is not list or not 1 <= len(cohorts) <= 16
                or any(type(cohort) is not dict or set(cohort) != {"id", "kind", "evidenceSha256"}
                       or not _bounded_text(cohort["id"], 128)
                       or cohort["kind"] not in ("DOCUMENT", "EPISODE", "DRIVE", "REVIEWED_NEAR_DUPLICATE")
                       or not _digest(cohort["evidenceSha256"]) for cohort in cohorts)
                or len({cohort["id"] for cohort in cohorts}) != len(cohorts)):
            raise ValueError("Invalid bounded original overlapping cohorts")
        canonical.append({**item, "cohorts": sorted(cohorts, key=lambda cohort: cohort["id"].encode("utf-8"))})
    ordered = sorted(canonical, key=lambda item: item["memberId"].encode("utf-8"))
    if len({item["memberId"] for item in ordered}) != len(ordered):
        raise ValueError("Duplicate original media quality assignment")
    return _canonical_java_json({"assignments": ordered})


def quality_leaf_sha256(ordinal: int, declaration: dict) -> str:
    if type(ordinal) is not int or not 0 <= ordinal < MAX_MEMBERS // _PAGE_MEMBERS:
        raise ValueError("Invalid quality assignment page ordinal")
    wire = canonical_quality_declaration(declaration)
    return hashlib.sha256(b"\x07" + struct.pack(">II", ordinal, len(declaration["assignments"]))
                          + hashlib.sha256(wire).digest()).hexdigest()


def quality_combine(left: str, right: str) -> str:
    if not _digest(left) or not _digest(right):
        raise ValueError("Invalid original quality commitment branch")
    return hashlib.sha256(b"\x08" + bytes.fromhex(left) + bytes.fromhex(right)).hexdigest()


def quality_empty_sha256(level: int) -> str:
    if type(level) is not int or not 0 <= level <= 24:
        raise ValueError("Invalid original quality tree depth")
    digest = hashlib.sha256(b"\x09").hexdigest()
    for _ in range(level):
        digest = quality_combine(digest, digest)
    return digest


def _hash_frames(*values: str) -> str:
    digest = hashlib.sha256()
    for value in values:
        data = value.encode("utf-8")
        digest.update(struct.pack(">I", len(data)))
        digest.update(data)
    return digest.hexdigest()


def build_paged_similarity_source_binding(review: dict, selected_pages: Iterable[dict[str, str]]) -> str:
    """Source content commitment for an application-attested report, not executed ANN evidence.

    Pass one ordered original declaration page of actual selected-byte digests at a time.
    The original server independently computes the same commitment from verified retained bytes.
    """
    from .dataset_external_media import _similarity_review
    metadata = _similarity_review(review)
    chain = _hash_frames("dataset-paged-similarity-slice-seed-v1")
    count, prior_width, prior_member = 0, _PAGE_MEMBERS, None
    for ordinal, selected in enumerate(selected_pages):
        if (type(selected) is not dict or not 1 <= len(selected) <= _PAGE_MEMBERS or prior_width != _PAGE_MEMBERS
                or count + len(selected) > MAX_MEMBERS
                or any(not _bounded_text(member, 128) or not _digest(digest) for member, digest in selected.items())):
            raise ValueError("Invalid bounded original similarity source page")
        frames = ["dataset-paged-similarity-slice-page-v1", str(ordinal), str(len(selected))]
        for member, digest in sorted(selected.items(), key=lambda item: item[0].encode("utf-8")):
            encoded = member.encode("utf-8")
            if prior_member is not None and encoded <= prior_member:
                raise ValueError("Original similarity source pages must be globally ordered and unique")
            prior_member = encoded
            frames.extend((member, digest))
        chain = _hash_frames("dataset-paged-similarity-slice-chain-v1", chain, _hash_frames(*frames))
        count += len(selected)
        prior_width = len(selected)
    if not count:
        raise ValueError("Original similarity source roster is empty")
    return _hash_frames("dataset-paged-similarity-source-binding-v1", metadata.model_sha256,
                        metadata.report_sha256, metadata.index_generation, metadata.metric, str(metadata.threshold),
                        str(len(metadata.modalities)), *metadata.modalities, str(count), chain)


def _validate_quality_header(header: dict) -> None:
    if (type(header) is not dict or not {"format", "revision", "allowedUses", "minimumCounts",
            "memberCount", "rootSha256"} <= set(header) <= {"format", "revision", "allowedUses", "minimumCounts",
            "memberCount", "rootSha256", "validatorPlan", "similarityEvidence"}
            or header["format"] != QUALITY_FORMAT or not _bounded_text(header["revision"], 128)
            or type(header["memberCount"]) is not int or not 1 <= header["memberCount"] <= MAX_MEMBERS
            or not _digest(header["rootSha256"]) or type(header["allowedUses"]) is not list
            or not 1 <= len(header["allowedUses"]) <= 2
            or any(use not in ("TRAINING", "EVALUATION") for use in header["allowedUses"])
            or len(set(header["allowedUses"])) != len(header["allowedUses"])
            or type(header["minimumCounts"]) is not dict or not header["minimumCounts"]
            or any(split not in ("TRAIN", "VALIDATION", "TEST") or type(count) is not int
                   or not 1 <= count <= header["memberCount"]
                   for split, count in header["minimumCounts"].items())
            or sum(header["minimumCounts"].values()) > header["memberCount"]):
        raise ValueError("Invalid immutable paged quality policy")
    if "validatorPlan" in header:
        _validate_validator_plan(header["validatorPlan"])
    if "similarityEvidence" in header:
        from .dataset_external_media import _similarity_review
        if _similarity_review(header["similarityEvidence"]).source_binding_sha256 is None:
            raise ValueError("Original similarity review requires exact retained source content")


def _quality_request(header, ordinal, declaration, siblings, media_header, media_declaration):
    _validate_quality_header(header)
    if header["memberCount"] != media_header["memberCount"]:
        raise ValueError("Paged quality cardinality differs from its original media root")
    wire = canonical_quality_declaration(declaration)
    assignments = json.loads(wire)["assignments"]
    media = json.loads(canonical_declaration(media_declaration))["members"]
    if any(("validatorObservation" in item) != ("validatorPlan" in header) for item in assignments):
        raise ValueError("Original validator plan must cover every declared member")
    for item in assignments:
        _require_event_time(item, header.get("validatorPlan"))
    if [item["memberId"] for item in assignments] != [item["memberId"] for item in media]:
        raise ValueError("Paged quality must cover its exact original media page")
    pages = (header["memberCount"] + _PAGE_MEMBERS - 1) // _PAGE_MEMBERS
    depth = (pages - 1).bit_length()
    if not isinstance(siblings, tuple) or len(siblings) != depth:
        raise ValueError("Invalid original quality membership path")
    current = quality_leaf_sha256(ordinal, declaration)
    for level, sibling in enumerate(siblings):
        position = ordinal >> level
        if ((position ^ 1) << level) >= pages and sibling != quality_empty_sha256(level):
            raise ValueError("Noncanonical original quality padding")
        current = quality_combine(sibling, current) if position & 1 else quality_combine(current, sibling)
    if current != header["rootSha256"]:
        raise ValueError("Paged quality declaration differs from its original root")
    return {"assignments": assignments, "siblings": list(siblings)}


def append_media_declaration(client: Client, catalog: str, schema: str, name: str, version: int,
                             header: dict, ordinal: int, declaration: dict, siblings: tuple[str, ...],
                             *, quality_header: dict | None = None, quality_page: dict | None = None,
                             quality_siblings: tuple[str, ...] | None = None, timeout: float | None = None) -> dict:
    """Append one media page and its optional exact frozen quality assignments atomically."""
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
    body = {"declaration": json.loads(canonical_declaration(declaration)), "siblings": list(siblings)}
    if any(value is not None for value in (quality_header, quality_page, quality_siblings)):
        if any(value is None for value in (quality_header, quality_page, quality_siblings)):
            raise ValueError("Original quality assignment declaration requires all commitment fields")
        body["quality"] = _quality_request(quality_header, ordinal, quality_page, quality_siblings, header, declaration)
    _, result = client._request_json("PUT", path, body=body,
                                     timeout=_remaining_timeout(deadline), response_limit=8192)
    if result != header:
        raise ProtocolError("Declaration response differs from its original immutable root")
    return result


class BuiltMediaDeclaration:
    """A caller-local, disk-backed preparation, never a server catalog or a retained media grant."""

    def __init__(self, database: sqlite3.Connection, header: dict, empty_digest=empty_sha256):
        self._database = database
        self._header = dict(header)
        self._empty_digest = empty_digest

    @property
    def header(self) -> dict:
        return dict(self._header)

    def pages(self) -> Iterator[tuple[int, dict, tuple[str, ...]]]:
        count = (self._header["memberCount"] + _PAGE_MEMBERS - 1) // _PAGE_MEMBERS
        depth = (count - 1).bit_length()
        for ordinal, wire in self._database.execute("SELECT ordinal,wire FROM pages ORDER BY ordinal"):
            siblings = []
            for level in range(depth):
                sibling = (ordinal >> level) ^ 1
                if (sibling << level) >= count:
                    siblings.append(self._empty_digest(level))
                else:
                    row = self._database.execute("SELECT digest FROM nodes WHERE level=? AND ordinal=?",
                                                 (level, sibling)).fetchone()
                    if row is None:
                        raise ProtocolError("Local prepared declaration tree is incomplete")
                    siblings.append(row[0])
            yield ordinal, json.loads(wire), tuple(siblings)


@contextmanager
def _build_declaration(pages, member_field, normalize, leaf_hash, branch_hash, empty_digest, make_header,
                       scratch_directory) -> Iterator[BuiltMediaDeclaration]:
    """One disk-backed ordered page preparation, with independent commitment domains."""
    with TemporaryDirectory(prefix="pangrova-media-declaration-", dir=scratch_directory) as scratch:
        with closing(sqlite3.connect(Path(scratch) / "declaration.sqlite")) as database:
            database.execute("CREATE TABLE pages(ordinal INTEGER PRIMARY KEY, wire TEXT NOT NULL)")
            database.execute("CREATE TABLE nodes(level INTEGER NOT NULL, ordinal INTEGER NOT NULL, digest TEXT NOT NULL,"
                             "PRIMARY KEY(level,ordinal))")
            count = 0
            page_count = 0
            previous = b""
            last_width = _PAGE_MEMBERS
            for declaration in pages:
                if last_width != _PAGE_MEMBERS:
                    raise ValueError("Only the terminal declaration page may be short")
                wire = normalize(declaration)
                normalized = json.loads(wire)
                members = normalized[member_field]
                for member in members:
                    identity = member["memberId"].encode("utf-8")
                    if previous >= identity:
                        raise ValueError("Original declaration pages require globally ordered unique members")
                    previous = identity
                last_width = len(members)
                count += last_width
                if count > MAX_MEMBERS:
                    raise ValueError("Original declaration exceeds the admitted member count")
                leaf = leaf_hash(page_count, normalized)
                database.execute("INSERT INTO pages VALUES(?,?)", (page_count, wire.decode("utf-8")))
                database.execute("INSERT INTO nodes VALUES(0,?,?)", (page_count, leaf))
                page_count += 1
                if page_count % 256 == 0:
                    database.commit()
            database.commit()
            if page_count == 0:
                raise ValueError("Original declaration requires at least one page")
            level = 0
            width = page_count
            while width > 1:
                for start in range(0, width, 256):
                    block = database.execute("SELECT ordinal,digest FROM nodes WHERE level=? AND ordinal>=?"
                                             " ORDER BY ordinal LIMIT 256", (level, start)).fetchall()
                    if len(block) != min(256, width - start):
                        raise ProtocolError("Local prepared declaration commitment is incomplete")
                    for index in range(0, len(block), 2):
                        ordinal, left = block[index]
                        right = block[index + 1][1] if index + 1 < len(block) else empty_digest(level)
                        database.execute("INSERT INTO nodes VALUES(?,?,?)",
                                         (level + 1, ordinal // 2, branch_hash(left, right)))
                    database.commit()
                width = (width + 1) // 2
                level += 1
            root = database.execute("SELECT digest FROM nodes WHERE level=? AND ordinal=0", (level,)).fetchone()
            if root is None:
                raise ProtocolError("Local prepared declaration has no commitment root")
            yield BuiltMediaDeclaration(database, make_header(count, root[0]), empty_digest)



@contextmanager
def build_media_declaration(pages: Iterable[dict], *, scratch_directory: Path | None = None
                            ) -> Iterator[BuiltMediaDeclaration]:
    """Prepare arbitrarily many ordered pages with bounded memory and caller-owned temporary metadata."""
    with _build_declaration(pages, "members", canonical_declaration, leaf_sha256, combine, empty_sha256,
                            lambda count, root: {"format": FORMAT, "memberCount": count, "rootSha256": root},
                            scratch_directory) as prepared:
        yield prepared


@contextmanager
def build_quality_declaration(pages: Iterable[dict], *, revision: str, allowed_uses: list[str],
                              minimum_counts: dict[str, int], scratch_directory: Path | None = None,
                              validator_plan: dict | None = None, similarity_evidence: dict | None = None
                              ) -> Iterator[BuiltMediaDeclaration]:
    """Prepare the immutable original quality assignment commitment, not a passing quality decision."""
    def make_header(count, root):
        header = {"format": QUALITY_FORMAT, "revision": revision, "allowedUses": sorted(allowed_uses),
                  "minimumCounts": dict(minimum_counts), "memberCount": count, "rootSha256": root}
        if validator_plan is not None:
            header["validatorPlan"] = validator_plan
        if similarity_evidence is not None:
            header["similarityEvidence"] = similarity_evidence
        _validate_quality_header(header)
        return header
    def observed_pages():
        if validator_plan is not None:
            _validate_validator_plan(validator_plan)
        for page in pages:
            assignments = json.loads(canonical_quality_declaration(page))["assignments"]
            if any(("validatorObservation" in item) != (validator_plan is not None) for item in assignments):
                raise ValueError("Original validator plan must cover every declared member")
            for item in assignments:
                _require_event_time(item, validator_plan)
            yield page
    with _build_declaration(observed_pages(), "assignments", canonical_quality_declaration, quality_leaf_sha256,
                            quality_combine, quality_empty_sha256, make_header, scratch_directory) as prepared:
        yield prepared


def publish_paged_media(client: Client, catalog: str, schema: str, name: str, version: int,
                        header: dict, *, timeout: float | None = None) -> dict:
    """Resume one original verified page per SQL publish call, until its original root is atomically visible."""
    if (type(header) is not dict or set(header) != {"format", "memberCount", "rootSha256"}
            or header["format"] != FORMAT or type(header["memberCount"]) is not int
            or not 1 <= header["memberCount"] <= MAX_MEMBERS or not _digest(header["rootSha256"])):
        raise ValueError("Invalid original declaration root")
    pages = (header["memberCount"] + _PAGE_MEMBERS - 1) // _PAGE_MEMBERS
    deadline = _dataset_deadline(timeout)
    path = _version_path(catalog, schema, name, version) + "/external-media/declaration"
    qualified = ".".join('"' + component.replace('"', '""') + '"' for component in (catalog, schema, name))
    sql = f"PUBLISH TRAINING DATASET {qualified} VERSION {version}"
    previous = None
    # One extra full metadata-only pass can recover prior proofs after an authority change.
    # Repeated mutations may require another explicitly resumable call; never an infinite loop.
    budget = None
    attempts = 0
    while budget is None or attempts < budget:
        _, progress = client._request_json("GET", path, timeout=_remaining_timeout(deadline), response_limit=8192)
        if (type(progress) is not dict or set(progress) != {"header", "declaredPages", "verifiedPages", "state",
                                                                "authorityGeneration", "authorityCheckedPages", "qualityProofPages",
                                                                "qualityRequired", "qualityScannedMembers", "derivedAuthority"}
                or progress["header"] != header or type(progress["declaredPages"]) is not int
                or type(progress["verifiedPages"]) is not int
                or not 0 <= progress["verifiedPages"] <= progress["declaredPages"] <= pages
                or type(progress["authorityGeneration"]) is not int or progress["authorityGeneration"] < 0
                or type(progress["authorityCheckedPages"]) is not int
                or not 0 <= progress["authorityCheckedPages"] <= progress["verifiedPages"]
                or type(progress["qualityProofPages"]) is not int
                or not 0 <= progress["qualityProofPages"] <= progress["verifiedPages"]
                or type(progress["qualityRequired"]) is not bool
                or type(progress["qualityScannedMembers"]) is not int
                or not 0 <= progress["qualityScannedMembers"] <= header["memberCount"]
                or (not progress["qualityRequired"] and progress["qualityScannedMembers"] != 0)
                or (not progress["qualityRequired"] and progress["qualityProofPages"] != 0)
                or (progress["authorityGeneration"] == 0 and progress["authorityCheckedPages"] != 0)
                or progress["state"] not in ("DEFINED", "PUBLISHING", "PUBLISHED")):
            raise ProtocolError("Dataset declaration progress differs from its original root")
        derived = progress["derivedAuthority"]
        if (type(derived) is not dict or set(derived) != {"generation", "inputPages", "predecessorPages",
                                                        "inputCheckedPages", "predecessorCheckedPages"}
                or any(type(value) is not int for value in derived.values())
                or derived["generation"] < 0
                or not 0 <= derived["inputCheckedPages"] <= derived["inputPages"] <= (MAX_MEMBERS + 7) // 8
                or not 0 <= derived["predecessorCheckedPages"] <= derived["predecessorPages"] <= (MAX_MEMBERS + 7) // 8
                or (derived["inputCheckedPages"] < derived["inputPages"] and derived["predecessorCheckedPages"])
                or (derived["generation"] == 0 and (derived["inputCheckedPages"] or derived["predecessorCheckedPages"]))):
            raise ProtocolError("Original derived source authority progress differs from its immutable recipe")
        if budget is None:
            budget = (3 * pages + (header["memberCount"] + 127) // 128 + 3
                      + 2 * (derived["inputPages"] + derived["predecessorPages"]))
        attempts += 1
        if progress["declaredPages"] != pages:
            raise ValueError("Complete the original declaration intake before publication")
        if progress["state"] == "PUBLISHED":
            if (progress["verifiedPages"] != pages
                    or (progress["qualityRequired"] and (progress["qualityProofPages"] != pages
                        or progress["qualityScannedMembers"] != header["memberCount"]))
                    or derived["inputCheckedPages"] != derived["inputPages"]
                    or derived["predecessorCheckedPages"] != derived["predecessorPages"]):
                raise ProtocolError("Published media root lacks its complete verified pages, Stage or quality proof")
            return progress
        current = (progress["verifiedPages"], progress["authorityGeneration"], progress["authorityCheckedPages"],
                   progress["qualityProofPages"], progress["qualityRequired"], progress["qualityScannedMembers"],
                   derived["generation"], derived["inputPages"], derived["predecessorPages"],
                   derived["inputCheckedPages"], derived["predecessorCheckedPages"])
        if previous is not None and (current[0] < previous[0] or current[1] < previous[1]
                or current[3] < previous[3] or current[4] != previous[4] or current[5] < previous[5]
                or current[6] < previous[6] or current[7:9] != previous[7:9]
                or (current[6] == previous[6] and (current[9] < previous[9] or current[10] < previous[10]))
                or (current[1] == previous[1] and current[2] < previous[2]) or current == previous):
            raise ProtocolError("Original Dataset media proof did not advance; inspect progress before resuming")
        previous = current
        client.execute_update(sql, timeout=_remaining_timeout(deadline))
    raise ProtocolError("Original Dataset media publication exceeded its bounded proof progress")
