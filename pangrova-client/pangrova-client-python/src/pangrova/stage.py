"""Explicit durable Stage import jobs; no background training or inference."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from enum import Enum
from hashlib import sha256
from hmac import compare_digest
from re import fullmatch
from time import monotonic, sleep
from uuid import UUID

from ._file_identity import bounded_identity_text, relative_object_path
from .client import Client, _positive
from .errors import ProtocolError
from .files import FileEntry
from .models import integer, object_value

_STATES = frozenset({"DISCOVERING", "PREPARING", "WRITING", "CANCEL_REQUESTED", "PUBLISHED", "ABORTED", "FAILED"})
_SOURCE_PHASES = frozenset({"DISCOVERY_PENDING", "DISCOVERED", "PREPARED", "VERIFIED", "JOINED", "PUBLISHED"})
_VERIFIED_PHASES = frozenset({"VERIFIED", "JOINED", "PUBLISHED"})
_MAX_SOURCE_PAGE = 128
_MAX_SOURCES = 4096


def _source_bounds(offset: int, limit: int) -> None:
    if type(offset) is not int or not 0 <= offset <= _MAX_SOURCES or type(limit) is not int or not 1 <= limit <= _MAX_SOURCE_PAGE:
        raise ValueError("Stage source offset or page size is out of bounds")


def _digest(value: object) -> bool:
    return isinstance(value, str) and fullmatch(r"[0-9a-f]{64}", value) is not None


def _uuid(value: str) -> str:
    if type(value) is not str or str(UUID(value)) != value:
        raise ValueError("A canonical UUID is required")
    return value


class StageSelectionMode(str, Enum):
    DISCOVER_CURRENT = "DISCOVER_CURRENT"
    EXPECTED_EXACT = "EXPECTED_EXACT"


class StageDiscoveryFailureCode(str, Enum):
    STAGE_SOURCE_VERSION_CHANGED = "STAGE_SOURCE_VERSION_CHANGED"
    STAGE_SOURCE_SIZE_MISMATCH = "STAGE_SOURCE_SIZE_MISMATCH"
    STAGE_SOURCE_IMMUTABLE_VERSION_UNAVAILABLE = "STAGE_SOURCE_IMMUTABLE_VERSION_UNAVAILABLE"


_DISCOVERY_FAILURE_CODES = frozenset(code.value for code in StageDiscoveryFailureCode)


@dataclass(frozen=True, slots=True)
class StageSource:
    """One requested logical path, optionally constrained to a positively observed immutable version."""

    relative_path: str
    immutable_version_id: str | None = None
    size_bytes: int | None = None

    def __post_init__(self) -> None:
        if not relative_object_path(self.relative_path):
            raise ValueError("Stage source path must be a bounded normalized relative key")
        if (self.immutable_version_id is None) != (self.size_bytes is None):
            raise ValueError("Expected Stage source requires both immutable version and byte size")
        if self.immutable_version_id is not None and (
                not bounded_identity_text(self.immutable_version_id) or self.immutable_version_id == "null"
                or type(self.size_bytes) is not int or not 0 <= self.size_bytes <= (1 << 63) - 1):
            raise ValueError("Expected Stage source requires an immutable version and nonnegative 64-bit size")

    @classmethod
    def from_entry(cls, entry: FileEntry) -> StageSource:
        """Use actual authorized HEAD metadata, never a listing or merely conditional current version."""
        if (not isinstance(entry, FileEntry) or entry.location.kind != "stages" or not entry.head_observed
                or entry.immutable_version_id is None or entry.immutable_version_id != entry.provider_version):
            raise ValueError("An authorized immutable Stage HEAD observation is required")
        return cls(entry.location.path, entry.immutable_version_id, entry.size)

    def to_wire(self) -> dict:
        return {"relativePath": self.relative_path, "immutableVersionId": self.immutable_version_id,
                "sizeBytes": self.size_bytes}


@dataclass(frozen=True, slots=True)
class StageSourceSelection:
    """One coherent selection mode for every source in the same Stage."""

    mode: StageSelectionMode
    sources: tuple[StageSource, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.mode, StageSelectionMode):
            raise ValueError("A typed Stage selection mode is required")
        if (not isinstance(self.sources, Sequence) or isinstance(self.sources, (str, bytes))
                or not 1 <= len(self.sources) <= _MAX_SOURCES):
            raise ValueError("Stage sources must be an explicit sequence")
        sources = tuple(self.sources)
        if not 1 <= len(sources) <= _MAX_SOURCES or any(not isinstance(source, StageSource) for source in sources):
            raise ValueError("Stage sources must be nonempty, explicit and bounded")
        if len({source.relative_path for source in sources}) != len(sources):
            raise ValueError("Stage source paths must be distinct")
        exact = self.mode == StageSelectionMode.EXPECTED_EXACT
        if any((source.immutable_version_id is not None) != exact for source in sources):
            raise ValueError("Stage selection cannot mix current discovery with exact expectations")
        # Java String lexical order is the server's immutable source order.
        object.__setattr__(self, "sources", tuple(sorted(
            sources, key=lambda source: source.relative_path.encode("utf-16-be"))))

    @classmethod
    def discover_current(cls, paths: Sequence[str]) -> StageSourceSelection:
        if (not isinstance(paths, Sequence) or isinstance(paths, (str, bytes))
                or not 1 <= len(paths) <= _MAX_SOURCES):
            raise ValueError("Stage paths must be an explicit sequence")
        return cls(StageSelectionMode.DISCOVER_CURRENT, tuple(StageSource(path) for path in paths))

    @classmethod
    def expected_exact(cls, sources: Sequence[StageSource]) -> StageSourceSelection:
        if (not isinstance(sources, Sequence) or isinstance(sources, (str, bytes))
                or not 1 <= len(sources) <= _MAX_SOURCES):
            raise ValueError("Stage sources must be nonempty, explicit and bounded")
        return cls(StageSelectionMode.EXPECTED_EXACT, tuple(sources))

    def to_wire(self) -> dict:
        return {"mode": self.mode.value, "sources": [source.to_wire() for source in self.sources]}

    @classmethod
    def from_wire(cls, payload: dict) -> StageSourceSelection:
        """Restore the sole typed wire shape without coercion or legacy aliases."""
        if (type(payload) is not dict or set(payload) != {"mode", "sources"}
                or type(payload["mode"]) is not str or type(payload["sources"]) is not list
                or not 1 <= len(payload["sources"]) <= _MAX_SOURCES):
            raise ValueError("Malformed Stage source selection")
        sources = []
        for fields in payload["sources"]:
            if type(fields) is not dict or set(fields) != {"relativePath", "immutableVersionId", "sizeBytes"}:
                raise ValueError("Malformed Stage source selection")
            sources.append(StageSource(fields["relativePath"], fields["immutableVersionId"], fields["sizeBytes"]))
        return cls(StageSelectionMode(payload["mode"]), tuple(sources))


@dataclass(frozen=True, slots=True)
class StageImportRequest:
    import_id: str
    stage_id: str
    destination_table_id: str
    selection: StageSourceSelection

    def __post_init__(self) -> None:
        for value in (self.import_id, self.stage_id, self.destination_table_id):
            _uuid(value)
        if not isinstance(self.selection, StageSourceSelection):
            raise ValueError("One typed Stage source selection is required")

    @classmethod
    def discover_current(cls, import_id: str, stage_id: str, destination_table_id: str,
                         paths: Sequence[str]) -> StageImportRequest:
        return cls(import_id, stage_id, destination_table_id, StageSourceSelection.discover_current(paths))

    @classmethod
    def expected_exact(cls, import_id: str, stage_id: str, destination_table_id: str,
                       sources: Sequence[StageSource]) -> StageImportRequest:
        return cls(import_id, stage_id, destination_table_id, StageSourceSelection.expected_exact(sources))

    def to_wire(self) -> dict:
        return {"importId": self.import_id, "stageId": self.stage_id,
                "destinationTableId": self.destination_table_id, "selection": self.selection.to_wire()}

    def request_sha256(self) -> str:
        """Canonical identity of the saved request, independent of observed source/manifest evidence."""
        digest = sha256()

        def frame(value: str | None):
            raw = None if value is None else value.encode("utf-8")
            digest.update((-1 if raw is None else len(raw)).to_bytes(4, "big", signed=True))
            if raw is not None:
                digest.update(raw)

        for field in ("pangrova.stage-import-request.v1", self.import_id, self.stage_id,
                      self.destination_table_id, self.selection.mode.value, str(len(self.selection.sources))):
            frame(field)
        for source in self.selection.sources:
            frame(source.relative_path)
            frame(source.immutable_version_id)
            frame(None if source.size_bytes is None else str(source.size_bytes))
        return digest.hexdigest()

    @classmethod
    def from_wire(cls, payload: dict) -> StageImportRequest:
        """Restore a saved caller-owned intent; does not submit or observe newer objects."""
        if type(payload) is not dict or set(payload) != {"importId", "stageId", "destinationTableId", "selection"}:
            raise ValueError("Malformed Stage import request")
        return cls(payload["importId"], payload["stageId"], payload["destinationTableId"],
                   StageSourceSelection.from_wire(payload["selection"]))


@dataclass(frozen=True, slots=True)
class StageImportStatus:
    import_id: str
    state: str
    requested_sources: int
    discovered_sources: int
    manifest_sha256: str | None
    failure_code: str | None = None
    request_sha256: str | None = None

    @property
    def terminal(self) -> bool:
        return self.state in {"PUBLISHED", "ABORTED", "FAILED"}

    @classmethod
    def from_wire(cls, body: dict, import_id: str) -> StageImportStatus:
        if (body.get("importId") != import_id or type(body.get("state")) is not str
                or body["state"] not in _STATES):
            raise ProtocolError("Stage import status identity or state differs from the requested job")
        state = body["state"]
        requested = integer(body.get("requestedSources"), "Stage requested sources")
        discovered = integer(body.get("discoveredSources"), "Stage discovered sources")
        digest = body.get("manifestSha256")
        if not 1 <= requested <= _MAX_SOURCES or not 0 <= discovered <= requested:
            raise ProtocolError("Invalid Stage import source counts")
        if digest is not None and (not isinstance(digest, str) or fullmatch(r"[0-9a-f]{64}", digest) is None):
            raise ProtocolError("Invalid Stage import manifest digest")
        if state == "PUBLISHED" and (discovered != requested or digest is None):
            raise ProtocolError("Published Stage import lacks complete source evidence")
        failure = body.get("failureCode")
        if failure is not None and (type(failure) is not str or not failure.strip() or len(failure) > 128
                                    or not failure.isprintable()):
            raise ProtocolError("Invalid Stage import failure code")
        if state == "FAILED" and failure is None:
            raise ProtocolError("Failed Stage import requires its failure code")
        if state not in {"FAILED", "ABORTED"} and failure is not None:
            raise ProtocolError("Unexpected Stage import failure code")
        if failure in _DISCOVERY_FAILURE_CODES and (
                state != "FAILED" or digest is not None or discovered == requested):
            raise ProtocolError("Exact Stage discovery rejection differs from job evidence")
        request_digest = body.get("requestSha256")
        if request_digest is not None and not _digest(request_digest):
            raise ProtocolError("Invalid Stage request identity digest")
        return cls(import_id, state, requested, discovered, digest, failure, request_digest)


@dataclass(frozen=True, slots=True)
class StageImportSource:
    """Logical positive import checkpoint; not a physical object reference or read grant."""

    ordinal: int
    relative_path: str
    phase: str
    source_sha256: str | None
    size_bytes: int | None
    content_sha256: str | None
    mime_type: str | None
    discovery_failure_code: StageDiscoveryFailureCode | None

    @classmethod
    def from_wire(cls, body: object, ordinal: int, published: bool) -> StageImportSource:
        body = object_value(body, "Stage source observation")
        path = body.get("relativePath")
        phase = body.get("phase")
        if (integer(body.get("ordinal"), "Stage source ordinal") != ordinal
                or not relative_object_path(path)
                or type(phase) is not str or phase not in _SOURCE_PHASES
                or (phase == "PUBLISHED") != published):
            raise ProtocolError("Stage source identity or positive checkpoint differs")
        source, size = body.get("sourceSha256"), body.get("sizeBytes")
        content, mime = body.get("contentSha256"), body.get("mimeType")
        if phase == "DISCOVERY_PENDING":
            if source is not None or size is not None:
                raise ProtocolError("Undiscovered Stage source has discovery metadata")
        elif not _digest(source) or integer(size, "Stage source size") < 0:
            raise ProtocolError("Discovered Stage source lacks immutable identity")
        if "discoveryFailureCode" not in body:
            raise ProtocolError("Stage source lacks its explicit discovery failure field")
        failure = body["discoveryFailureCode"]
        if failure is not None and (type(failure) is not str or failure not in _DISCOVERY_FAILURE_CODES
                                    or phase != "DISCOVERY_PENDING"):
            raise ProtocolError("Stage source discovery failure differs from positive evidence")
        if phase in _VERIFIED_PHASES:
            if not _digest(content) or not bounded_identity_text(mime):
                raise ProtocolError("Verified Stage source lacks content metadata")
        elif content is not None or mime is not None:
            raise ProtocolError("Unverified Stage source has content metadata")
        return cls(ordinal, path, phase, source, size, content, mime,
                   StageDiscoveryFailureCode(failure) if failure is not None else None)


@dataclass(frozen=True, slots=True)
class StageImportSourcePage:
    """A bounded live page and its consistent job status; no cross-page frozen snapshot."""

    status: StageImportStatus
    offset: int
    next_offset: int | None
    sources: tuple[StageImportSource, ...]

    @classmethod
    def from_wire(cls, body: dict, import_id: str, offset: int, limit: int) -> StageImportSourcePage:
        status = StageImportStatus.from_wire(object_value(body.get("status"), "Stage job status"), import_id)
        entries = body.get("sources")
        remaining = status.requested_sources - offset
        if (integer(body.get("offset"), "Stage source offset") != offset or remaining < 0
                or not isinstance(entries, list) or len(entries) != min(limit, remaining)):
            raise ProtocolError("Stage source page does not cover its exact requested range")
        expected_next = offset + len(entries) if len(entries) < remaining else None
        next_offset = body.get("nextOffset")
        if next_offset is not None:
            integer(next_offset, "Stage next source offset")
        if next_offset != expected_next:
            raise ProtocolError("Stage source page has an invalid continuation")
        sources = tuple(StageImportSource.from_wire(item, offset + index, status.state == "PUBLISHED")
                        for index, item in enumerate(entries))
        # Match Java String.compareTo ordering, including supplementary Unicode names.
        order = tuple(source.relative_path.encode("utf-16-be") for source in sources)
        if tuple(sorted(set(order))) != order:
            raise ProtocolError("Stage source page order differs from the immutable requested order")
        observed = sum(source.phase != "DISCOVERY_PENDING" for source in sources)
        if not observed <= status.discovered_sources <= observed + status.requested_sources - len(sources):
            raise ProtocolError("Stage source page and discovery count disagree")
        rejected = tuple(source for source in sources if source.discovery_failure_code is not None)
        if len(rejected) > 1 or any(
                status.state != "FAILED" or status.manifest_sha256 is not None
                or source.discovery_failure_code.value != status.failure_code for source in rejected):
            raise ProtocolError("Stage source rejection differs from its job status")
        if (offset == 0 and remaining == len(sources) and status.failure_code in _DISCOVERY_FAILURE_CODES
                and len(rejected) != 1):
            raise ProtocolError("Complete Stage source page lacks its single observed rejection")
        return cls(status, offset, next_offset, sources)


class StageClient:
    """Submit, observe, and cancel exact owner-authorized Stage imports."""

    def __init__(self, client: Client):
        self._client = client

    def submit_import(self, request: StageImportRequest) -> StageImportStatus:
        """No automatic replay. Caller owns its UUID and exact request."""
        _, response = self._client._request_json("POST", "/v1/stage-imports",
                                                 body=request.to_wire(), accepted=(202,))
        result = StageImportStatus.from_wire(response, request.import_id)
        if (result.requested_sources != len(request.selection.sources)
                or (result.request_sha256 is not None
                    and not compare_digest(result.request_sha256, request.request_sha256()))):
            raise ProtocolError("Stage import response differs from the exact request")
        return result

    def status(self, import_id: str, *, timeout: float | None = None) -> StageImportStatus:
        _, response = self._client._request_json("GET", "/v1/stage-imports/" + _uuid(import_id), timeout=timeout)
        return StageImportStatus.from_wire(response, import_id)

    def status_for(self, request: StageImportRequest, *, timeout: float | None = None) -> StageImportStatus:
        """Recover the identity of a saved request using only the original authorized GET.

        An absent digest from an older server is not sufficient recovery evidence.
        This does not upload, publish, retry a write, or imply application commit.
        """
        if not isinstance(request, StageImportRequest):
            raise TypeError("A saved exact Stage request is required")
        status = self.status(request.import_id, timeout=timeout)
        if (status.requested_sources != len(request.selection.sources)
                or status.request_sha256 is None
                or not compare_digest(status.request_sha256, request.request_sha256())):
            raise ProtocolError("Stage status does not prove the exact original request")
        return status

    def source_page(self, import_id: str, *, offset: int = 0, limit: int = 64,
                    timeout: float | None = None) -> StageImportSourcePage:
        """Read one live metadata-only page without fetching media, issuing a grant or taking an owner lease."""
        _source_bounds(offset, limit)
        path = f"/v1/stage-imports/{_uuid(import_id)}/sources?offset={offset}&limit={limit}"
        _, response = self._client._request_json("GET", path, timeout=timeout)
        return StageImportSourcePage.from_wire(response, import_id, offset, limit)

    def iter_sources(self, import_id: str, *, page_size: int = 64,
                     timeout: float | None = None,
                     expected_status: StageImportStatus | None = None) -> Iterator[StageImportSource]:
        """Visit immutable names, optionally bound to the exact original terminal publication."""
        _source_bounds(0, page_size)
        if expected_status is not None and (
                not isinstance(expected_status, StageImportStatus) or expected_status.import_id != _uuid(import_id)
                or expected_status.state != "PUBLISHED" or expected_status.request_sha256 is None
                or expected_status.manifest_sha256 is None):
            raise ValueError("Expected the exact original published Stage status")
        offset = 0
        total: int | None = None
        manifest: str | None = None
        request_identity: str | None = None
        previous_path: bytes | None = None
        discovered = 0
        terminal_state: str | None = None
        terminal_failure: str | None = None
        initial_rejection = False
        rejection_count = 0
        while True:
            page = self.source_page(import_id, offset=offset, limit=page_size, timeout=timeout)
            if expected_status is not None and page.status != expected_status:
                raise ProtocolError("Stage source page differs from the exact published request and manifest")
            if total is None:
                initial_rejection = page.status.failure_code in _DISCOVERY_FAILURE_CODES
            if total is not None and total != page.status.requested_sources:
                raise ProtocolError("Stage requested source count changed during enumeration")
            total = page.status.requested_sources
            if manifest is not None and manifest != page.status.manifest_sha256:
                raise ProtocolError("Stage immutable manifest changed during enumeration")
            manifest = page.status.manifest_sha256
            if request_identity is not None and request_identity != page.status.request_sha256:
                raise ProtocolError("Stage request identity changed during enumeration")
            request_identity = page.status.request_sha256
            if page.status.discovered_sources < discovered or (
                    terminal_state is not None and (page.status.state != terminal_state
                                                    or page.status.failure_code != terminal_failure)):
                raise ProtocolError("Stage positive job evidence regressed during enumeration")
            discovered = page.status.discovered_sources
            if page.status.terminal:
                terminal_state = page.status.state
                terminal_failure = page.status.failure_code
            for source in page.sources:
                order = source.relative_path.encode("utf-16-be")
                if previous_path is not None and order <= previous_path:
                    raise ProtocolError("Stage source order changed during enumeration")
                previous_path = order
                if source.discovery_failure_code is not None:
                    rejection_count += 1
                    if rejection_count > 1:
                        raise ProtocolError("Stage enumeration reported more than one discovery rejection")
                yield source
            if page.next_offset is None:
                # The failure may first become visible only after we passed its source.
                # A traversal already terminal at its first page has a fixed rejection.
                if initial_rejection and rejection_count != 1:
                    raise ProtocolError("Stage terminal enumeration lacks its single observed rejection")
                return
            offset = page.next_offset

    def cancel(self, import_id: str) -> StageImportStatus:
        """Request cancellation intent only; do not infer physical drain."""
        _, response = self._client._request_json("DELETE", "/v1/stage-imports/" + _uuid(import_id), accepted=(202,))
        return StageImportStatus.from_wire(response, import_id)

    def wait(self, import_id: str, *, timeout: float | None = None) -> StageImportStatus:
        deadline = monotonic() + (self._client.query_timeout if timeout is None else _positive(timeout, "timeout"))
        while True:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError("Stage import did not converge before deadline")
            status = self.status(import_id, timeout=remaining)
            if monotonic() >= deadline:
                raise TimeoutError("Stage import did not converge before deadline")
            if status.terminal:
                return status
            sleep(min(0.5, max(0.0, deadline - monotonic())))
