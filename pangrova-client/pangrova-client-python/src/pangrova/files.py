"""Authorized bounded FILE reads over the public signed Worker data plane."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
import hashlib
import io
import json
from itertools import islice
from operator import index
import re
from typing import BinaryIO
from time import monotonic
from urllib.parse import parse_qs, quote, urlencode, urlsplit
from uuid import UUID
from http.client import HTTPException
import ssl

from ._file_identity import bounded_identity_text, file_space_name, relative_object_path
from ._file_worker_http import FileWorkerHttp
from ._http import _read_bounded, RestTransport
from .client import Client, _positive
from .errors import ConnectionError, PangrovaError, ProtocolError, RequestError, _close_preserving
from .models import integer, text
from .dataset import _epoch_ms

_MAX_CHUNK_BYTES = 8 * 1024 * 1024
_WORKER_REQUEST_BLOCK_BYTES = 64 * 1024
_MAX_PART_BYTES = 64 * 1024 * 1024
_MAX_PARTS = 10_000
_MAX_CONTROL_BYTES = 4 * 1024 * 1024
_MAX_SINGLE_PUT_BYTES = 5 * 1024 * 1024 * 1024
_MAX_CHECKPOINT_RANGE_BYTES = 64 * 1024 * 1024
_MAX_VERIFIED_RANGE_REQUESTS = 256
_MAX_I64 = (1 << 63) - 1


@dataclass(frozen=True, slots=True)
class FileSpace:
    """An authenticated named Stage or Volume."""

    kind: str
    catalog: str
    schema: str
    space: str

    def __post_init__(self) -> None:
        if self.kind not in ("stages", "volumes"):
            raise ValueError("File kind must be stages or volumes")
        for value in (self.catalog, self.schema, self.space):
            if not file_space_name(value):
                raise ValueError("Invalid file-space identifier")

    @property
    def access_path(self) -> str:
        return "/v1/" + "/".join(quote(value, safe="") for value in (
            self.kind, self.catalog, self.schema, self.space)) + "/files/access"


@dataclass(frozen=True, slots=True)
class FileLocation(FileSpace):
    """One relative object path in a Stage or Volume."""

    path: str

    def __post_init__(self) -> None:
        FileSpace.__post_init__(self)
        if not relative_object_path(self.path):
            raise ValueError("FILE path must be a normalized relative object path")


@dataclass(frozen=True, slots=True)
class _ListingPrefix(FileSpace):
    path: str

    def __post_init__(self) -> None:
        FileSpace.__post_init__(self)
        if not relative_object_path(self.path, allow_empty=True):
            raise ValueError("FILE prefix must be an exact normalized relative path")


_SHA256_HEX = re.compile(r"[0-9a-f]{64}")
_MANAGED_FILE_URI = re.compile(r"pangrova-blob://v2/[0-9a-f]{64}/[0-9a-f]{64}/([0-9a-f]{64})")
_MANAGED_MIME = re.compile(r"[a-z0-9][a-z0-9!#$&^_.+-]*/[a-z0-9][a-z0-9!#$&^_.+-]*")
_MANAGED_FILE_FIELDS = ("uri", "mime_type", "size", "checksum", "created_at")


@dataclass(frozen=True, slots=True)
class ManagedFileReference:
    """Governed FILE metadata, not a Stage location or object-read authorization.

    This validates the canonical content identity emitted by the Worker, not
    the opaque capability's authenticity, retention, or physical availability.
    Only the service may resolve a managed URI to storage. Keep it private.
    """

    uri: str = field(repr=False)
    mime_type: str
    size: int
    checksum: str

    def __post_init__(self) -> None:
        if type(self.checksum) is not str or not _SHA256_HEX.fullmatch(self.checksum.lower()):
            raise ValueError("Managed FILE checksum must be a SHA-256 hex digest")
        checksum = self.checksum.lower()
        match = _MANAGED_FILE_URI.fullmatch(self.uri) if type(self.uri) is str else None
        if match is None or match.group(1) != checksum:
            raise ValueError("Managed FILE URI must be canonical and match its checksum")
        mime_type = self.mime_type.strip().lower() if type(self.mime_type) is str else ""
        if not _MANAGED_MIME.fullmatch(mime_type):
            raise ValueError("Managed FILE MIME type must be canonical")
        if type(self.size) is not int or not 0 <= self.size <= (1 << 63) - 1:
            raise ValueError("Managed FILE size must be a nonnegative signed 64-bit integer")
        object.__setattr__(self, "checksum", checksum)
        object.__setattr__(self, "mime_type", mime_type)


def _managed_reference(values) -> ManagedFileReference:
    try:
        return ManagedFileReference(*values)
    except ValueError:
        # Do not display or chain a malformed opaque governed URI.
        raise ProtocolError("Invalid managed FILE reference metadata") from None


def iter_managed_file_references(values) -> Iterator[ManagedFileReference | None]:
    """Decode one Arrow FILE reference per row without collecting or fetching bytes.

    Accept the full FILE struct column from SQL, or a RecordBatch with exactly
    four scalar columns (uri, mime_type, size, checksum) for a declared scalar
    Dataset projection. A full parent-null struct or an all-null projection
    maps to None; partial reference metadata fails. created_at is retained by
    the original Arrow representation, not part of content identity.
    """
    import pyarrow as pa

    projected = isinstance(values, pa.RecordBatch)
    if projected:
        if tuple(values.schema.names) != _MANAGED_FILE_FIELDS[:4]:
            raise ProtocolError("Expected the exact managed FILE scalar projection")
        types = tuple(field.type for field in values.schema)
    else:
        if (not isinstance(values, (pa.Array, pa.ChunkedArray))
                or not pa.types.is_struct(values.type)
                or tuple(field.name for field in values.type) != _MANAGED_FILE_FIELDS):
            raise ProtocolError("Expected the full managed FILE Arrow struct")
        types = tuple(field.type for field in values.type)
    if (not all(pa.types.is_string(types[index]) or pa.types.is_large_string(types[index])
                for index in (0, 1, 3)) or not pa.types.is_int64(types[2])
            or (not projected and not pa.types.is_timestamp(types[4]))):
        raise ProtocolError("Managed FILE Arrow field types differ from the SQL schema")
    if projected:
        for row in zip(*values.columns):
            if all(not scalar.is_valid for scalar in row):
                yield None
            else:
                yield _managed_reference(scalar.as_py() for scalar in row)
    else:
        for scalar in values:
            if not scalar.is_valid:
                yield None
            else:
                yield _managed_reference(scalar[index].as_py() for index in range(4))


@dataclass(frozen=True, slots=True)
class FileVersion:
    """Observed current object identity for a conditional exact-version operation."""

    location: FileLocation
    version: str
    size: int
    etag: str | None = None
    content_type: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.location, FileLocation):
            raise ValueError("File location is required")
        if not bounded_identity_text(self.version) or self.version == "null":
            raise ValueError("A real provider version is required")
        if type(self.size) is not int or not 0 <= self.size <= _MAX_I64:
            raise ValueError("A nonnegative signed 64-bit object size is required")
        if any(value is not None and not bounded_identity_text(value)
               for value in (self.etag, self.content_type)):
            raise ValueError("Invalid FILE metadata representation")

    def to_dict(self) -> dict:
        """Canonical observed FILE identity shared with Java and the CLI; no access grant."""
        location = self.location
        return {
            "location": {"kind": location.kind, "catalog": location.catalog, "schema": location.schema,
                         "space": location.space, "path": location.path},
            "version": self.version, "size": self.size, "etag": self.etag, "content_type": self.content_type,
        }

    @classmethod
    def from_dict(cls, payload: dict) -> FileVersion:
        """Restore the exact canonical observed identity without acquiring any access grant."""
        if (type(payload) is not dict or set(payload) != {"location", "version", "size", "etag", "content_type"}
                or type(payload["location"]) is not dict
                or set(payload["location"]) != {"kind", "catalog", "schema", "space", "path"}):
            raise ValueError("Malformed FILE version receipt")
        try:
            return cls(FileLocation(**payload["location"]), payload["version"], payload["size"],
                       payload["etag"], payload["content_type"])
        except (TypeError, ValueError) as exc:
            raise ValueError("Malformed FILE version receipt") from exc

    @property
    def strong_etag(self) -> str | None:
        if self.etag is None or self.etag.startswith('W/"'):
            return None
        return self.etag if self.etag.startswith('"') else '"' + self.etag + '"'


@dataclass(frozen=True, slots=True)
class VerifiedFileRangeRequest:
    """One exact current-version byte interval with an independently known digest."""

    request_id: str
    version: FileVersion
    start: int
    stop: int
    sha256: str

    def __post_init__(self) -> None:
        if type(self.request_id) is not str or not bounded_identity_text(self.request_id):
            raise ValueError("A bounded FILE range request ID is required")
        if (not isinstance(self.version, FileVersion)
                or type(self.start) is not int or type(self.stop) is not int
                or not 0 <= self.start < self.stop <= self.version.size):
            raise ValueError("Invalid nonempty half-open FILE range")
        if type(self.sha256) is not str or re.fullmatch("[0-9a-f]{64}", self.sha256) is None:
            raise ValueError("A canonical lowercase SHA-256 digest is required")


@dataclass(frozen=True, slots=True)
class VerifiedFileRange:
    """A completed result, verified against its request before any bytes are exposed."""

    request: VerifiedFileRangeRequest
    data: bytes


@dataclass(frozen=True, slots=True)
class FileRangeCheckpoint:
    """Application-confirmed byte progress within one observed FILE range.

    Persist only after the application durably consumes the specified bytes.
    This value is not an access grant, server receipt or proof of historical
    retention. Resume in the original deployment and logical file space; the
    ordinary FILE service reauthorizes and checks the saved current version
    on each new range. Never substitute a fresh stat of a changed object.
    """

    version: FileVersion
    start: int
    stop: int
    next_offset: int

    def __post_init__(self) -> None:
        if not isinstance(self.version, FileVersion) or self.version.size > _MAX_I64:
            raise ValueError("FILE checkpoint requires an observed signed 64-bit file size")
        if (any(type(value) is not int for value in (self.start, self.stop, self.next_offset))
                or not 0 <= self.start <= self.next_offset <= self.stop <= self.version.size):
            raise ValueError("FILE checkpoint offset must lie within the original byte range")
        if self.start == self.stop and self.version.size != 0:
            raise ValueError("FILE checkpoint range must be nonempty for a nonempty object")

    @classmethod
    def begin(cls, version: FileVersion, *, start: int = 0, stop: int | None = None) -> FileRangeCheckpoint:
        """Start at the original range's first byte, without issuing a read."""
        if not isinstance(version, FileVersion):
            raise ValueError("An observed FileVersion is required")
        return cls(version, start, version.size if stop is None else stop, start)

    @property
    def complete(self) -> bool:
        return self.next_offset == self.stop

    def advance(self, start: int, stop: int) -> FileRangeCheckpoint:
        """Return a new value for a caller-confirmed contiguous byte interval."""
        if (type(start) is not int or type(stop) is not int
                or start != self.next_offset or not start < stop <= self.stop):
            raise ValueError("Confirmed bytes must advance the exact contiguous FILE checkpoint")
        return replace(self, next_offset=stop)

    def next_window(self, max_bytes: int = _MAX_CHECKPOINT_RANGE_BYTES) -> tuple[int, int] | None:
        """Plan one bounded half-open interval; an exhausted range requires no I/O."""
        if type(max_bytes) is not int or not 1 <= max_bytes <= _MAX_CHECKPOINT_RANGE_BYTES:
            raise ValueError("FILE checkpoint window must be between 1 byte and 64 MiB")
        if self.complete:
            return None
        return self.next_offset, min(self.stop, self.next_offset + max_bytes)

    def to_dict(self) -> dict:
        """Versioned JSON-compatible metadata, without URLs, grants or credentials."""
        return {
            "checkpoint_version": 1,
            "file": self.version.to_dict(),
            "range": {"start": self.start, "stop": self.stop},
            "next_offset": self.next_offset,
        }

    @classmethod
    def from_dict(cls, payload: dict) -> FileRangeCheckpoint:
        """Restore trusted application state, rejecting malformed/unknown encodings."""
        if (type(payload) is not dict or set(payload) != {"checkpoint_version", "file", "range", "next_offset"}
                or type(payload["checkpoint_version"]) is not int or payload["checkpoint_version"] != 1):
            raise ValueError("Unsupported FILE checkpoint encoding")
        logical = payload["range"]
        if type(logical) is not dict or set(logical) != {"start", "stop"}:
            raise ValueError("Malformed FILE checkpoint identity or range")
        try:
            version = FileVersion.from_dict(payload["file"])
            return cls(version, logical["start"], logical["stop"], payload["next_offset"])
        except (TypeError, ValueError) as exc:
            raise ValueError("Malformed FILE checkpoint") from exc


def _validate_immutable_version(provider_version, immutable_version):
    """The original FILE metadata contract treats immutable identity as optional, never contradictory."""
    if immutable_version is not None and (
            type(immutable_version) is not str or not immutable_version.strip()
            or immutable_version == "null" or immutable_version != provider_version):
        raise ProtocolError("Immutable FILE version differs from provider metadata")


@dataclass(frozen=True, slots=True)
class FileEntry:
    """Observed metadata; a provider version may be absent from listings."""

    location: FileLocation
    size: int
    last_modified: str
    etag: str | None
    content_type: str | None
    provider_version: str | None
    md5: str | None
    head_observed: bool = False
    immutable_version_id: str | None = None

    @classmethod
    def from_wire(cls, space: FileSpace, body: dict, *, head_observed: bool = False) -> FileEntry:
        try:
            path = text(body.get("path"), "FILE path")
            location = FileLocation(space.kind, space.catalog, space.schema, space.space, path)
            size = integer(body.get("size"), "FILE size")
            if size < 0:
                raise ProtocolError("Invalid FILE size")
            values = [body.get(key) for key in ("etag", "contentType", "providerVersion", "md5")]
            if any(value is not None and not bounded_identity_text(value) for value in values):
                raise ProtocolError("Invalid FILE metadata field")
            immutable = body.get("immutableVersionId")
            _validate_immutable_version(values[2], immutable)
            return cls(location, size, text(body.get("lastModified"), "FILE modification time"), *values,
                       head_observed, immutable)
        except ValueError as exc:
            raise ProtocolError("Invalid FILE entry identity") from exc

    def require_version(self) -> FileVersion:
        if not self.head_observed:
            raise ProtocolError("FILE listing identity requires a fresh HEAD observation")
        try:
            return FileVersion(self.location, self.provider_version, self.size, self.etag, self.content_type)
        except ValueError as exc:
            raise ProtocolError("FILE backend did not prove a current conditional version") from exc


@dataclass(frozen=True, slots=True)
class FilePage:
    files: tuple[FileEntry, ...]
    next_page_token: str | None = field(default=None, repr=False)


@dataclass(frozen=True, slots=True)
class ProviderUrl:
    """Short-lived bearer URL, returned explicitly and never followed by this SDK."""

    url: str = field(repr=False)
    location: FileLocation
    mode: str
    expires_at: datetime


@dataclass(frozen=True, slots=True)
class _Grant:
    origin: str
    descriptor: str = field(repr=False)
    signature: str = field(repr=False)
    expires_at: datetime


def _origin(value: str, allow_insecure: bool) -> str:
    if type(value) is not str or any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in value):
        raise ValueError("Invalid file Worker origin")
    parsed = urlsplit(value)
    if (parsed.scheme not in {"https", "http"} or not parsed.hostname
            or parsed.username is not None or parsed.password is not None
            or parsed.path not in ("", "/") or parsed.query or parsed.fragment
            or parsed.port is not None and not 1 <= parsed.port <= 65535):
        raise ValueError("File Worker must be an explicit HTTP(S) origin")
    if parsed.scheme != "https" and not allow_insecure:
        raise ValueError("File Worker transport requires HTTPS")
    return value.rstrip("/")


class FileClient:
    """Use short-lived signed grants, never backend keys or Coordinator auth on Worker requests.

    A deployment's reachable Worker origins must be explicitly configured.
    The Worker transport deliberately uses independent TLS trust, no redirects
    and no inherited proxy settings. A FileVersion is a current-object
    precondition, not arbitrary historical storage access.
    """

    def __init__(self, client: Client, *, worker_origins: Sequence[str], ca_file: str | None = None,
                 allow_insecure: bool = False, timeout: float = 30.0, chunk_bytes: int = 1024 * 1024):
        if type(allow_insecure) is not bool:
            raise ValueError("allow_insecure must be boolean")
        if isinstance(worker_origins, (str, bytes)) or not worker_origins:
            raise ValueError("Explicit Worker origins are required")
        self._origins = frozenset(_origin(value, allow_insecure) for value in worker_origins)
        self._allow_insecure = allow_insecure
        self._client = client
        self._timeout = _positive(timeout, "timeout")
        if type(chunk_bytes) is not int or not 0 < chunk_bytes <= _MAX_CHUNK_BYTES:
            raise ValueError("FILE chunk size must be between 1 byte and 8 MiB")
        self._chunk_bytes = chunk_bytes
        context = ssl.create_default_context(cafile=ca_file)
        self._worker_http = FileWorkerHttp(context, min(chunk_bytes, _WORKER_REQUEST_BLOCK_BYTES))
        client._adopt_file_transport(self._worker_http)

    def _grant(self, location: FileLocation | _ListingPrefix, operation: str) -> _Grant:
        _, payload = self._client._request_json("POST", location.access_path,
                                                body={"path": location.path, "operation": operation})
        if payload.get("path") != location.path or payload.get("operation") != operation:
            raise ProtocolError("FILE grant does not match the requested object operation")
        try:
            origin = _origin(text(payload.get("workerUrl"), "FILE Worker origin"), self._allow_insecure)
            expiry = _epoch_ms(integer(payload.get("expiresAtEpochMillis"), "FILE grant expiry"), "FILE grant expiry")
        except ValueError as exc:
            raise ProtocolError("Invalid FILE grant") from exc
        if origin not in self._origins:
            raise ProtocolError("FILE grant targets an unapproved Worker origin")
        grant = _Grant(origin, text(payload.get("descriptor"), "FILE descriptor"),
                       text(payload.get("signature"), "FILE signature"), expiry)
        self._remaining(grant)
        return grant

    def _remaining(self, grant: _Grant, range_deadline: float | None = None) -> float:
        remaining = (grant.expires_at - datetime.now(timezone.utc)).total_seconds()
        if range_deadline is not None:
            remaining = min(remaining, range_deadline - monotonic())
        if remaining <= 0:
            raise TimeoutError("FILE access grant expired; obtain a new authorized read") from None
        return min(self._timeout, remaining)

    @contextmanager
    def _request(self, grant: _Grant, resource: str, method: str, *,
                 query: dict[str, str] | None = None, headers: dict[str, str] | None = None,
                 data=None, query_grant: bool = True, range_deadline: float | None = None):
        fields = {"descriptor": grant.descriptor, "signature": grant.signature} if query_grant else {}
        if query:
            fields.update(query)
        path = "/v1/file-space/" + resource
        if fields:
            path += "?" + urlencode(fields)
        multipart = resource == "multipart" or resource.startswith("multipart/")
        bounded_write = multipart or (resource == "object" and method == "PUT")
        bounded_control = resource in {"head", "list"} and method == "POST"
        bound_lifetime = bounded_write or bounded_control
        reuse_ack = multipart and method in {"POST", "PUT"}
        if bound_lifetime:
            # Bound the entire authorized transfer, not only consecutive idle
            # socket operations; a late ACK or read observation is not valid.
            range_deadline = monotonic() + self._remaining(grant)
        timeout = self._remaining(grant, range_deadline)
        with ExitStack() as stack:
            try:
                response = stack.enter_context(self._worker_http.request(
                    grant.origin, path, method, headers or {}, data, timeout, reuse_ack=reuse_ack,
                    range_deadline=range_deadline))
            except (HTTPException, OSError):
                if range_deadline is not None:
                    self._remaining(grant, range_deadline)
                raise ConnectionError("FILE Worker request could not complete") from None
            if range_deadline is not None:
                self._remaining(grant, range_deadline)
            if not 200 <= response.status < 300:
                code = self._admission_refusal_code(response, resource, method)
                if bound_lifetime:
                    self._remaining(grant, range_deadline)
                raise RequestError(response.status, code, "FILE Worker rejected authorized operation")
            try:
                yield response
            except (ConnectionError, HTTPException, OSError, ProtocolError):
                if bound_lifetime:
                    # A watchdog shutdown may surface as a short TLS body, not a socket
                    # exception. Classify it by the original operation deadline, preserving
                    # any genuine protocol error before that deadline.
                    self._remaining(grant, range_deadline)
                raise
            if bound_lifetime:
                self._remaining(grant, range_deadline)

    @staticmethod
    def _admission_refusal_code(response, resource: str, method: str) -> str | None:
        if response.status != 429 or resource != "multipart/part" or method != "PUT":
            return None
        try:
            detail = RestTransport._decode(_read_bounded(response, 1024, "FILE Worker admission"))
            if (set(detail) == {"error_code", "error_type", "message"}
                    and detail["error_code"] == "FILE-0008" and detail["error_type"] == "USER_ERROR"
                    and type(detail["message"]) is str):
                return "FILE-0008"
        except (ProtocolError, HTTPException, OSError):
            pass  # Absence of complete Worker admission evidence remains ambiguous.
        return None

    def _read(self, response, limit: int, grant: _Grant, range_deadline: float) -> bytes:
        try:
            return response.read(limit)
        except (HTTPException, OSError):
            # Report an expired grant rather than the watchdog's socket failure.
            self._remaining(grant, range_deadline)
            # Do not chain URLs or signed descriptor-bearing exceptions.
            raise ConnectionError("FILE Worker stream could not complete") from None

    def metadata(self, location: FileLocation) -> FileEntry:
        """Observe actual object metadata, including unavailable provider versions."""
        grant = self._grant(location, "head")
        with self._request(grant, "head", "POST", headers={"Accept": "application/json"}) as response:
            body = self._json_response(response, limit=64 * 1024)
        entry = FileEntry.from_wire(location, body, head_observed=True)
        if entry.location != location:
            raise ProtocolError("FILE metadata path differs from authorized path")
        self._remaining(grant)
        return entry

    def stat(self, location: FileLocation) -> FileVersion:
        """Observe current object identity; fail if no real version is available."""
        return self.metadata(location).require_version()

    def list_page(self, space: FileSpace, *, prefix: str = "", page_token: str | None = None,
                  page_size: int = 1000) -> FilePage:
        """One bounded authorized recursive page. Listings are not snapshots."""
        if type(page_size) is not int or not 1 <= page_size <= 1000:
            raise ValueError("FILE listing page size must be between 1 and 1000")
        if page_token is not None and (type(page_token) is not str or not page_token or len(page_token) > 8192):
            raise ValueError("Invalid FILE listing continuation token")
        scoped = _ListingPrefix(space.kind, space.catalog, space.schema, space.space, prefix)
        grant = self._grant(scoped, "list")
        body = self._control_payload(grant, {"pageToken": page_token, "pageSize": page_size})
        payload = self._control(grant, "list", body)
        files = payload.get("files")
        if not isinstance(files, list) or len(files) > page_size:
            raise ProtocolError("FILE listing exceeds requested page")
        entries = []
        names = set()
        for value in files:
            if not isinstance(value, dict):
                raise ProtocolError("Invalid FILE listing entry")
            entry = FileEntry.from_wire(space, value)
            path = entry.location.path
            if path in names or (prefix and path != prefix and not path.startswith(prefix + "/")):
                raise ProtocolError("FILE listing duplicated or escaped its prefix")
            names.add(path)
            entries.append(entry)
        token = payload.get("nextPageToken")
        if token is not None and (type(token) is not str or not token or len(token) > 8192 or token == page_token):
            raise ProtocolError("Invalid FILE listing continuation")
        self._remaining(grant)
        return FilePage(tuple(entries), token)

    def delete(self, version: FileVersion) -> None:
        """Delete an observed exact version; no replay or claim that all key history was removed."""
        if not isinstance(version, FileVersion):
            raise TypeError("An observed FileVersion is required")
        grant = self._grant(version.location, "delete")
        body = json.dumps({"expectedVersion": version.version}, separators=(",", ":")).encode("utf-8")
        with self._request(grant, "object", "DELETE", data=body, headers={"Content-Type": "application/json"}) as response:
            if response.status != 204:
                raise ProtocolError("Unexpected FILE delete response")

    def presign(self, location: FileLocation, *, read: bool, ttl_seconds: int = 120) -> ProviderUrl:
        """Return an explicitly requested bearer URL; never transfer user credentials to it."""
        if type(read) is not bool or type(ttl_seconds) is not int or not 1 <= ttl_seconds <= 604800:
            raise ValueError("Explicit read mode and TTL of 1–604800 seconds required")
        path = location.access_path.removesuffix("/access") + "/presign"
        _, body = self._client._request_json("POST", path,
                                            body={"path": location.path, "read": read, "ttlSeconds": ttl_seconds})
        mode = "presigned-read" if read else "presigned-write"
        if body.get("path") != location.path or body.get("mode") != mode:
            raise ProtocolError("Presigned URL differs from authorized file operation")
        url = text(body.get("url"), "provider URL")
        try:
            parsed = urlsplit(url)
            if (parsed.scheme != "https" or not parsed.hostname or parsed.username is not None
                    or parsed.password is not None or parsed.fragment
                    or any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in url)
                    or parsed.port is not None and not 1 <= parsed.port <= 65535):
                raise ValueError("Invalid provider URL")
            expiry = _epoch_ms(integer(body.get("expiresAtEpochMillis"), "provider URL expiry"), "provider URL expiry")
        except ValueError as exc:
            raise ProtocolError("Invalid provider URL receipt") from exc
        received = datetime.now(timezone.utc)
        if not received < expiry <= received + timedelta(seconds=ttl_seconds):
            raise ProtocolError("Presigned URL expiry differs from the requested lifetime")
        return ProviderUrl(url, location, mode, expiry)

    def stage_url(self, location: FileLocation) -> str:
        """Return a stable authenticated Stage link, not a historical object ticket."""
        if location.kind != "stages":
            raise ValueError("Stable Stage URL requires a Stage object")
        path = location.access_path.removesuffix("/access") + "/stage-url"
        _, body = self._client._request_json("POST", path, body={"path": location.path})
        url = text(body.get("url"), "Stage URL")
        try:
            parsed = urlsplit(url)
            requested = urlsplit(self._client._rest.origin)
            def origin(value):
                if value.scheme not in ("https", "http") or not value.hostname:
                    raise ValueError("Invalid HTTP origin")
                port = value.port if value.port is not None else (443 if value.scheme == "https" else 80)
                if not 1 <= port <= 65535:
                    raise ValueError("Invalid HTTP origin port")
                return value.scheme, value.hostname.lower(), port
            if (origin(parsed) != origin(requested) or parsed.fragment or parsed.username is not None
                    or parsed.password is not None or any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in url)
                    or not parsed.path.startswith("/v1/stage-files/")
                    or parse_qs(parsed.query, strict_parsing=True, keep_blank_values=True, errors="strict")
                    != {"path": [location.path]}):
                raise ValueError("Invalid Stage URL")
            identity = parsed.path.removeprefix("/v1/stage-files/")
            if str(UUID(identity)) != identity:
                raise ValueError("Invalid Stage URL identity")
        except (ValueError, UnicodeError) as exc:
            raise ProtocolError("Stage URL differs from requested Coordinator and object") from exc
        return url

    def put_file(self, location: FileLocation, source: BinaryIO, *, size: int) -> FileVersion:
        """Single-request bounded binary upload (up to 5 GiB; MIME octet-stream).

        Larger/non-generic MIME payloads use the explicit multipart interface.
        The connected transfer and acknowledgement use the original absolute
        request/grant deadline. Timeout is an uncertain write, not proof of
        absence; do not retry without reconciling provider evidence.
        """
        if type(size) is not int or not 0 <= size <= _MAX_SINGLE_PUT_BYTES:
            raise ValueError("Single PUT size must be between zero and 5 GiB")
        if not source.seekable() or source.tell() != 0:
            raise ValueError("Single PUT source must be seekable at its beginning")
        source.seek(0, 2)
        actual = source.tell()
        source.seek(0)
        if actual != size:
            raise ValueError("Single PUT source size differs from declared size")
        grant = self._grant(location, "write")
        stream = _PartStream(source, size, self._chunk_bytes)
        with self._request(grant, "object", "PUT", query={"length": str(size)}, query_grant=False, data=stream,
                           headers={"X-Pangrova-File-Descriptor": grant.descriptor,
                                    "X-Pangrova-File-Signature": grant.signature,
                                    "Content-Type": "application/octet-stream",
                                    "Content-Length": str(size)}) as response:
            result = self._json_response(response)
        version = _version_from_stat(location, result)
        if stream.remaining or version.size != size:
            raise ProtocolError("Single PUT receipt differs from exact declared length")
        return version

    @contextmanager
    def open_range(self, version: FileVersion, *, start: int = 0, stop: int | None = None) -> Iterator[Iterator[bytes]]:
        """Open an exact half-open byte interval, streamed in bounded chunks.

        Each call obtains a fresh authorized read. A changed current provider
        version fails the precondition; the client does not fetch historical
        versions, retry a partially consumed body, or accumulate chunks.
        """
        if not isinstance(version, FileVersion):
            raise TypeError("An observed FileVersion is required")
        end = version.size if stop is None else stop
        if type(start) is not int or type(end) is not int or not 0 <= start <= end <= version.size:
            raise ValueError("FILE range is outside the observed object")
        if start == end and version.size != 0:
            raise ValueError("FILE range must be nonempty")
        grant = self._grant(version.location, "read")
        # Convert the admitted wall-clock expiry to one monotonic deadline.
        # An idle receive timeout cannot extend the admitted grant lifetime.
        range_deadline = monotonic() + (grant.expires_at - datetime.now(timezone.utc)).total_seconds()
        headers = {"Accept": "application/octet-stream", "Accept-Encoding": "identity"}
        expected = end - start
        if version.strong_etag is not None:
            headers["If-Match"] = version.strong_etag
        if version.size:
            headers["Range"] = f"bytes={start}-{end - 1}"
        with self._request(grant, "object", "GET", query={"version": version.version}, headers=headers,
                           range_deadline=range_deadline) as response:
            if version.size:
                if (response.status != 206
                        or response.headers.get_all("Content-Range", ()) != [f"bytes {start}-{end - 1}/{version.size}"]):
                    raise ProtocolError("FILE Worker did not deliver the exact requested range")
            elif response.status != 200 or response.headers.get_all("Content-Range"):
                raise ProtocolError("Unexpected status or range header for empty FILE")
            # Use the complete header roster: a first-value lookup can hide
            # conflicting duplicates, and Transfer-Encoding changes framing.
            if (response.headers.get_all("Content-Length", ()) != [str(expected)]
                    or response.headers.get_all("Transfer-Encoding")):
                raise ProtocolError("FILE response length or framing differs from exact range")
            if response.headers.get_all("Content-Encoding", []) not in ([], ["identity"]):
                raise ProtocolError("FILE range must not be transformed")
            if (version.strong_etag is not None
                    and response.headers.get_all("ETag", ()) != [version.strong_etag]):
                raise ProtocolError("FILE response entity identity differs from observed version")

            def chunks():
                remaining = expected
                while remaining:
                    self._remaining(grant, range_deadline)
                    data = self._read(response, min(self._chunk_bytes, remaining), grant, range_deadline)
                    self._remaining(grant, range_deadline)
                    if not data:
                        raise ProtocolError("FILE stream ended before declared range")
                    remaining -= len(data)
                    yield data

            stream = chunks()
            try:
                yield stream
            finally:
                stream.close()

    def _verified_range(self, request: VerifiedFileRangeRequest) -> VerifiedFileRange:
        digest = hashlib.sha256()
        payload = bytearray()
        with self.open_range(request.version, start=request.start, stop=request.stop) as chunks:
            for chunk in chunks:
                digest.update(chunk)
                payload.extend(chunk)
        if len(payload) != request.stop - request.start or digest.hexdigest() != request.sha256:
            raise ProtocolError("FILE byte range did not match its expected digest and length")
        return VerifiedFileRange(request, bytes(payload))

    def iter_verified_ranges(self, requests: Iterable[VerifiedFileRangeRequest], *,
                             byte_budget: int = _MAX_CHUNK_BYTES, media_cache=None
                             ) -> Iterator[VerifiedFileRange]:
        """Read a bounded batch with no unverified payload delivery.

        Preflight every request before I/O. Each result has its own fresh FILE
        authorization and exact conditional GET; no ranges are coalesced across
        requests. Results are streamed in request order, one bounded interval
        at a time. A fault stops iteration without retry, substituting the
        current version, or yielding that interval. Earlier completed results
        remain valid; application progress must be committed by the caller.

        The optional explicit ``VerifiedMediaRead`` hook opts into the verified
        media cache for these exact ranges. Its caller-owned binding supplies
        tenant, store, schema, ACL and retention generations; misses and cached
        handle reads recheck its authorization. The default ``None`` keeps the
        original authorization and exact range read path unchanged.
        """
        if type(byte_budget) is not int or not 1 <= byte_budget <= _MAX_CHUNK_BYTES:
            raise ValueError("FILE batch byte budget must be between 1 byte and 8 MiB")
        if media_cache is not None:
            from .integrations.cache import VerifiedMediaRead
            if not isinstance(media_cache, VerifiedMediaRead):
                raise TypeError("FILE media cache hook must be one explicit VerifiedMediaRead")
        batch = tuple(islice(iter(requests), _MAX_VERIFIED_RANGE_REQUESTS + 1))
        if not 1 <= len(batch) <= _MAX_VERIFIED_RANGE_REQUESTS:
            raise ValueError("FILE batch requires between 1 and 256 ranges")
        if any(not isinstance(request, VerifiedFileRangeRequest) for request in batch):
            raise ValueError("FILE batch requires verified range requests")
        if len({request.request_id for request in batch}) != len(batch):
            raise ValueError("FILE range request IDs must be unique")
        if sum(request.stop - request.start for request in batch) > byte_budget:
            raise ValueError("FILE batch exceeds its exact byte budget")

        for request in batch:
            if media_cache is None:
                yield self._verified_range(request)
                continue
            from .integrations.cache import file_range_identity, read_verified_media
            identity = file_range_identity(media_cache.binding, request)
            payload = read_verified_media(
                identity,
                loader=lambda _: self._verified_range(request).data,
                authorize=media_cache.authorize,
                cache=media_cache.cache,
            )
            if (len(payload) != request.stop - request.start
                    or hashlib.sha256(payload).hexdigest() != request.sha256):
                raise ProtocolError("FILE byte range did not match its expected digest and length")
            yield VerifiedFileRange(request, payload)

    @contextmanager
    def open_checkpoint(self, checkpoint: FileRangeCheckpoint, *,
                        max_bytes: int = _MAX_CHECKPOINT_RANGE_BYTES) -> Iterator[Iterator[bytes]]:
        """Stream one bounded checkpoint window under a fresh conditional read.

        Neither receiving a chunk nor reaching EOF advances the immutable
        checkpoint. The caller confirms only its durably consumed bytes.
        An already completed checkpoint opens no grant or Worker request.
        """
        if not isinstance(checkpoint, FileRangeCheckpoint):
            raise ValueError("A FILE range checkpoint is required")
        window = checkpoint.next_window(max_bytes)
        if window is None:
            yield iter(())
            return
        with self.open_range(checkpoint.version, start=window[0], stop=window[1]) as chunks:
            yield chunks

    def open_seekable(self, version: FileVersion, *, start: int = 0, stop: int | None = None,
                      window_bytes: int = 1024 * 1024,
                      max_read_bytes: int = _MAX_CHUNK_BYTES) -> SeekableFileReader:
        """Open a bounded, read-only binary file-like adapter for range-aware consumers.

        The optional [start, stop) slice appears as a file beginning at offset
        zero. Windows are bounded by the slice; this is not an access grant.
        Each new window uses the existing signed version-conditional range API.
        No URL, storage key or historical provider access is exposed. Consumers
        must close the reader and avoid unbounded buffering outside the SDK.
        """
        self._client._require_open()
        return SeekableFileReader(self, version, window_bytes, max_read_bytes, start=start, stop=stop)

    @staticmethod
    def _control_payload(grant: _Grant, body: dict) -> bytes:
        payload = {"descriptor": grant.descriptor, "signature": grant.signature} | body
        data = json.dumps(payload, allow_nan=False, separators=(",", ":")).encode("utf-8")
        if len(data) > _MAX_CONTROL_BYTES:
            raise ValueError("FILE control request exceeds its byte bound")
        return data

    def _control(self, grant: _Grant, resource: str, data: bytes) -> dict:
        with self._request(grant, resource, "POST", data=data, query_grant=False,
                           headers={"Content-Type": "application/json", "Accept": "application/json"}) as response:
            return self._json_response(response)

    def _json_response(self, response, *, limit: int = _MAX_CONTROL_BYTES) -> dict:
        if response.status != 200:
            raise ProtocolError("Unexpected FILE Worker control status")
        try:
            raw = _read_bounded(response, limit, "FILE Worker")
        except (HTTPException, OSError):
            raise ConnectionError("FILE Worker control response could not complete") from None
        return RestTransport._decode(raw)

    def begin_upload(self, location: FileLocation, *, total_bytes: int, content_type: str) -> MultipartReceipt:
        """Begin an explicit caller-owned multipart upload with a known length.

        Zero-length objects use the separate single-PUT API; this adapter
        requires a nonempty stream. A failed begin without a returned token
        cannot be reconciled through a nonexistent server status endpoint.
        """
        if type(total_bytes) is not int or not 0 < total_bytes <= _MAX_PART_BYTES * _MAX_PARTS:
            raise ValueError("Upload size must be positive and within the multipart cohort bound")
        if not bounded_identity_text(content_type, max_bytes=255):
            raise ValueError("An explicit content type is required")
        grant = self._grant(location, "write")
        result = self._control(grant, "multipart/begin",
                               self._control_payload(grant, {"contentType": content_type}))
        upload_id = text(result.get("uploadId"), "multipart upload ID")
        try:
            if result.get("descriptor") != grant.descriptor or result.get("signature") != grant.signature:
                raise ProtocolError("Multipart session differs from the exact authorized grant")
            expires = integer(result.get("expiresAtEpochMillis"), "multipart session expiry")
            receipt = MultipartReceipt(location, upload_id, total_bytes,
                                       integer(result.get("partSize"), "multipart part size"),
                                       expires, content_type)
            receipt.require_active()
            return receipt
        except (ValueError, ProtocolError) as exc:
            # The server returned a token but its session contract was malformed.
            # Do not use an invalid receipt for transfer or infer successful abort.
            raise ProtocolError("Invalid multipart session receipt") from exc

    def bind_upload_source(self, receipt: MultipartReceipt, source: BinaryIO,
                           persist: Callable[[MultipartReceipt], None]) -> MultipartReceipt:
        """Freeze a caller-owned local source digest manifest before sending any part.

        Reads the seekable binary source once in bounded chunks and rewinds it.
        The callback must durably preserve this manifest with the upload token.
        Existing size-only receipts cannot retroactively claim content evidence.
        """
        receipt.require_active()
        if receipt.parts or receipt.source_manifest is not None:
            raise ValueError("Bind the source exactly once before uploading any parts")
        manifest = _capture_source_manifest(source, receipt.total_bytes, receipt.part_size, self._chunk_bytes)
        receipt.require_active()
        bound = replace(receipt, source_manifest=manifest)
        persist(bound)
        return bound

    def upload_next_part(self, receipt: MultipartReceipt, source: BinaryIO,
                         persist: Callable[[MultipartReceipt], None]) -> MultipartReceipt:
        """Send one sequential part from a seekable source, with bounded reads.

        The callback must durably persist intent before each request and the
        accepted receipt before advancing. A source manifest is mandatory;
        verify the SHA-256 of the actual streamed part before recording acceptance.
        No implicit retry after ambiguity.
        """
        receipt.require_active()
        if receipt.source_manifest is None:
            raise ValueError("A bound source manifest is required before uploading a part")
        if receipt.accepted_bytes >= receipt.total_bytes:
            raise ValueError("All multipart bytes are already acknowledged")
        if not source.seekable() or source.tell() != receipt.accepted_bytes:
            raise ValueError("Source must be seekable at the exact acknowledged byte offset")
        position = source.tell()
        source.seek(0, 2)
        actual_size = source.tell()
        source.seek(position)
        if actual_size != receipt.total_bytes:
            raise ValueError("Source size differs from the exact declared upload length")
        part_number = len(receipt.parts) + 1
        length = min(receipt.part_size, receipt.total_bytes - receipt.accepted_bytes)
        expected_sha256 = receipt.source_manifest.part_sha256[part_number - 1]
        body = _PartStream(source, length, self._chunk_bytes, expected_sha256)
        grant = self._grant(receipt.location, "write")
        attempted = replace(receipt, part_attempted=part_number)
        persist(attempted)
        try:
            with self._request(grant, "multipart/part", "PUT",
                               query={"uploadId": receipt.upload_id, "partNumber": str(part_number), "length": str(length)},
                               headers={"Accept": "application/json", "Content-Type": "application/octet-stream",
                                        "Content-Length": str(length)}, data=body) as response:
                result = self._json_response(response)
            number = integer(result.get("partNumber"), "multipart part number")
            size = integer(result.get("size"), "multipart part length")
            if number != part_number or size != length or body.remaining != 0:
                raise ProtocolError("Multipart provider receipt differs from the exact sent part")
            part = MultipartPart(number, text(result.get("etag"), "multipart part ETag"), size,
                                 body.verify_source())
            accepted = replace(receipt, parts=receipt.parts + (part,))
            persist(accepted)
            return accepted
        except RequestError as exc:
            if exc.status == 429 and exc.code == "FILE-0008":
                try:
                    source.seek(receipt.accepted_bytes)
                    if source.tell() != receipt.accepted_bytes:
                        raise ValueError("Could not return the upload source to its acknowledged offset")
                    persist(receipt)
                except Exception as restore:
                    raise MultipartOutcomeUncertain("Prior receipt could not be restored after admission refusal",
                                                    attempted) from restore
                raise MultipartPartNotAdmitted(receipt) from None
            raise MultipartOutcomeUncertain("Multipart part acknowledgement is uncertain", attempted) from exc
        except Exception as exc:
            # A provider write may have happened; do not blindly repeat it.
            raise MultipartOutcomeUncertain("Multipart part acknowledgement is uncertain", attempted) from exc

    def complete_upload(self, receipt: MultipartReceipt,
                        persist: Callable[[MultipartReceipt], None]) -> FileVersion:
        """Persist attempted completion before the only completion request.

        An uncertain completion is NOT automatically retried or aborted.
        The caller may inspect the current object and operator/provider evidence.
        Current path/size alone is not proof that this upload committed.
        """
        receipt.require_active()
        if receipt.accepted_bytes != receipt.total_bytes:
            raise ValueError("Cannot complete an incomplete multipart upload")
        # Authorization and local serialization may fail definitively before
        # a completion request. Only persist intent once both have succeeded.
        grant = self._grant(receipt.location, "write")
        body = self._control_payload(grant, {
            "uploadId": receipt.upload_id, "parts": [part.to_wire() for part in receipt.parts]})
        attempted = replace(receipt, completion_attempted=True)
        persist(attempted)
        try:
            result = self._control(grant, "multipart/complete", body)
            version = _version_from_stat(receipt.location, result)
            if version.size != receipt.total_bytes:
                raise ProtocolError("Completed FILE size differs from the known upload length")
            return version
        except Exception as exc:
            raise MultipartOutcomeUncertain("Multipart completion outcome is uncertain", attempted) from exc

    def abort_upload(self, receipt: MultipartReceipt) -> None:
        """Explicit abort of an active session before attempted completion."""
        receipt.require_active(allow_uncertain_part=True)
        grant = self._grant(receipt.location, "write")
        with self._request(grant, "multipart", "DELETE", query={"uploadId": receipt.upload_id}) as response:
            if response.status != 204:
                raise ProtocolError("Unexpected multipart abort status")


class SeekableFileReader(io.RawIOBase):
    """One bounded local window of previously authorized, exact-version FILE bytes.

    Reads on a cache miss acquire a fresh grant and check the original current
    object version. Already buffered bytes are local observations, not a new
    grant or an authorization refresh. A failed read never advances position;
    the caller must discard any partially modified readinto buffer.
    """

    def __init__(self, files: FileClient, version: FileVersion, window_bytes: int, max_read_bytes: int, *,
                 start: int = 0, stop: int | None = None):
        super().__init__()
        if not isinstance(version, FileVersion):
            raise TypeError("An observed FileVersion is required")
        if any(type(bound) is not int or not 0 < bound <= _MAX_CHUNK_BYTES
               for bound in (window_bytes, max_read_bytes)):
            raise ValueError("FILE reader window and read bounds must be between 1 byte and 8 MiB")
        end = version.size if stop is None else stop
        if type(start) is not int or type(end) is not int or not 0 <= start <= end <= version.size:
            raise ValueError("FILE seekable range is outside the observed object")
        self._files = files
        self._version = version
        self._origin = start
        self._length = end - start
        self._window_bytes = window_bytes
        self._max_read_bytes = max_read_bytes
        self._position = 0
        self._window_start = 0
        self._window = bytearray()

    def _require_open(self) -> None:
        if self.closed:
            raise ValueError("I/O operation on closed FILE reader")
        self._files._client._require_open()

    def readable(self) -> bool:
        self._require_open()
        return True

    def seekable(self) -> bool:
        self._require_open()
        return True

    def tell(self) -> int:
        self._require_open()
        return self._position

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        self._require_open()
        offset = index(offset)
        if whence == io.SEEK_SET:
            position = offset
        elif whence == io.SEEK_CUR:
            position = self._position + offset
        elif whence == io.SEEK_END:
            position = self._length + offset
        else:
            raise ValueError("Invalid FILE seek origin")
        if position < 0:
            raise ValueError("Negative FILE seek position")
        self._position = position
        return position

    def _available(self) -> int:
        return max(0, self._length - self._position)

    def _bounded_count(self, size: int | None) -> int:
        self._require_open()
        size = -1 if size is None else index(size)
        available = self._available()
        count = available if size < 0 else min(size, available)
        if count > self._max_read_bytes:
            raise ValueError("FILE read exceeds the configured byte bound; use bounded reads or open_range")
        return count

    def read(self, size: int | None = -1) -> bytes:
        count = self._bounded_count(size)
        start = self._position
        if count and count <= self._window_bytes - start % self._window_bytes:
            # The exact fetch already owns this entire range. Copy once into
            # the caller's immutable bytes instead of staging a second array.
            self._fill_window(start)
            offset = start - self._window_start
            with memoryview(self._window) as window:
                result = bytes(window[offset:offset + count])
            self._position = start + count
            return result
        output = bytearray(count)
        with memoryview(output) as target:
            self._copy(target)
        return bytes(output)

    def readall(self) -> bytes:
        return self.read()

    def readinto(self, buffer) -> int:
        self._require_open()
        with memoryview(buffer) as original:
            if original.readonly:
                raise TypeError("FILE readinto requires a writable buffer")
            with original.cast("B") as target:
                count = min(len(target), self._available(), self._max_read_bytes)
                with target[:count] as selected:
                    self._copy(selected)
                return count

    def readline(self, size: int | None = -1) -> bytes:
        # A default line read is bounded by the line, not the remainder of
        # the object. Explicit sizes retain the same bound as read(size).
        self._require_open()
        size = -1 if size is None else index(size)
        count = self._bounded_count(self._max_read_bytes if size < 0 else size)
        start = self._position
        data = bytearray()
        try:
            while len(data) < count:
                position = start + len(data)
                self._fill_window(position)
                offset = position - self._window_start
                stop = min(len(self._window), offset + count - len(data))
                newline = self._window.find(b"\n", offset, stop)
                if newline >= 0:
                    stop = newline + 1
                with memoryview(self._window) as window:
                    data.extend(window[offset:stop])
                if newline >= 0:
                    break
            if size < 0 and len(data) < self._available() and not data.endswith(b"\n"):
                raise ValueError("FILE line exceeds the configured byte bound; use bounded readline(size)")
        except BaseException:
            self._clear_window()
            raise
        self._position = start + len(data)
        return bytes(data)

    def readlines(self, hint: int = -1):
        raise io.UnsupportedOperation("Use bounded FILE reads or open_range instead of collecting lines")

    def _clear_window(self) -> None:
        self._window = bytearray()
        self._window_start = 0

    def _fill_window(self, position: int) -> None:
        if self._window_start <= position < self._window_start + len(self._window):
            return
        self._clear_window()
        start = position // self._window_bytes * self._window_bytes
        stop = min(start + self._window_bytes, self._length)
        fetched = bytearray(stop - start)
        offset = 0
        with self._files.open_range(self._version, start=self._origin + start, stop=self._origin + stop) as chunks:
            for chunk in chunks:
                if not chunk or len(chunk) > len(fetched) - offset:
                    raise ProtocolError("FILE reader received bytes outside its exact window")
                fetched[offset:offset + len(chunk)] = chunk
                offset += len(chunk)
        if offset != len(fetched):
            raise ProtocolError("FILE reader did not receive its complete exact window")
        self._window = fetched
        self._window_start = start

    def _copy(self, target: memoryview) -> None:
        # Commit the new cursor only after all required windows have succeeded.
        copied = 0
        start = self._position
        try:
            while copied < len(target):
                position = start + copied
                self._fill_window(position)
                offset = position - self._window_start
                count = min(len(target) - copied, len(self._window) - offset)
                with memoryview(self._window) as window:
                    target[copied:copied + count] = window[offset:offset + count]
                copied += count
        except BaseException:
            self._clear_window()
            raise
        self._position = start + copied

    def close(self) -> None:
        if not self.closed:
            self._clear_window()
        super().close()


def _version_from_stat(location: FileLocation, body: dict) -> FileVersion:
    if body.get("path") != location.path:
        raise ProtocolError("FILE metadata path differs from authorized path")
    provider_version = text(body.get("providerVersion"), "FILE provider version")
    _validate_immutable_version(provider_version, body.get("immutableVersionId"))
    try:
        return FileVersion(location, provider_version, integer(body.get("size"), "FILE size"),
                           body.get("etag"), body.get("contentType"))
    except ValueError as exc:
        raise ProtocolError("FILE backend did not prove a current conditional version") from exc


@dataclass(frozen=True, slots=True)
class MultipartSourceManifest:
    """Local content commitment, independent of the provider ETag or upload acceptance."""

    total_bytes: int
    part_size: int
    sha256: str
    part_sha256: tuple[str, ...]

    def __post_init__(self) -> None:
        if (type(self.part_size) is not int or not 0 < self.part_size <= _MAX_PART_BYTES
                or type(self.total_bytes) is not int or not 0 < self.total_bytes <= self.part_size * _MAX_PARTS):
            raise ValueError("Invalid multipart source manifest length")
        if type(self.sha256) is not str or _SHA256_HEX.fullmatch(self.sha256) is None:
            raise ValueError("Invalid multipart source SHA-256")
        if (not isinstance(self.part_sha256, (list, tuple))
                or len(self.part_sha256) != (self.total_bytes + self.part_size - 1) // self.part_size
                or any(type(digest) is not str or _SHA256_HEX.fullmatch(digest) is None
                       for digest in self.part_sha256)):
            raise ValueError("Invalid multipart source part digests")
        object.__setattr__(self, "part_sha256", tuple(self.part_sha256))

    def to_dict(self) -> dict:
        return {"version": 1, "totalBytes": self.total_bytes, "partSize": self.part_size,
                "sha256": self.sha256, "partSha256": list(self.part_sha256)}

    @classmethod
    def from_dict(cls, value: dict) -> MultipartSourceManifest:
        if (type(value) is not dict or set(value) != {"version", "totalBytes", "partSize", "sha256", "partSha256"}
                or type(value["version"]) is not int or value["version"] != 1):
            raise ValueError("Unsupported multipart source manifest")
        return cls(value["totalBytes"], value["partSize"], value["sha256"], value["partSha256"])


def _capture_source_manifest(source: BinaryIO, total: int, part_size: int, chunk_bytes: int) -> MultipartSourceManifest:
    if not source.seekable() or source.tell() != 0:
        raise ValueError("Multipart source must be seekable at its beginning before binding")
    primary = None
    try:
        source.seek(0, 2)
        if source.tell() != total:
            raise ValueError("Multipart source length differs from the declared upload")
        source.seek(0)
        whole = hashlib.sha256()
        parts = []
        remaining = total
        while remaining:
            part = hashlib.sha256()
            unread = min(remaining, part_size)
            remaining -= unread
            while unread:
                count = min(unread, chunk_bytes)
                data = source.read(count)
                if not isinstance(data, bytes) or not data or len(data) > count:
                    raise IOError("Multipart source ended or returned invalid bytes during binding")
                whole.update(data)
                part.update(data)
                unread -= len(data)
            parts.append(part.hexdigest())
        if source.read(1) != b"":
            raise ValueError("Multipart source length changed during binding")
        return MultipartSourceManifest(total, part_size, whole.hexdigest(), tuple(parts))
    except BaseException as exc:
        primary = exc
        raise
    finally:
        _close_preserving(lambda: source.seek(0), primary)


@dataclass(frozen=True, slots=True)
class MultipartPart:
    number: int
    etag: str
    size: int
    source_sha256: str

    def __post_init__(self) -> None:
        if type(self.number) is not int or not 1 <= self.number <= _MAX_PARTS:
            raise ValueError("Invalid multipart part number")
        if not bounded_identity_text(self.etag, max_bytes=1024):
            raise ValueError("Invalid multipart part ETag")
        if type(self.size) is not int or not 0 < self.size <= _MAX_PART_BYTES:
            raise ValueError("Invalid multipart part size")
        if type(self.source_sha256) is not str or _SHA256_HEX.fullmatch(self.source_sha256) is None:
            raise ValueError("Invalid multipart acknowledged source digest")

    def to_wire(self) -> dict:
        # Only the existing provider receipt is transmitted to multipart/complete.
        return {"partNumber": self.number, "etag": self.etag, "size": self.size}

    def to_receipt(self) -> dict:
        return {**self.to_wire(), "sourceSha256": self.source_sha256}


@dataclass(frozen=True, slots=True)
class MultipartReceipt:
    """Caller-owned upload receipt; upload ID is sensitive, not server status.

    Persist securely after binding a source and after each accepted part.
    A bound manifest commits the bytes the SDK observed locally; verified
    per-part digests accompany the existing provider receipts. Legacy unbound
    receipts prove only length/acknowledgement, not unchanged source content.
    These are not proof that an unacknowledged request was absent or that
    the provider independently checked SHA-256. There is no public server
    list/status operation for multipart reconciliation.
    """

    location: FileLocation
    upload_id: str = field(repr=False)
    total_bytes: int
    part_size: int
    expires_at_epoch_ms: int
    content_type: str
    parts: tuple[MultipartPart, ...] = ()
    completion_attempted: bool = False
    part_attempted: int | None = None
    source_manifest: MultipartSourceManifest | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.location, FileLocation):
            raise ValueError("Multipart FILE location required")
        if not bounded_identity_text(self.upload_id, max_bytes=8192):
            raise ValueError("Invalid multipart upload token")
        if type(self.part_size) is not int or not 0 < self.part_size <= _MAX_PART_BYTES:
            raise ValueError("Invalid multipart part size")
        if type(self.total_bytes) is not int or not 0 < self.total_bytes <= self.part_size * _MAX_PARTS:
            raise ValueError("Invalid multipart total size")
        if not bounded_identity_text(self.content_type, max_bytes=255):
            raise ValueError("Invalid multipart content type")
        _epoch_ms(self.expires_at_epoch_ms, "multipart session expiry")
        if type(self.completion_attempted) is not bool:
            raise ValueError("Invalid multipart completion intent")
        manifest = self.source_manifest
        if manifest is not None and (not isinstance(manifest, MultipartSourceManifest)
                                     or manifest.total_bytes != self.total_bytes
                                     or manifest.part_size != self.part_size):
            raise ValueError("Multipart source manifest differs from the session")
        if not isinstance(self.parts, (tuple, list)) or len(self.parts) > _MAX_PARTS:
            raise ValueError("Multipart receipt exceeds its bounded part count")
        parts = tuple(self.parts)
        if manifest is None and (parts or self.part_attempted is not None or self.completion_attempted):
            raise ValueError("Multipart receipt requires a bound source manifest before any part or intent")
        offset = 0
        for number, part in enumerate(parts, 1):
            if (not isinstance(part, MultipartPart) or part.number != number
                    or part.size != min(self.part_size, self.total_bytes - offset)):
                raise ValueError("Multipart receipts must cover exact contiguous parts")
            if manifest is None or part.source_sha256 != manifest.part_sha256[number - 1]:
                raise ValueError("Multipart acknowledged part differs from the bound source manifest")
            offset += part.size
        if self.completion_attempted and offset != self.total_bytes:
            raise ValueError("Completion intent requires all exact parts")
        if self.part_attempted is not None and (type(self.part_attempted) is not int
                or self.part_attempted != len(parts) + 1 or offset >= self.total_bytes
                or self.completion_attempted):
            raise ValueError("Invalid uncertain multipart part intent")
        object.__setattr__(self, "parts", parts)

    @property
    def accepted_bytes(self) -> int:
        return sum(part.size for part in self.parts)

    def require_active(self, *, allow_uncertain_part: bool = False) -> None:
        if self.completion_attempted:
            raise ValueError("Multipart completion already attempted; reconcile explicitly")
        if self.part_attempted is not None and not allow_uncertain_part:
            raise ValueError("Multipart part outcome uncertain; reconcile explicitly")
        if datetime.now(timezone.utc) >= _epoch_ms(self.expires_at_epoch_ms, "multipart expiry"):
            raise TimeoutError("Multipart session expired")

    def to_dict(self) -> dict:
        """Sensitive opaque upload token; store only in caller-approved storage."""
        location = self.location
        value = {"location": {"kind": location.kind, "catalog": location.catalog, "schema": location.schema,
                             "space": location.space, "path": location.path},
                "uploadId": self.upload_id, "totalBytes": self.total_bytes, "partSize": self.part_size,
                "expiresAtEpochMillis": self.expires_at_epoch_ms, "contentType": self.content_type,
                "parts": [part.to_receipt() for part in self.parts],
                "completionAttempted": self.completion_attempted, "partAttempted": self.part_attempted,
                "sourceManifest": None if self.source_manifest is None else self.source_manifest.to_dict()}
        return value

    @classmethod
    def from_dict(cls, value: dict) -> MultipartReceipt:
        fields = {"location", "uploadId", "totalBytes", "partSize", "expiresAtEpochMillis", "contentType",
                  "parts", "completionAttempted", "partAttempted", "sourceManifest"}
        if (type(value) is not dict or set(value) != fields or type(value["parts"]) is not list
                or len(value["parts"]) > _MAX_PARTS):
            raise ValueError("Invalid multipart receipt fields; bound source manifest field is required")
        location = value["location"]
        if type(location) is not dict or set(location) != {"kind", "catalog", "schema", "space", "path"}:
            raise ValueError("Invalid multipart FILE location")
        manifest = None if value["sourceManifest"] is None else MultipartSourceManifest.from_dict(value["sourceManifest"])
        parts = []
        for part in value["parts"]:
            if type(part) is not dict or set(part) != {"partNumber", "etag", "size", "sourceSha256"}:
                raise ValueError("Multipart part must contain proof of the bound source manifest")
            parts.append(MultipartPart(part["partNumber"], part["etag"], part["size"], part["sourceSha256"]))
        return cls(FileLocation(**location), value["uploadId"], value["totalBytes"], value["partSize"],
                   value["expiresAtEpochMillis"], value["contentType"], tuple(parts),
                   value["completionAttempted"], value["partAttempted"], manifest)


class MultipartPartNotAdmitted(PangrovaError):
    """The authorized Worker refused the part before provider I/O; the prior receipt can resume."""

    def __init__(self, receipt: MultipartReceipt):
        super().__init__("Worker did not admit the multipart part")
        self.receipt = receipt


class MultipartOutcomeUncertain(PangrovaError):
    """An upload operation did not produce a conclusive validated receipt."""

    def __init__(self, message: str, receipt: MultipartReceipt):
        super().__init__(message)
        self.receipt = receipt


class _PartStream:
    """urllib/http.client file-like input; never reads more than one bounded chunk."""

    def __init__(self, source: BinaryIO, length: int, chunk_bytes: int, expected_sha256: str | None = None):
        self.source = source
        self.remaining = length
        self.chunk_bytes = chunk_bytes
        self._expected_sha256 = expected_sha256
        self._digest = None if expected_sha256 is None else hashlib.sha256()

    def verify_source(self) -> str:
        if self.remaining:
            raise ProtocolError("Multipart source was not completely consumed")
        if self._digest is None:
            raise ProtocolError("Multipart source lacks its required SHA-256 commitment")
        actual = self._digest.hexdigest()
        if actual != self._expected_sha256:
            raise ProtocolError("Multipart part bytes differ from the bound source SHA-256")
        return actual

    def read(self, size: int = -1) -> bytes:
        if self.remaining == 0:
            return b""
        count = min(self.remaining, self.chunk_bytes, size if size >= 0 else self.chunk_bytes)
        if count == 0:
            return b""
        data = self.source.read(count)
        if not isinstance(data, bytes) or not data or len(data) > count:
            raise IOError("Multipart source ended or returned invalid bytes")
        self.remaining -= len(data)
        if self._digest is not None:
            self._digest.update(data)
        return data
