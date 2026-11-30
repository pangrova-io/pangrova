"""Authorized bounded FILE reads over the public signed Worker data plane."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
import json
from typing import BinaryIO
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import HTTPSHandler, ProxyHandler, Request, build_opener
from http.client import HTTPException
import ssl

from ._http import _NoRedirect, _read_bounded, RestTransport
from .client import Client, _positive
from .errors import ConnectionError, PangrovaError, ProtocolError, RequestError, _close_preserving
from .models import integer, text
from .dataset import _epoch_ms

_MAX_CHUNK_BYTES = 8 * 1024 * 1024
_MAX_PART_BYTES = 64 * 1024 * 1024
_MAX_PARTS = 10_000
_MAX_CONTROL_BYTES = 4 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class FileLocation:
    """One relative path in a named Stage or Volume."""

    kind: str
    catalog: str
    schema: str
    space: str
    path: str

    def __post_init__(self) -> None:
        if self.kind not in ("stages", "volumes"):
            raise ValueError("File kind must be stages or volumes")
        for value in (self.catalog, self.schema, self.space):
            if (type(value) is not str or not value.strip() or value in (".", "..")
                    or any(c in "/\\?#" or ord(c) < 32 or ord(c) == 127 for c in value)):
                raise ValueError("Invalid file-space identifier")
        if (type(self.path) is not str or any(c == "\\" or ord(c) < 32 or ord(c) == 127 for c in self.path)
                or any(part in ("", ".", "..") for part in self.path.split("/"))):
            raise ValueError("File path must be a nonempty relative object path")

    @property
    def access_path(self) -> str:
        return "/v1/" + "/".join(quote(value, safe="") for value in (
            self.kind, self.catalog, self.schema, self.space)) + "/files/access"


@dataclass(frozen=True, slots=True)
class FileVersion:
    """Observed current object identity for a conditional exact-version read."""

    location: FileLocation
    version: str
    size: int
    etag: str | None = None
    content_type: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.location, FileLocation):
            raise ValueError("File location is required")
        if type(self.version) is not str or not self.version.strip() or self.version == "null":
            raise ValueError("A real provider version is required")
        if type(self.size) is not int or self.size < 0:
            raise ValueError("A nonnegative object size is required")
        if any(value is not None and type(value) is not str for value in (self.etag, self.content_type)):
            raise ValueError("Invalid FILE metadata representation")
        if self.etag is not None and any(ord(c) < 32 or ord(c) == 127 for c in self.etag):
            raise ValueError("Invalid FILE entity tag")

    @property
    def strong_etag(self) -> str | None:
        if self.etag is None or self.etag.startswith('W/"'):
            return None
        return self.etag if self.etag.startswith('"') else '"' + self.etag + '"'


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
        self._opener = build_opener(ProxyHandler({}), _NoRedirect(), HTTPSHandler(context=context))

    def _grant(self, location: FileLocation, operation: str) -> _Grant:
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

    def _remaining(self, grant: _Grant) -> float:
        remaining = (grant.expires_at - datetime.now(timezone.utc)).total_seconds()
        if remaining <= 0:
            raise TimeoutError("FILE access grant expired; obtain a new authorized read")
        return min(self._timeout, remaining)

    @contextmanager
    def _request(self, grant: _Grant, resource: str, method: str, *,
                 query: dict[str, str] | None = None, headers: dict[str, str] | None = None,
                 data=None, query_grant: bool = True):
        fields = {"descriptor": grant.descriptor, "signature": grant.signature} if query_grant else {}
        if query:
            fields.update(query)
        url = grant.origin + "/v1/file-space/" + resource
        if fields:
            url += "?" + urlencode(fields)
        req = Request(url, method=method, headers=headers or {}, data=data)
        try:
            response = self._opener.open(req, timeout=self._remaining(grant))
        except HTTPError as exc:
            exc.close()
            raise RequestError(exc.code, None, "FILE Worker rejected authorized operation") from None
        except (URLError, HTTPException, OSError) as exc:
            raise ConnectionError("FILE Worker request could not complete") from None
        primary = None
        try:
            yield response
        except BaseException as exc:
            primary = exc
            raise
        finally:
            _close_preserving(response.close, primary)

    @staticmethod
    def _read(response, limit: int) -> bytes:
        try:
            return response.read(limit)
        except (HTTPException, OSError):
            # Do not chain URLs or signed descriptor-bearing exceptions.
            raise ConnectionError("FILE Worker stream could not complete") from None

    def stat(self, location: FileLocation) -> FileVersion:
        """Observe the current version; fail if backend cannot prove a version."""
        grant = self._grant(location, "head")
        with self._request(grant, "head", "POST", headers={"Accept": "application/json"}) as response:
            if response.status != 200:
                raise ProtocolError("Unexpected FILE metadata status")
            body = self._json_response(response, limit=64 * 1024)
        if body.get("path") != location.path:
            raise ProtocolError("FILE metadata path differs from authorized path")
        try:
            version = FileVersion(location, text(body.get("providerVersion"), "FILE provider version"),
                                  integer(body.get("size"), "FILE size"), body.get("etag"), body.get("contentType"))
        except ValueError as exc:
            raise ProtocolError("FILE backend did not prove an immutable current version") from exc
        self._remaining(grant)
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
        headers = {"Accept": "application/octet-stream", "Accept-Encoding": "identity"}
        expected = end - start
        if version.strong_etag is not None:
            headers["If-Match"] = version.strong_etag
        if version.size:
            headers["Range"] = f"bytes={start}-{end - 1}"
        with self._request(grant, "object", "GET", query={"version": version.version}, headers=headers) as response:
            if version.size:
                if (response.status != 206
                        or response.headers.get("Content-Range") != f"bytes {start}-{end - 1}/{version.size}"):
                    raise ProtocolError("FILE Worker did not deliver the exact requested range")
            elif response.status != 200:
                raise ProtocolError("Unexpected status for empty FILE")
            if response.headers.get("Content-Length") != str(expected):
                raise ProtocolError("FILE response length differs from exact range")
            if response.headers.get("Content-Encoding", "identity") != "identity":
                raise ProtocolError("FILE range must not be transformed")
            if version.strong_etag is not None and response.headers.get("ETag") != version.strong_etag:
                raise ProtocolError("FILE response entity identity differs from observed version")

            def chunks():
                remaining = expected
                while remaining:
                    self._remaining(grant)
                    data = self._read(response, min(self._chunk_bytes, remaining))
                    self._remaining(grant)
                    if not data:
                        raise ProtocolError("FILE stream ended before declared range")
                    remaining -= len(data)
                    yield data

            stream = chunks()
            try:
                yield stream
            finally:
                stream.close()

    @staticmethod
    def _control_payload(grant: _Grant, body: dict) -> bytes:
        payload = {"descriptor": grant.descriptor, "signature": grant.signature} | body
        data = json.dumps(payload, allow_nan=False, separators=(",", ":")).encode("utf-8")
        if len(data) > _MAX_CONTROL_BYTES:
            raise ValueError("Multipart control request exceeds its byte bound")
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
        if type(content_type) is not str or not content_type.strip() or len(content_type) > 255:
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

    def upload_next_part(self, receipt: MultipartReceipt, source: BinaryIO,
                         persist: Callable[[MultipartReceipt], None]) -> MultipartReceipt:
        """Send one sequential part from a seekable source, with bounded reads.

        The callback must durably persist intent before each request and the
        accepted receipt before advancing. No implicit retry after ambiguity.
        """
        receipt.require_active()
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
        body = _PartStream(source, length, self._chunk_bytes)
        grant = self._grant(receipt.location, "write")
        attempted = replace(receipt, part_attempted=part_number)
        persist(attempted)
        try:
            with self._request(grant, "multipart/part", "PUT",
                               query={"uploadId": receipt.upload_id, "partNumber": str(part_number), "length": str(length)},
                               headers={"Accept": "application/json", "Content-Type": "application/octet-stream",
                                        "Content-Length": str(length)}, data=body) as response:
                result = self._json_response(response)
            part = MultipartPart(integer(result.get("partNumber"), "multipart part number"),
                                 text(result.get("etag"), "multipart part ETag"),
                                 integer(result.get("size"), "multipart part length"))
            if part.number != part_number or part.size != length or body.remaining != 0:
                raise ProtocolError("Multipart provider receipt differs from the exact sent part")
            accepted = replace(receipt, parts=receipt.parts + (part,))
            persist(accepted)
            return accepted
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


def _version_from_stat(location: FileLocation, body: dict) -> FileVersion:
    if body.get("path") != location.path:
        raise ProtocolError("FILE metadata path differs from authorized path")
    try:
        return FileVersion(location, text(body.get("providerVersion"), "FILE provider version"),
                           integer(body.get("size"), "FILE size"), body.get("etag"), body.get("contentType"))
    except ValueError as exc:
        raise ProtocolError("FILE backend did not prove an immutable current version") from exc


@dataclass(frozen=True, slots=True)
class MultipartPart:
    number: int
    etag: str
    size: int

    def __post_init__(self) -> None:
        if type(self.number) is not int or not 1 <= self.number <= _MAX_PARTS:
            raise ValueError("Invalid multipart part number")
        if type(self.etag) is not str or not self.etag or len(self.etag) > 1024:
            raise ValueError("Invalid multipart part ETag")
        if type(self.size) is not int or not 0 < self.size <= _MAX_PART_BYTES:
            raise ValueError("Invalid multipart part size")

    def to_wire(self) -> dict:
        return {"partNumber": self.number, "etag": self.etag, "size": self.size}


@dataclass(frozen=True, slots=True)
class MultipartReceipt:
    """Caller-owned upload receipt; upload ID is sensitive, not server status.

    Persist securely after each accepted part. This preserves the observed
    receipts, not proof that an unacknowledged request was absent. There is
    no public server list/status operation for multipart reconciliation.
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

    def __post_init__(self) -> None:
        if not isinstance(self.location, FileLocation):
            raise ValueError("Multipart FILE location required")
        if type(self.upload_id) is not str or not self.upload_id or len(self.upload_id) > 8192:
            raise ValueError("Invalid multipart upload token")
        if type(self.part_size) is not int or not 0 < self.part_size <= _MAX_PART_BYTES:
            raise ValueError("Invalid multipart part size")
        if type(self.total_bytes) is not int or not 0 < self.total_bytes <= self.part_size * _MAX_PARTS:
            raise ValueError("Invalid multipart total size")
        if type(self.content_type) is not str or not self.content_type.strip() or len(self.content_type) > 255:
            raise ValueError("Invalid multipart content type")
        _epoch_ms(self.expires_at_epoch_ms, "multipart session expiry")
        if type(self.completion_attempted) is not bool:
            raise ValueError("Invalid multipart completion intent")
        parts = tuple(self.parts)
        offset = 0
        for number, part in enumerate(parts, 1):
            if (not isinstance(part, MultipartPart) or part.number != number
                    or part.size != min(self.part_size, self.total_bytes - offset)):
                raise ValueError("Multipart receipts must cover exact contiguous parts")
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
        return {"location": {"kind": location.kind, "catalog": location.catalog, "schema": location.schema,
                             "space": location.space, "path": location.path},
                "uploadId": self.upload_id, "totalBytes": self.total_bytes, "partSize": self.part_size,
                "expiresAtEpochMillis": self.expires_at_epoch_ms, "contentType": self.content_type,
                "parts": [part.to_wire() for part in self.parts],
                "completionAttempted": self.completion_attempted, "partAttempted": self.part_attempted}

    @classmethod
    def from_dict(cls, value: dict) -> MultipartReceipt:
        return cls(FileLocation(**value["location"]), value["uploadId"], value["totalBytes"], value["partSize"],
                   value["expiresAtEpochMillis"], value["contentType"],
                   tuple(MultipartPart(part["partNumber"], part["etag"], part["size"]) for part in value["parts"]),
                   value["completionAttempted"], value["partAttempted"])


class MultipartOutcomeUncertain(PangrovaError):
    """An upload operation did not produce a conclusive validated receipt."""

    def __init__(self, message: str, receipt: MultipartReceipt):
        super().__init__(message)
        self.receipt = receipt


class _PartStream:
    """urllib/http.client file-like input; never reads more than one bounded chunk."""

    def __init__(self, source: BinaryIO, length: int, chunk_bytes: int):
        self.source = source
        self.remaining = length
        self.chunk_bytes = chunk_bytes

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
        return data
