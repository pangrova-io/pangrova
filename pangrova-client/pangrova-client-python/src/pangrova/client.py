"""Coordinator SDK with explicit query and Flight result ownership."""

from __future__ import annotations

import copy
import math
import re
import socket
import ssl
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO
from threading import Lock
from time import monotonic, sleep
from uuid import uuid4
from urllib.parse import quote, urlencode
from urllib.error import URLError
from weakref import WeakSet

from .media import MediaRef, resolve_media
from ._flight import FlightBatchStream, DEFAULT_FLIGHT_MESSAGE_BYTES, MAXIMUM_FLIGHT_MESSAGE_BYTES
from ._file_worker_http import FileWorkerHttp
from .catalog import (CatalogCollectionLimits, CatalogMetadataCursor, ExtendedColumnDescription,
                      IndexStatus, MaterializationStatus, StorageProfileDescription,
                      SemanticViewStatus, EmbeddingModelDescription,
                      DEFAULT_COLLECTION_LIMITS, MAX_SCHEMA_NAMES, MAX_SCHEMA_BYTES,
                      INDEX_DESCRIPTOR_FIELDS, INDEX_STATUS_FIELDS, MATERIALIZATION_STATUS_FIELDS, STORAGE_PROFILE_FIELDS,
                      SEMANTIC_VIEW_FIELDS, EMBEDDING_MODEL_FIELDS,
                      collect, remaining, require_schema_bounds, sorted_unique)
from ._http import RestTransport
from ._arrow_ipc import require_ipc_output, write_ipc_batches
from .lineage import QueryLineage
from ._sql import bind_parameters
from .errors import ConnectionError, PangrovaError, ProtocolError, RequestError, QueryError, _close_preserving
from .sql_session import SqlSessionSelection, SqlSessionRevision, canonical_id, session_key, session_properties as _sql_properties
from .models import (BranchSelection, QueryHistoryStatus, QueryOwner, QueryStatus, ResultEndpoint,
                     authority, integer, object_value, text)

if TYPE_CHECKING:
    from pyarrow import RecordBatch

# PangrovaTypeConverter FILE display, guarded by the exact signature in
# connector-api FileColumnDeclaration.selectedStorage before publication.
_FILE_ROW_DECLARATION = (
    "ROW(uri VARCHAR,mime_type VARCHAR,size BIGINT,checksum VARCHAR,created_at TIMESTAMP)"
)


def _positive(value: float, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a finite positive number")
    return float(value)


def _identifier(value: str) -> str:
    # Double-quoted identifiers follow the canonical Pangrova lexer.
    if type(value) is not str or not value or any(ord(c) < 32 for c in value):
        raise ValueError("Identifier components must be nonempty text without control characters")
    return '"' + value.replace('"', '""') + '"'


def _qualified_name(parts: Sequence[str]) -> str:
    if isinstance(parts, (str, bytes)) or not parts:
        raise ValueError("A qualified name must contain components")
    return ".".join(_identifier(p) for p in parts)


def _array(payload: dict, name: str) -> list:
    value = payload.get(name)
    if not isinstance(value, list):
        raise ProtocolError(f"Expected array: {name}")
    return value


def _properties(value: Mapping[str, str] | None) -> dict[str, str]:
    if value is None:
        return {}
    if not isinstance(value, Mapping) or any(type(k) is not str or type(v) is not str for k, v in value.items()):
        raise TypeError("Session properties must map text keys to text values")
    return dict(value)


def _metadata_pattern(pattern: str | None):
    """JDBC metadata pattern semantics: %, _, backslash escape; case-sensitive."""
    if pattern is None:
        return lambda value: True
    if type(pattern) is not str:
        raise TypeError("Metadata pattern must be text")
    expression = []
    escaped = False
    for char in pattern:
        if escaped:
            expression.append(re.escape(char))
            escaped = False
        elif char == "\\":
            escaped = True
        elif char == "%":
            expression.append(".*")
        elif char == "_":
            expression.append(".")
        else:
            expression.append(re.escape(char))
    if escaped:
        expression.append(re.escape("\\"))
    compiled = re.compile("".join(expression), re.DOTALL)
    return lambda value: compiled.fullmatch(value) is not None


def _query_path(query_id: str) -> str:
    if (type(query_id) is not str or not query_id.strip() or query_id in (".", "..")
            or any(c in "/\\?#" or ord(c) < 32 or ord(c) == 127 for c in query_id)):
        raise ValueError("Query ID must be one nonempty path component")
    return "/v1/query/" + quote(query_id, safe="")


def _cancel_outcome(query_id: str, status: int, payload: dict) -> str:
    expected = {200: "ALREADY_TERMINAL", 202: "CANCEL_ACCEPTED", 404: "NOT_FOUND"}[status]
    if (payload.get("query_id") != query_id or payload.get("outcome") != expected
            or payload.get("cancelled") is not (status == 202)):
        raise ProtocolError("Cancellation result does not match requested query or status")
    return expected


def _safe_read_failover(failure: ConnectionError) -> bool:
    """Only known transport failures permit another approved GET ingress.

    Certificate/hostname failures, HTTP errors, malformed responses and
    non-owner-bound operations are deliberately not retried.
    """
    cause = failure.__cause__
    if isinstance(cause, URLError):
        cause = cause.reason
    if isinstance(cause, ssl.SSLError):
        return False
    return isinstance(cause, (TimeoutError, ConnectionRefusedError, ConnectionResetError,
                              ConnectionAbortedError, BrokenPipeError, socket.gaierror))


class Client:
    """Owns a single configured Coordinator origin and any open Flight streams."""

    def __init__(self, coordinator_url: str, *, token: str | None = None,
                 username: str | None = None, password: str | None = None,
                 timeout: float = 30.0, query_timeout: float = 1800.0,
                 allow_insecure: bool = False, ca_file: str | None = None,
                 flight_ca_file: str | None = None,
                 flight_certificate_file: str | None = None,
                 flight_key_file: str | None = None,
                 max_response_bytes: int = 16 * 1024 * 1024,
                 max_flight_message_bytes: int = DEFAULT_FLIGHT_MESSAGE_BYTES,
                 max_batch_bytes: int = 64 * 1024 * 1024,
                 max_batch_rows: int = 65_536,
                 catalog: str | None = None, schema: str | None = None,
                 session_properties: Mapping[str, str] | None = None,
                 failover_urls: Sequence[str] = (),
                 max_retries: int = 3):
        self.timeout = _positive(timeout, "timeout")
        self.query_timeout = _positive(query_timeout, "query_timeout")
        if type(max_retries) is not int or max_retries < 0:
            raise ValueError("max_retries must be a non-negative integer")
        if type(max_response_bytes) is not int or max_response_bytes <= 0:
            raise ValueError("max_response_bytes must be a positive integer")
        for name, value in (("max_flight_message_bytes", max_flight_message_bytes),
                            ("max_batch_bytes", max_batch_bytes), ("max_batch_rows", max_batch_rows)):
            if type(value) is not int or not 0 < value <= 2_147_483_647:
                raise ValueError(f"{name} must be a positive signed 32-bit integer")
        if max_flight_message_bytes > MAXIMUM_FLIGHT_MESSAGE_BYTES:
            raise ValueError("max_flight_message_bytes exceeds the canonical Flight envelope")
        self._max_flight_message_bytes = max_flight_message_bytes
        self._max_batch_bytes = max_batch_bytes
        self._max_batch_rows = max_batch_rows
        if (flight_certificate_file is None) != (flight_key_file is None):
            raise ValueError("Flight mutual TLS requires both certificate and private key")
        self._rest = RestTransport(coordinator_url, token, username, password,
                                   ca_file, allow_insecure, max_response_bytes, max_retries)
        if isinstance(failover_urls, (str, bytes)) or not isinstance(failover_urls, Sequence) or len(failover_urls) > 16:
            raise ValueError("Configure at most 16 explicit Coordinator alternate origins")
        transports = [self._rest]
        for alternate in failover_urls:
            transport = RestTransport(alternate, token, username, password, ca_file,
                                      allow_insecure, max_response_bytes, max_retries)
            if (transport.origin.split("://", 1)[0] != self._rest.origin.split("://", 1)[0]
                    or any(transport.origin == current.origin for current in transports)):
                raise ValueError("Coordinator alternates must be distinct and use the primary transport scheme")
            transports.append(transport)
        self._transports = tuple(transports)
        self._allow_insecure = allow_insecure
        self._flight_ca = Path(flight_ca_file).read_bytes() if flight_ca_file else None
        self._flight_certificate = Path(flight_certificate_file).read_bytes() if flight_certificate_file else None
        self._flight_key = Path(flight_key_file).read_bytes() if flight_key_file else None
        self._defaults = _properties(session_properties)
        for key, value in (("catalog", catalog), ("schema", schema)):
            if value is not None:
                _identifier(value)
                self._defaults[key] = value
        self._branch_routes: dict[str, str | None] = {}
        self._streams: set[FlightBatchStream] = set()
        self._file_transports: WeakSet[FileWorkerHttp] = WeakSet()
        self._stream_lock = Lock()
        self._closed = False

    def __enter__(self) -> Client:
        self._require_open()
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        _close_preserving(self.close, exc)

    def _require_open(self) -> None:
        with self._stream_lock:
            if self._closed:
                raise PangrovaError("Client is closed")

    def _forget_stream(self, stream: FlightBatchStream) -> None:
        with self._stream_lock:
            self._streams.discard(stream)

    def _adopt_file_transport(self, transport: FileWorkerHttp) -> None:
        with self._stream_lock:
            if self._closed:
                transport.close()
                raise PangrovaError("Client is closed")
            self._file_transports.add(transport)

    def close(self) -> None:
        # Closing the owner and adopting a successfully opened stream are
        # mutually exclusive. Never hold the registry lock during native
        # cancellation or a network operation.
        with self._stream_lock:
            if self._closed:
                return
            self._closed = True
            active_streams = tuple(self._streams)
            file_transports = tuple(self._file_transports)
            self._file_transports.clear()
        failures = []
        for resource in (*file_transports, *active_streams):
            try:
                resource.close()
            except Exception as exc:
                failures.append(exc)
        if failures:
            raise PangrovaError("One or more Client connections or streams could not be closed") from failures[0]

    def _request_json(self, method: str, path: str, *, body: dict | None = None,
                      headers: dict[str, str] | None = None,
                      timeout: float | None = None,
                      accepted: tuple[int, ...] = (200,), response_limit: int | None = None) -> tuple[int, dict]:
        if response_limit is None:
            return self._request_json_at(self._rest, method, path, body=body, headers=headers,
                                         timeout=timeout, accepted=accepted)
        return self._request_json_at(self._rest, method, path, body=body, headers=headers,
                                     timeout=timeout, accepted=accepted, response_limit=response_limit)

    def _request_json_at(self, transport: RestTransport, method: str, path: str, *,
                         body: dict | None = None, headers: dict[str, str] | None = None,
                         timeout: float | None = None, accepted: tuple[int, ...] = (200,),
                         response_limit: int | None = None) -> tuple[int, dict]:
        self._require_open()
        if transport not in self._transports or not path.startswith("/v1/"):
            raise ValueError("REST request must target an approved Coordinator API")
        effective = self.timeout if timeout is None else min(self.timeout, _positive(timeout, "timeout"))
        if response_limit is None:
            return transport.request(method, path, body, effective, headers, accepted)
        return transport.request(method, path, body, effective, headers, accepted, response_limit=response_limit)

    def _post_binary(self, path: str, *, body: dict, timeout: float | None,
                     content_type: str, response_limit: int) -> bytes:
        self._require_open()
        if self._rest not in self._transports or not path.startswith("/v1/"):
            raise ValueError("REST request must target an approved Coordinator API")
        effective = self.timeout if timeout is None else min(self.timeout, _positive(timeout, "timeout"))
        return self._rest.post_bytes(path, body, effective, content_type, response_limit)

    def server_info(self) -> dict:
        """Check the service's advertised REST API compatibility."""
        _, payload = self._request_json("GET", "/v1/server/info")
        current = integer(payload.get("api_version"), "current API version")
        minimum = integer(payload.get("min_api_version"), "minimum API version")
        if not 1 <= minimum <= 2 <= current:
            raise ProtocolError("Coordinator does not support REST API version 2")
        return payload

    def health(self) -> dict:
        """Read readiness; a real 503 is not success and does not issue SQL."""
        status, payload = self._request_json("GET", "/v1/health", accepted=(200, 503))
        if payload.get("ready") is not (status == 200):
            raise ProtocolError("Coordinator readiness disagrees with HTTP status")
        return payload

    def ping(self) -> bool:
        """Return actual Coordinator readiness; transport errors propagate."""
        return self.health()["ready"]

    def liveness(self) -> bool:
        status, payload = self._request_json("GET", "/v1/health/live", accepted=(200, 503))
        if payload.get("live") is not (status == 200):
            raise ProtocolError("Coordinator liveness disagrees with HTTP status")
        return payload["live"]

    @property
    def session_properties(self) -> dict[str, str]:
        """Copy of current request defaults and server-confirmed branch routing."""
        properties = self._defaults.copy()
        for key, value in self._branch_routes.items():
            if value is None:
                properties.pop(key, None)
            else:
                properties[key] = value
        return properties

    def _apply_branch(self, selection: BranchSelection) -> None:
        self._branch_routes[selection.property_key] = selection.branch

    def query_status(self, query_id: str) -> QueryStatus:
        """Read own live query by ID on this ingress, without inventing a receipt."""
        _, payload = self._request_json("GET", _query_path(query_id) + "/state")
        status = QueryStatus.from_wire(payload)
        if status.query_id != query_id:
            raise ProtocolError("Query status identity changed")
        return status

    def query_history(self, query_id: str) -> QueryHistoryStatus:
        """Read authorized diagnostic history, not a recoverable result."""
        _, payload = self._request_json("GET", _query_path(query_id) + "/state?history=true")
        status = QueryHistoryStatus.from_wire(payload)
        if status.query_id != query_id:
            raise ProtocolError("Query history identity changed")
        return status

    def lineage_by_query(self, query_id: str) -> QueryLineage:
        """Read the own durable terminal lineage fact for an exact query ID."""
        if not isinstance(query_id, str) or not query_id.strip():
            raise ValueError("Lineage query ID must be nonempty text")
        path = "/v1/lineage/query?" + urlencode({"query_id": query_id}, quote_via=quote)
        _, payload = self._request_json("GET", path)
        fact = QueryLineage.from_wire(payload)
        if fact.query_id != query_id:
            raise ProtocolError("Lineage query identity changed")
        return fact

    def lineage_by_source(self, dataset: str, *, limit: int = 20) -> tuple[QueryLineage, ...]:
        """Read up to limit own terminal facts for an exact logical input dataset."""
        return self._lineage_by_dataset(dataset, limit, "source")

    def lineage_by_target(self, dataset: str, *, limit: int = 20) -> tuple[QueryLineage, ...]:
        """Read up to limit own terminal facts for an exact logical output dataset."""
        return self._lineage_by_dataset(dataset, limit, "target")

    def _lineage_by_dataset(self, dataset: str, limit: int, role: str) -> tuple[QueryLineage, ...]:
        if not isinstance(dataset, str) or not dataset.strip():
            raise ValueError("Lineage dataset name must be nonempty text")
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("Lineage query limit must be within [1, 100]")
        path = "/v1/lineage/" + role + "?" + urlencode({"dataset": dataset, "limit": limit}, quote_via=quote)
        _, payload = self._request_json("GET", path)
        results = _array(payload, "results")
        if len(results) > limit:
            raise ProtocolError("Lineage response exceeded requested row limit")
        facts = tuple(QueryLineage.from_wire(result) for result in results)
        for fact in facts:
            members = fact.inputs if role == "source" else fact.outputs
            if not any(member.name == dataset for member in members):
                raise ProtocolError("Lineage dataset identity changed")
        return facts

    def cancel_query(self, query_id: str) -> str:
        """Cancel an own query by ID on this ingress; not physical drain."""
        status, payload = self._request_json("POST", _query_path(query_id) + "/cancel", accepted=(200, 202, 404))
        return _cancel_outcome(query_id, status, payload)

    def _query_profile(self, query_id: str, headers: dict[str, str] | None = None, *, history=False,
                       transport: RestTransport | None = None) -> dict:
        path = "/v1/query/profile/" + _query_path(query_id).rsplit("/", 1)[-1] + "/json"
        if history:
            path += "?history=true"
        _, payload = self._request_json_at(transport or self._rest, "GET", path, headers=headers)
        if payload.get("queryId") != query_id:
            raise ProtocolError("Query profile identity changed")
        return payload

    def query_profile(self, query_id: str, *, history: bool = False) -> dict:
        return self._query_profile(query_id, history=history)

    def _query_profile_svg(self, query_id: str, headers: dict[str, str] | None = None,
                           transport: RestTransport | None = None) -> bytes:
        self._require_open()
        path = "/v1/query/profile/" + _query_path(query_id).rsplit("/", 1)[-1]
        target = transport or self._rest
        if target not in self._transports:
            raise ValueError("Unapproved Coordinator origin")
        svg = target.get_bytes(path, self.timeout, headers, "image/svg+xml")
        if not svg:
            raise ProtocolError("Coordinator returned an empty query profile SVG")
        return svg

    def query_profile_svg(self, query_id: str) -> bytes:
        """Bounded raw SVG from the authorized live profile endpoint; no rendering."""
        return self._query_profile_svg(query_id)

    def open_sql_session(self, properties: Mapping[str, str], lifetime_ms: int, *,
                         idempotency_key: str) -> SqlSessionRevision:
        """Open once for this exact key; retain the key after an uncertain response."""
        if type(lifetime_ms) is not int or not 1000 <= lifetime_ms <= 86_400_000:
            raise ValueError("Invalid SQL session lifetime")
        _, payload = self._request_json("POST", "/v1/sql-sessions",
            body={"properties": _sql_properties(properties), "lifetime_ms": lifetime_ms},
            headers={"Idempotency-Key": session_key(idempotency_key)})
        opened = SqlSessionRevision.from_wire(payload)
        if opened.revision != 0:
            raise ProtocolError("Open did not return revision zero")
        return opened

    def get_sql_session(self, session_id: str) -> SqlSessionRevision:
        """Read the active head without admitting a query."""
        return self._sql_session_receipt("/v1/sql-sessions/" + canonical_id(session_id), session_id)

    def get_sql_session_receipt(self, session_id: str, query_id: str) -> SqlSessionRevision:
        """Recover a specific accepted SET receipt, even on a terminal session."""
        path = "/v1/sql-sessions/" + canonical_id(session_id) + "/receipts/" + canonical_id(query_id)
        return self._sql_session_receipt(path, session_id)

    def _sql_session_receipt(self, path: str, session_id: str) -> SqlSessionRevision:
        _, payload = self._request_json("GET", path)
        receipt = SqlSessionRevision.from_wire(payload)
        if receipt.session_id != session_id:
            raise ProtocolError("SQL session receipt changed identity")
        return receipt

    def close_sql_session(self, session_id: str) -> None:
        """Close the durable SQL session, not this SDK connection or admitted queries."""
        self._request_json("DELETE", "/v1/sql-sessions/" + canonical_id(session_id), accepted=(204,))

    def media_ref(self, namespace: Sequence[str], table: str, column: str, *,
                  version: int, row_id: int) -> MediaRef | None:
        """Inspect a published Blob by stable row ID. SQL NULL returns None."""
        if isinstance(namespace, (str, bytes)) or len(namespace) != 2:
            raise ValueError("Expected a catalog and schema")
        catalog, schema = namespace
        for component in (schema, table, column):
            _identifier(component)
        if "." in schema or "." in table:
            raise ValueError("Blob table components cannot contain dots")
        return resolve_media(self, catalog, schema, table, column, version, row_id)

    def submit(self, sql: str, parameters: Sequence[object] = (), *,
               session_properties: Mapping[str, str] | None = None,
               idempotency_key: str | None = None,
               sql_session: SqlSessionSelection | None = None) -> Query:
        return self._submit(sql, parameters, session_properties=session_properties,
                            idempotency_key=idempotency_key, sql_session=sql_session)

    def _submit(self, sql: str, parameters: Sequence[object] = (), *,
                session_properties: Mapping[str, str] | None = None,
                idempotency_key: str | None = None, sql_session: SqlSessionSelection | None = None,
                deadline: float | None = None) -> Query:
        rendered = bind_parameters(sql, parameters)
        if sql_session is not None:
            if not isinstance(sql_session, SqlSessionSelection):
                raise ValueError("SQL session requires an exact selection")
            session_key(idempotency_key)
            if self._branch_routes:
                raise ValueError("Selected SQL sessions do not support legacy branch routes")
            # A selected session uses its durable defaults, not legacy connection defaults.
            properties = _sql_properties(_properties(session_properties))
        else:
            properties = self.session_properties
            properties.update(_properties(session_properties))
        request_id = str(uuid4())
        key = request_id if idempotency_key is None else idempotency_key
        if not isinstance(key, str) or not key or not key.isascii() or not key.isprintable() or any(c.isspace() for c in key):
            raise ValueError("Invalid idempotency key")
        body = {"query": rendered, "session_properties": properties}
        if sql_session is not None:
            body["sql_session"] = sql_session.to_wire()
        timeout = None
        if deadline is not None:
            timeout = deadline - monotonic()
            if timeout <= 0:
                raise TimeoutError("Query submission deadline exceeded")
        _, payload = self._request_json("POST", "/v1/query/submit", body=body, timeout=timeout,
            headers={"X-Pangrova-Request-Id": request_id, "Idempotency-Key": key})
        return self.resume_query(payload)

    def execute_update(self, sql: str, parameters: Sequence[object] = (), *,
                       session_properties: Mapping[str, str] | None = None,
                       idempotency_key: str | None = None, timeout: float | None = None,
                       sql_session: SqlSessionSelection | None = None) -> int | None:
        """Execute one resultless statement; return actual affected rows if supplied.

        The timeout budget covers submission and terminal observation. Abandonment
        cleanup may use a separate bounded request to cancel an admitted query.
        """
        deadline = monotonic() + (self.query_timeout if timeout is None else _positive(timeout, "timeout"))
        with self._submit(sql, parameters, session_properties=session_properties,
                          idempotency_key=idempotency_key, sql_session=sql_session, deadline=deadline) as query:
            return query._update_count_deadline(deadline)

    def resume_query(self, receipt: dict) -> Query:
        """Resume a saved acceptance receipt without resubmitting SQL."""
        self._require_open()
        return Query(self, receipt)

    def _resume_dataset_query(self, read_id: str, endpoint_wire: dict) -> Query:
        self._require_open()
        return _DatasetQuery(self, {"query_id": read_id, "state": "RUNNING",
            "result_disposition": "STREAM", "result_endpoint": endpoint_wire})

    def open_result(self, endpoint: ResultEndpoint, *, timeout: float | None = None) -> FlightBatchStream:
        """Open one authorized Flight ticket. EOF is transport-only, not query success."""
        self._require_open()
        stream = FlightBatchStream(endpoint, timeout=self.query_timeout if timeout is None else _positive(timeout, "timeout"),
            allow_insecure=self._allow_insecure, root_certificates=self._flight_ca,
            certificate_chain=self._flight_certificate, private_key=self._flight_key,
            on_close=self._forget_stream, max_message_bytes=self._max_flight_message_bytes,
            max_batch_bytes=self._max_batch_bytes, max_batch_rows=self._max_batch_rows)
        # PyArrow DoGet eagerly reads the schema before returning a reader.
        # The opening thread owns its native client until that bounded call
        # returns. A concurrent close must not destroy that native transport
        # in flight, or allow a late reader to escape the closed owner.
        with self._stream_lock:
            if not self._closed:
                self._streams.add(stream)
                return stream
        failure = PangrovaError("Client closed while opening Flight result")
        _close_preserving(stream.close, failure)
        raise failure

    def _metadata_deadline(self, timeout: float | None) -> float:
        self._require_open()
        return monotonic() + (self.query_timeout if timeout is None else _positive(timeout, "timeout"))

    def _metadata_cursor(self, sql: str, *, expected_columns: tuple[str, ...] | None = None,
                         expected_fields: tuple[tuple[str, str], ...] | None = None,
                         decode=lambda row: row, include=lambda row: True,
                         timeout: float | None = None, deadline: float | None = None,
                         require_drain: bool = False) -> CatalogMetadataCursor:
        # One monotonic observation budget covers submit, Flight reads, terminal
        # confirmation and, for sequential catalog traversal, physical drain.
        if deadline is None:
            deadline = self._metadata_deadline(timeout)

        def rows():
            query = self._submit(sql, deadline=deadline)
            try:
                stream = query._batches_deadline(deadline)
                if stream.schema is None:
                    raise ProtocolError("Metadata statement returned no result schema")
                names = tuple(stream.schema.names)
                if not names or not all(names):
                    raise ProtocolError("Metadata statement returned a result schema with missing column names")
                if len(set(names)) != len(names):
                    raise ProtocolError("Metadata statement returned duplicate column names")
                if expected_columns is not None:
                    import pyarrow as pa
                    if names != expected_columns or any(not pa.types.is_string(field.type) for field in stream.schema):
                        raise ProtocolError("Metadata statement returned an unexpected result schema")
                fixed_fields = None
                if expected_fields is not None:
                    import pyarrow as pa
                    fixed_fields = tuple((name, pa.type_for_alias(dtype)) for name, dtype in expected_fields)
                    if tuple((field.name, field.type) for field in stream.schema) != fixed_fields:
                        raise ProtocolError("Metadata statement returned an unexpected result schema")
                for batch in stream:
                    if tuple(batch.schema.names) != names or (fixed_fields is not None and
                            tuple((field.name, field.type) for field in batch.schema) != fixed_fields):
                        raise ProtocolError("Metadata batch changed the result schema")
                    for index in range(batch.num_rows):
                        remaining(deadline)
                        # Detach one row. Do not convert the whole batch into a
                        # Python list or retain any previously emitted rows.
                        row = {name: batch.column(i)[index].as_py() for i, name in enumerate(names)}
                        value = decode(row)
                        if include(value):
                            yield value
                if require_drain:
                    terminal = stream.terminal_status
                    if terminal is None:
                        raise ProtocolError("Metadata result has no terminal receipt")
                    if not terminal.drained:
                        _require_success(query._wait_deadline("DRAINED", deadline))
            except GeneratorExit:
                # Explicit closure must propagate uncertain cancellation rather
                # than hide it behind the generator's normal GeneratorExit.
                query.close()
                raise
            except BaseException as failure:
                _close_preserving(query.close, failure)
                raise
            else:
                query.close()

        return CatalogMetadataCursor(rows())

    def iter_catalogs(self, *, timeout: float | None = None) -> CatalogMetadataCursor[str]:
        return self._metadata_cursor("SHOW CATALOGS", expected_columns=("catalog_name",),
            decode=lambda row: text(row["catalog_name"], "catalog name"), timeout=timeout)

    def list_catalogs(self, *, limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                      timeout: float | None = None) -> list[str]:
        return sorted_unique(collect(self.iter_catalogs(timeout=timeout), limits))

    def iter_schemas(self, catalog: str, *, pattern: str | None = None,
                     timeout: float | None = None) -> CatalogMetadataCursor[str]:
        return self._metadata_cursor("SHOW SCHEMAS IN " + _identifier(catalog),
            expected_columns=("schema_name",), decode=lambda row: text(row["schema_name"], "schema name"),
            include=_metadata_pattern(pattern), timeout=timeout)

    def list_schemas(self, catalog: str, *, pattern: str | None = None,
                     limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                     timeout: float | None = None) -> list[str]:
        return sorted_unique(collect(self.iter_schemas(catalog, pattern=pattern, timeout=timeout), limits))

    def iter_tables(self, namespace: Sequence[str], *, schema_pattern: str | None = None,
                    table_pattern: str | None = None, max_schemas: int = MAX_SCHEMA_NAMES,
                    max_schema_bytes: int = MAX_SCHEMA_BYTES,
                    timeout: float | None = None) -> CatalogMetadataCursor[tuple[tuple[str, ...], str]]:
        if isinstance(namespace, (str, bytes)) or len(namespace) not in {1, 2}:
            raise ValueError("Namespace must contain a catalog and optional schema")
        names = tuple(namespace)
        _qualified_name(names)
        require_schema_bounds(max_schemas, max_schema_bytes)
        schema_filter = _metadata_pattern(schema_pattern)
        table_filter = _metadata_pattern(table_pattern)
        deadline = self._metadata_deadline(timeout)

        def tables():
            if len(names) == 2:
                schemas = (names[1],) if schema_filter(names[1]) else ()
            else:
                # The bounded manifest must completely drain before opening a
                # table query, including deployments with one execution slot.
                manifest = {}
                size = 0
                with self._metadata_cursor("SHOW SCHEMAS IN " + _identifier(names[0]),
                        expected_columns=("schema_name",), decode=lambda row: text(row["schema_name"], "schema name"),
                        include=schema_filter, deadline=deadline, require_drain=True) as scan:
                    for schema in scan:
                        if schema in manifest:
                            continue
                        size += len(schema.encode("utf-8"))
                        if len(manifest) >= max_schemas or size > max_schema_bytes:
                            raise PangrovaError("Catalog schema manifest limit exceeded; select an exact schema")
                        manifest[schema] = None
                schemas = tuple(manifest)
            for schema in schemas:
                parts = (names[0], schema)
                with self._metadata_cursor("SHOW TABLES IN " + _qualified_name(parts),
                        expected_columns=("table_name",),
                        decode=lambda row: (parts, text(row["table_name"], "table name")),
                        include=lambda row: table_filter(row[1]), deadline=deadline, require_drain=True) as scan:
                    yield from scan

        return CatalogMetadataCursor(tables())

    def list_tables(self, namespace: Sequence[str], *, schema_pattern: str | None = None,
                    table_pattern: str | None = None, max_schemas: int = MAX_SCHEMA_NAMES,
                    max_schema_bytes: int = MAX_SCHEMA_BYTES,
                    limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                    timeout: float | None = None) -> list[tuple[tuple[str, ...], str]]:
        cursor = self.iter_tables(namespace, schema_pattern=schema_pattern, table_pattern=table_pattern,
            max_schemas=max_schemas, max_schema_bytes=max_schema_bytes, timeout=timeout)
        return sorted_unique(collect(cursor, limits))

    def iter_columns(self, namespace: Sequence[str], table: str, *, pattern: str | None = None,
                     timeout: float | None = None) -> CatalogMetadataCursor[dict]:
        if isinstance(namespace, (str, bytes)) or len(namespace) != 2:
            raise ValueError("Table description requires catalog and schema")
        match = _metadata_pattern(pattern)

        def column(row):
            text(row["column_name"], "column name")
            text(row["data_type"], "column data type")
            return row

        return self._metadata_cursor("DESCRIBE TABLE " + _qualified_name((*namespace, table)),
            expected_columns=("column_name", "data_type"), decode=column,
            include=lambda row: match(row["column_name"]), timeout=timeout)

    def describe_table(self, namespace: Sequence[str], table: str, *,
                       limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                       timeout: float | None = None) -> list[dict]:
        return collect(self.iter_columns(namespace, table, timeout=timeout), limits)

    def iter_extended_columns(self, namespace: Sequence[str], table: str, *,
                              timeout: float | None = None) -> CatalogMetadataCursor[ExtendedColumnDescription]:
        if isinstance(namespace, (str, bytes)) or len(namespace) != 2:
            raise ValueError("Table description requires catalog and schema")

        def column(row):
            data_type = text(row["data_type"], "column data type")
            if row["file_storage"] not in (None, "MANAGED", "EXTERNAL"):
                raise ProtocolError("Invalid FILE storage declaration")
            storage = row["file_storage"]
            if storage is not None and data_type not in ("STRUCT", _FILE_ROW_DECLARATION):
                raise ProtocolError("FILE storage declaration requires the canonical FILE ROW or STRUCT column")
            write_default = row["write_default"]
            if write_default is not None and not isinstance(write_default, str):
                raise ProtocolError("Expected write default text")
            return ExtendedColumnDescription(column_name=text(row["column_name"], "column name"),
                data_type=data_type, file_storage=storage, write_default=write_default)

        return self._metadata_cursor("DESCRIBE TABLE " + _qualified_name((*namespace, table)) + " EXTENDED",
            expected_columns=("column_name", "data_type", "file_storage", "write_default"),
            decode=column, timeout=timeout)

    def describe_table_extended(self, namespace: Sequence[str], table: str, *,
                                limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                                timeout: float | None = None) -> list[ExtendedColumnDescription]:
        return collect(self.iter_extended_columns(namespace, table, timeout=timeout), limits)

    def list_columns(self, namespace: Sequence[str], table: str, *, pattern: str | None = None,
                     limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                     timeout: float | None = None) -> list[dict]:
        """Filter actual DESCRIBE columns; add no fabricated nullability or JDBC type."""
        return collect(self.iter_columns(namespace, table, pattern=pattern, timeout=timeout), limits)

    def iter_catalog_description(self, catalog: str, *, timeout: float | None = None) -> CatalogMetadataCursor[dict]:
        return self._metadata_cursor("DESCRIBE CATALOG " + _identifier(catalog), timeout=timeout)

    def describe_catalog(self, catalog: str, *, limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                         timeout: float | None = None) -> list[dict]:
        return collect(self.iter_catalog_description(catalog, timeout=timeout), limits)

    def _schema_metadata(self, command: str, namespace: Sequence[str],
                         timeout: float | None) -> CatalogMetadataCursor[dict]:
        if isinstance(namespace, (str, bytes)) or len(namespace) != 2:
            raise ValueError("Metadata requires catalog and schema")
        return self._metadata_cursor(command + _qualified_name(namespace), timeout=timeout)

    def _table_metadata(self, command: str, table: Sequence[str],
                        timeout: float | None, *, suffix: str = "",
                        expected_fields: tuple[tuple[str, str], ...] | None = None) -> CatalogMetadataCursor[dict]:
        if isinstance(table, (str, bytes)) or len(table) != 3:
            raise ValueError("Metadata requires catalog, schema, and object name")
        return self._metadata_cursor(command + _qualified_name(table) + suffix,
                                     expected_fields=expected_fields, timeout=timeout)

    def iter_views(self, namespace: Sequence[str], *, timeout: float | None = None) -> CatalogMetadataCursor[dict]:
        return self._schema_metadata("SHOW VIEWS FROM ", namespace, timeout)

    def list_views(self, namespace: Sequence[str], *, limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                   timeout: float | None = None) -> list[dict]:
        return collect(self.iter_views(namespace, timeout=timeout), limits)

    def iter_stages(self, namespace: Sequence[str], *, timeout: float | None = None) -> CatalogMetadataCursor[dict]:
        return self._schema_metadata("SHOW STAGES IN ", namespace, timeout)

    def list_stages(self, namespace: Sequence[str], *, limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                   timeout: float | None = None) -> list[dict]:
        return collect(self.iter_stages(namespace, timeout=timeout), limits)

    def iter_volumes(self, namespace: Sequence[str], *, timeout: float | None = None) -> CatalogMetadataCursor[dict]:
        return self._schema_metadata("SHOW VOLUMES FROM ", namespace, timeout)

    def list_volumes(self, namespace: Sequence[str], *, limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                   timeout: float | None = None) -> list[dict]:
        return collect(self.iter_volumes(namespace, timeout=timeout), limits)

    def iter_stage_description(self, stage: Sequence[str], *, timeout: float | None = None) -> CatalogMetadataCursor[dict]:
        return self._table_metadata("DESCRIBE STAGE ", stage, timeout)

    def describe_stage(self, stage: Sequence[str], *, limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                   timeout: float | None = None) -> list[dict]:
        return collect(self.iter_stage_description(stage, timeout=timeout), limits)

    def iter_volume_description(self, volume: Sequence[str], *, timeout: float | None = None) -> CatalogMetadataCursor[dict]:
        return self._table_metadata("DESCRIBE VOLUME ", volume, timeout)

    def describe_volume(self, volume: Sequence[str], *, limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                   timeout: float | None = None) -> list[dict]:
        return collect(self.iter_volume_description(volume, timeout=timeout), limits)

    def iter_snapshots(self, table: Sequence[str], *, timeout: float | None = None) -> CatalogMetadataCursor[dict]:
        return self._table_metadata("SHOW SNAPSHOTS FROM ", table, timeout)

    def list_snapshots(self, table: Sequence[str], *, limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                   timeout: float | None = None) -> list[dict]:
        return collect(self.iter_snapshots(table, timeout=timeout), limits)

    def iter_data_files(self, table: Sequence[str], *, timeout: float | None = None) -> CatalogMetadataCursor[dict]:
        return self._table_metadata("SHOW FILES FROM ", table, timeout)

    def list_data_files(self, table: Sequence[str], *, limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                   timeout: float | None = None) -> list[dict]:
        return collect(self.iter_data_files(table, timeout=timeout), limits)

    def iter_manifests(self, table: Sequence[str], *, timeout: float | None = None) -> CatalogMetadataCursor[dict]:
        return self._table_metadata("SHOW MANIFESTS FROM ", table, timeout)

    def list_manifests(self, table: Sequence[str], *, limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                   timeout: float | None = None) -> list[dict]:
        return collect(self.iter_manifests(table, timeout=timeout), limits)

    def iter_partitions(self, table: Sequence[str], *, timeout: float | None = None) -> CatalogMetadataCursor[dict]:
        return self._table_metadata("SHOW PARTITIONS FROM ", table, timeout)

    def list_partitions(self, table: Sequence[str], *, limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                   timeout: float | None = None) -> list[dict]:
        return collect(self.iter_partitions(table, timeout=timeout), limits)

    def iter_table_controls(self, namespace: Sequence[str], *, timeout: float | None = None) -> CatalogMetadataCursor[dict]:
        return self._schema_metadata("SHOW TABLE CONTROLS FROM ", namespace, timeout)

    def list_table_controls(self, namespace: Sequence[str], *, limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                   timeout: float | None = None) -> list[dict]:
        return collect(self.iter_table_controls(namespace, timeout=timeout), limits)

    def iter_indexes(self, table: Sequence[str], *, timeout: float | None = None) -> CatalogMetadataCursor[dict]:
        return self._table_metadata("SHOW INDEXES FROM ", table, timeout, expected_fields=INDEX_DESCRIPTOR_FIELDS)

    def list_indexes(self, table: Sequence[str], *, limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                   timeout: float | None = None) -> list[dict]:
        return collect(self.iter_indexes(table, timeout=timeout), limits)

    def iter_indexes_with_status(self, table: Sequence[str], *,
                                 timeout: float | None = None) -> CatalogMetadataCursor[IndexStatus]:
        """Stream index publication and coverage status, retaining restricted measurements as SQL nulls."""
        return self._table_metadata("SHOW INDEXES FROM ", table, timeout, suffix=" WITH STATUS",
                                    expected_fields=INDEX_STATUS_FIELDS)

    def list_indexes_with_status(self, table: Sequence[str], *,
                                 limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                                 timeout: float | None = None) -> list[IndexStatus]:
        return collect(self.iter_indexes_with_status(table, timeout=timeout), limits)

    def iter_storage_profiles(self, *, timeout: float | None = None) -> CatalogMetadataCursor[StorageProfileDescription]:
        """Stream the existing read-only listing of visible storage profile metadata."""
        return self._metadata_cursor("SHOW STORAGE PROFILES", expected_fields=STORAGE_PROFILE_FIELDS, timeout=timeout)

    def list_storage_profiles(self, *, limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                              timeout: float | None = None) -> list[StorageProfileDescription]:
        return collect(self.iter_storage_profiles(timeout=timeout), limits)

    def iter_semantic_views(self, namespace: Sequence[str] | None = None, *,
                            timeout: float | None = None) -> CatalogMetadataCursor[SemanticViewStatus]:
        """Read visible Semantic View versions and publication status through the existing SQL listing."""
        sql = "SHOW SEMANTIC VIEWS"
        if namespace is not None:
            if isinstance(namespace, (str, bytes)) or len(namespace) not in (1, 2):
                raise ValueError("Semantic View metadata requires schema or catalog and schema")
            sql += " FROM " + _qualified_name(namespace)
        return self._metadata_cursor(sql, expected_fields=SEMANTIC_VIEW_FIELDS, timeout=timeout)

    def list_semantic_views(self, namespace: Sequence[str] | None = None, *,
                            limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                            timeout: float | None = None) -> list[SemanticViewStatus]:
        return collect(self.iter_semantic_views(namespace, timeout=timeout), limits)

    def iter_embedding_models(self, *, timeout: float | None = None) -> CatalogMetadataCursor[EmbeddingModelDescription]:
        """Read the existing visible embedding model listing, with its exact public columns."""
        return self._metadata_cursor("SHOW EMBEDDING MODELS", expected_fields=EMBEDDING_MODEL_FIELDS, timeout=timeout)

    def list_embedding_models(self, *, limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                              timeout: float | None = None) -> list[EmbeddingModelDescription]:
        return collect(self.iter_embedding_models(timeout=timeout), limits)

    def iter_materializations(self, *, timeout: float | None = None) -> CatalogMetadataCursor[MaterializationStatus]:
        """Stream the tenant-visible read-only status of materializations, including unpublished objects."""
        return self._metadata_cursor("SHOW MATERIALIZATIONS", expected_fields=MATERIALIZATION_STATUS_FIELDS,
                                     timeout=timeout)

    def list_materializations(self, *, limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                              timeout: float | None = None) -> list[MaterializationStatus]:
        return collect(self.iter_materializations(timeout=timeout), limits)

    def iter_branches(self, table: Sequence[str], *, timeout: float | None = None) -> CatalogMetadataCursor[dict]:
        return self._table_metadata("SHOW BRANCHES ON ", table, timeout)

    def list_branches(self, table: Sequence[str], *, limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                   timeout: float | None = None) -> list[dict]:
        return collect(self.iter_branches(table, timeout=timeout), limits)

    def iter_tags(self, table: Sequence[str], *, timeout: float | None = None) -> CatalogMetadataCursor[dict]:
        return self._table_metadata("SHOW TAGS ON ", table, timeout)

    def list_tags(self, table: Sequence[str], *, limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                   timeout: float | None = None) -> list[dict]:
        return collect(self.iter_tags(table, timeout=timeout), limits)

    def iter_streams(self, *, timeout: float | None = None) -> CatalogMetadataCursor[dict]:
        return self._metadata_cursor("SHOW STREAMS", timeout=timeout)

    def list_streams(self, *, limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                     timeout: float | None = None) -> list[dict]:
        return collect(self.iter_streams(timeout=timeout), limits)

    def iter_stream_description(self, name: str, *, timeout: float | None = None) -> CatalogMetadataCursor[dict]:
        return self._metadata_cursor("DESCRIBE STREAM " + _identifier(name), timeout=timeout)

    def describe_stream(self, name: str, *, limits: CatalogCollectionLimits = DEFAULT_COLLECTION_LIMITS,
                        timeout: float | None = None) -> list[dict]:
        return collect(self.iter_stream_description(name, timeout=timeout), limits)


class Query:
    """A single query identity bound to its original acceptance and control ingress."""

    def __init__(self, client: Client, receipt: dict):
        self._client = client
        self._transport = client._rest
        self._receipt = QueryStatus.from_wire(receipt, receipt=True)
        self._receipt_json = copy.deepcopy(receipt)
        owner = receipt.get("owner_endpoint")
        self._owner = None if owner is None else QueryOwner.from_wire(owner)
        self._version: int | None = None
        self._recovered: QueryStatus | None = None
        self._observer = str(uuid4())
        self._opened = False
        self._terminal_observed = self._receipt.terminal
        self._cancel_requested = False
        self._branch_applied = False
        self._batch_stream: QueryBatchStream | None = None
        self._closed = False
        self._stream_cleanup_failed = False

    def __enter__(self) -> Query:
        if self._closed:
            raise PangrovaError("Query handle is closed")
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        _close_preserving(self.close, exc)

    def close(self) -> None:
        """Close this managed handle and request cancel if not terminal.

        Closing a Client alone does not implicitly cancel detached submitted
        queries. A managed Query context opts into abandonment cleanup. If
        cancellation was not confirmed, an explicit later close can try that
        same logical cancellation again while the owning Client is open. It
        never resubmits SQL or establishes physical drain.
        """
        primary = None
        if not self._closed:
            self._closed = True
            try:
                if self._batch_stream is not None:
                    self._batch_stream.close()
            except BaseException as failure:
                self._stream_cleanup_failed = True
                primary = failure
        elif self._stream_cleanup_failed:
            # A locally closed stream cannot prove that its earlier failed
            # native cleanup succeeded. Preserve that distinction if the
            # caller explicitly reconciles the outstanding cancellation.
            primary = PangrovaError("Previous result stream cleanup failed; physical release is unconfirmed")
        if not self._terminal_observed and not self._cancel_requested:
            def cancel_abandoned():
                if self.cancel() == "NOT_FOUND":
                    raise PangrovaError("Abandoned query cancellation was not confirmed; reconcile its receipt")
            _close_preserving(cancel_abandoned, primary)
        if primary is not None:
            raise primary

    def _observe(self, status: QueryStatus) -> None:
        self._terminal_observed |= status.terminal
        if status.branch_selection is not None and not self._branch_applied:
            self._client._apply_branch(status.branch_selection)
            self._branch_applied = True

    @property
    def query_id(self) -> str:
        return self._receipt.query_id

    @property
    def receipt(self) -> dict:
        """Copy the original receipt for durable application storage; contains sensitive tickets."""
        return copy.deepcopy(self._receipt_json)

    def _route_headers(self, *, recovery: bool = False, transport: RestTransport | None = None) -> dict[str, str]:
        if self._owner is None or self._owner.route_ticket is None:
            if recovery:
                raise ProtocolError("Receipt recovery requires a signed route ticket")
            return {}
        # Never send credentials to a new origin supplied by a receipt. Use
        # the signed route ticket on the configured ingress when necessary.
        target = transport or self._transport
        owner_origin = target.origin.split("://", 1)[0] + "://" + authority(self._owner.host, self._owner.port)
        if not recovery and owner_origin == target.origin:
            return {}
        return {"X-Pangrova-Query-Route": self._owner.route_ticket}

    def _owner_get(self, path: str, *, recovery: bool = False, observer: bool = False,
                   timeout: float | None = None) -> tuple[dict, RestTransport]:
        """One read-only observation with optional signed, approved failover."""
        total = self._client.timeout if timeout is None else _positive(timeout, "timeout")
        deadline = monotonic() + total
        signed = self._owner is not None and self._owner.route_ticket is not None
        choices = [self._transport]
        if signed:
            choices.extend(t for t in self._client._transports if t is not self._transport)
        first_failure = None
        for candidate in choices:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError(f"Query {self.query_id} status deadline exceeded") from first_failure
            headers = self._route_headers(recovery=recovery, transport=candidate)
            if observer:
                headers["X-Pangrova-Query-Observer"] = self._observer
            try:
                _, payload = self._client._request_json_at(candidate, "GET", path, headers=headers, timeout=remaining)
                return payload, candidate
            except ConnectionError as failure:
                if not signed or not _safe_read_failover(failure):
                    raise
                if first_failure is None:
                    first_failure = failure
            except RequestError as failure:
                # A reachable trusted ingress may report that the original
                # owner is unavailable. Preserve it for exact receipt recovery.
                if failure.code == "QUERY_OWNER_UNAVAILABLE":
                    self._transport = candidate
                raise
        assert first_failure is not None
        raise first_failure

    @property
    def _path(self) -> str:
        return _query_path(self.query_id)

    def _read_status(self, target: str | None, wait_ms: int, timeout: float | None) -> QueryStatus:
        if self._recovered is not None:
            return self._recovered
        options = {"afterVersion": self._version or 0, "waitMs": wait_ms}
        if target is not None:
            options["until"] = target
        payload, candidate = self._owner_get(self._path + "/state?" + urlencode(options), observer=True, timeout=timeout)
        status = QueryStatus.from_wire(payload)
        if status.query_id != self.query_id or (self._version is not None and status.version < self._version):
            raise ProtocolError("Query status identity or version changed")
        self._transport = candidate
        self._version = status.version
        self._observe(status)
        return status

    def status(self) -> QueryStatus:
        """Read the owner's current status without waiting."""
        return self._read_status(None, 0, None)

    def recover(self, *, timeout: float | None = None) -> QueryStatus:
        """Read the durable terminal receipt, not the original result stream."""
        if self._recovered is not None:
            return self._recovered
        payload, candidate = self._owner_get(self._path + "/receipt-recovery", recovery=True, timeout=timeout)
        status = QueryStatus.from_wire(payload, recovered=True)
        if status.query_id != self.query_id:
            raise ProtocolError("Recovered query identity changed")
        self._transport = candidate
        self._recovered = status
        self._observe(status)
        return status

    def wait(self, target: str = "TERMINAL", *, timeout: float | None = None) -> QueryStatus:
        """Wait for a milestone, or observe one bounded NEXT_VERSION window.

        With no previous live status, NEXT_VERSION establishes the version
        baseline. Otherwise it may return the same snapshot when the server's
        observation window expires. Compare versions; terminal does not mean
        physically drained.
        """
        deadline = monotonic() + (self._client.query_timeout if timeout is None else _positive(timeout, "timeout"))
        return self._wait_deadline(target, deadline)

    def _wait_deadline(self, target: str, deadline: float) -> QueryStatus:
        if target not in {"NEXT_VERSION", "RESULT_OR_TERMINAL", "TERMINAL", "DRAINED"}:
            raise ValueError("Unknown query wait target")
        recovering = False
        while True:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError(f"Query {self.query_id} status deadline exceeded")
            try:
                # Match the server and shared Java client: establish a baseline
                # immediately, then suspend on that version for at most 5s.
                # Keep half the HTTP/overall budget for transport overhead.
                wait_ms = (0 if target == "NEXT_VERSION" and self._version is None
                           else min(5000, max(0, int(min(remaining, self._client.timeout) * 500))))
                status = (self.recover(timeout=remaining) if recovering
                          else self._read_status(target, wait_ms, remaining))
            except RequestError as exc:
                if not recovering and exc.code == "QUERY_OWNER_UNAVAILABLE" and self._owner is not None and self._owner.route_ticket:
                    recovering = True
                    deadline = min(deadline, monotonic() + 60.0)
                    continue
                if recovering and exc.code == "QUERY_RECOVERY_PENDING":
                    sleep(min(1.0, max(0.0, deadline - monotonic())))
                    continue
                raise
            if monotonic() >= deadline:
                raise TimeoutError(f"Query {self.query_id} status deadline exceeded")
            if target == "NEXT_VERSION":
                # The owner returns its current snapshot even when its bounded
                # observation timed out. Do not spin or fabricate new versions.
                return status
            if target == "DRAINED":
                if status.drained:
                    if not status.terminal:
                        raise ProtocolError("Nonterminal query claimed physical drain")
                    return status
            elif status.terminal or (target == "RESULT_OR_TERMINAL" and status.disposition == "STREAM"):
                return status
            # A timed observation may return the unchanged snapshot.
            if status.terminal and self._recovered is not None:
                raise ProtocolError("Recovered receipt has no physical drain evidence")
            sleep(min(0.05, max(0.0, deadline - monotonic())))

    def cancel(self) -> str:
        """Request logical query cancellation; does not establish physical drain."""
        if self._recovered is not None:
            return "ALREADY_TERMINAL"
        signed = self._owner is not None and self._owner.route_ticket is not None
        try:
            status, payload = self._client._request_json_at(self._transport, "POST", self._path + "/cancel",
                headers=self._route_headers(), accepted=(200, 202, 404))
        except RequestError as exc:
            if signed and exc.code == "QUERY_OWNER_UNAVAILABLE":
                try:
                    self.recover()
                    return "ALREADY_TERMINAL"
                except RequestError as recovery:
                    if recovery.status != 404:
                        raise
            raise
        expected = _cancel_outcome(self.query_id, status, payload)
        if expected == "ALREADY_TERMINAL":
            self._terminal_observed = True
        elif expected == "CANCEL_ACCEPTED":
            self._cancel_requested = True
        if expected == "NOT_FOUND" and signed:
            try:
                self.recover()
                return "ALREADY_TERMINAL"
            except RequestError as recovery:
                if recovery.status != 404:
                    raise
        return expected

    def profile(self, *, history: bool = False) -> dict:
        return self._client._query_profile(self.query_id, self._route_headers(), history=history,
                                           transport=self._transport)

    def profile_svg(self) -> bytes:
        return self._client._query_profile_svg(self.query_id, self._route_headers(), self._transport)

    def update_count(self, *, timeout: float | None = None) -> int | None:
        """Require resultless terminal success; no reported count means unknown."""
        deadline = monotonic() + (self._client.query_timeout if timeout is None else _positive(timeout, "timeout"))
        return self._update_count_deadline(deadline)

    def _update_count_deadline(self, deadline: float) -> int | None:
        ready = self._wait_deadline("RESULT_OR_TERMINAL", deadline)
        _require_success(ready)
        if ready.disposition != "NONE":
            raise PangrovaError("Statement returns a result set; use batches()")
        terminal = ready if ready.terminal else self._wait_deadline("TERMINAL", deadline)
        _require_success(terminal)
        if terminal.disposition != "NONE":
            raise ProtocolError("Resultless statement changed disposition")
        if terminal.stats is None:
            return None
        # rows_returned counts what a result stream delivered and says nothing about a resultless DML;
        # only the commit's affected count answers how many rows the statement changed. A rewrite-shaped
        # commit publishes rows without proving that number, so it is reported as unknown rather than
        # guessed from the rows the write happened to touch.
        count = terminal.stats.get("affected_rows")
        if count is None:
            return None
        count = integer(count, "affected row count")
        if count < 0:
            raise ProtocolError("Invalid affected row count")
        return count

    def task_attempts(self, *, history: bool = False) -> list[dict]:
        return [object_value(x, "task attempt") for x in _array(self.profile(history=history), "attempts")]

    def batches(self, *, timeout: float | None = None) -> QueryBatchStream:
        """Open a query's one-shot result; exhaust it to establish terminal success."""
        deadline = monotonic() + (self._client.query_timeout if timeout is None else _positive(timeout, "timeout"))
        return self._batches_deadline(deadline)

    def export_arrow_ipc(self, output: BinaryIO, *, timeout: float | None = None) -> int:
        """Consume this one-shot result into a caller-owned Arrow IPC draft.

        Returns observed rows only after Flight EOF, terminal FINISHED and
        closure of the IPC writer. An empty result set retains its schema;
        a resultless successful statement writes nothing and returns zero.
        The caller publishes or discards the still-open output. On failure
        release the entered result and request the original logical query
        cancellation when necessary; physical drain remains independent.
        """
        require_ipc_output(output)
        if self._closed or self._opened:
            raise PangrovaError("Query handle is closed or its result has already been opened")
        deadline = monotonic() + (self._client.query_timeout if timeout is None else _positive(timeout, "timeout"))
        try:
            with self._batches_deadline(deadline) as stream:
                rows = 0 if stream.schema is None else write_ipc_batches(output, stream, stream.schema)
                terminal = stream.terminal_status
                if terminal is None or terminal.state != "FINISHED":
                    raise ProtocolError("Arrow IPC export lacks confirmed query completion")
            if monotonic() >= deadline:
                raise TimeoutError(f"Query {self.query_id} export deadline exceeded")
            return rows
        except BaseException as failure:
            _close_preserving(self.close, failure)
            raise

    def _batches_deadline(self, deadline: float) -> QueryBatchStream:
        if self._closed:
            raise PangrovaError("Query handle is closed")
        if self._opened:
            raise PangrovaError("Query result has already been opened")
        # Acceptance is ordinarily PENDING; wait for stream readability before
        # waiting for completion, because bounded Worker output needs a reader.
        # Always consult the current owner/recovered outcome, even if the
        # original acceptance advertised a stream. Saved receipts and a prior
        # recovery may refer to an endpoint whose execution already retired.
        status = self._wait_deadline("RESULT_OR_TERMINAL", deadline)
        _require_success(status)
        if status.disposition == "UNAVAILABLE":
            raise PangrovaError("Recovered query result stream is unavailable")
        self._opened = True
        if status.disposition == "NONE":
            # RESULT_OR_TERMINAL returns a resultless query only once it is terminal.
            self._batch_stream = QueryBatchStream(self, None, deadline, status)
            return self._batch_stream
        if status.endpoint is None:
            raise ProtocolError("Readable query result has no endpoint")
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError(f"Query {self.query_id} result deadline exceeded")
        stream = self._client.open_result(status.endpoint, timeout=remaining)
        self._batch_stream = QueryBatchStream(self, stream, deadline, None)
        return self._batch_stream


class _DatasetQuery(Query):
    """Observe the original Dataset read without accepting SQL session changes."""

    def _observe(self, status: QueryStatus) -> None:
        if status.branch_selection is not None:
            raise ProtocolError("Dataset read status cannot select a SQL branch")
        super()._observe(status)


def _require_success(status: QueryStatus) -> None:
    if status.state in {"FAILED", "CANCELLED"}:
        raise QueryError(status.query_id, status.state, status.error)


class QueryBatchStream:
    """Arrow batch iterator that confirms FINISHED after reading actual EOF."""

    def __init__(self, query: Query, stream: FlightBatchStream | None,
                 deadline: float, terminal: QueryStatus | None, *,
                 dataset_endpoint: ResultEndpoint | None = None):
        self._query = query
        self._stream = stream
        self._deadline = deadline
        self._terminal = terminal
        self._dataset_endpoint = dataset_endpoint
        self._closed = False
        self.schema = stream.schema if stream is not None else None

    @property
    def terminal_status(self) -> QueryStatus | None:
        """Present only after successful terminal confirmation, including on empty DDL."""
        return self._terminal

    def __enter__(self) -> QueryBatchStream:
        if self._closed and self._terminal is None:
            raise PangrovaError("Query result is closed")
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        _close_preserving(self.close, exc)

    def __iter__(self) -> QueryBatchStream:
        return self

    def __next__(self) -> RecordBatch:
        if self._terminal is not None:
            raise StopIteration
        if self._closed:
            raise PangrovaError("Query result is closed")
        try:
            if monotonic() >= self._deadline:
                raise TimeoutError(f"Query {self._query.query_id} result deadline exceeded")
            batch = next(self._stream)
            if monotonic() >= self._deadline:
                raise TimeoutError(f"Query {self._query.query_id} result deadline exceeded")
        except StopIteration:
            self._closed = True
            terminal = self._query._wait_deadline("TERMINAL", self._deadline)
            _require_success(terminal)
            if self._dataset_endpoint is not None and terminal.endpoint != self._dataset_endpoint:
                raise ProtocolError("Dataset read completion differs from its admitted Flight result")
            self._terminal = terminal
            raise
        except BaseException as primary:
            _close_preserving(self.close, primary)
            raise
        return batch

    def _require_drained(self) -> QueryStatus:
        """Observe physical retirement of the same already-consumed query."""
        terminal = self._terminal
        if terminal is None:
            raise ProtocolError("Result has no original terminal receipt")
        if not terminal.drained:
            observed = self._query._wait_deadline("DRAINED", self._deadline)
            _require_success(observed)
            if observed.disposition != terminal.disposition or observed.endpoint != terminal.endpoint:
                raise ProtocolError("Original result drain differs from its admitted terminal receipt")
            self._terminal = observed
            return observed
        return terminal

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            if self._stream is not None:
                self._stream.close()
