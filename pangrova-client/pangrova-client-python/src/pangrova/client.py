"""Coordinator SDK with explicit query and Flight result ownership."""

from __future__ import annotations

import copy
import math
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING
from time import monotonic, sleep
from uuid import uuid4
from urllib.parse import quote, urlencode

from ._flight import FlightBatchStream
from ._http import RestTransport
from ._sql import bind_parameters
from .errors import PangrovaError, ProtocolError, RequestError, QueryError, _close_preserving
from .models import QueryOwner, QueryStatus, ResultEndpoint, authority, integer, object_value, text

if TYPE_CHECKING:
    from pyarrow import RecordBatch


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
                 max_flight_message_bytes: int = 64 * 1024 * 1024,
                 max_batch_bytes: int = 64 * 1024 * 1024,
                 max_batch_rows: int = 65_536):
        self.timeout = _positive(timeout, "timeout")
        self.query_timeout = _positive(query_timeout, "query_timeout")
        if type(max_response_bytes) is not int or max_response_bytes <= 0:
            raise ValueError("max_response_bytes must be a positive integer")
        for name, value in (("max_flight_message_bytes", max_flight_message_bytes),
                            ("max_batch_bytes", max_batch_bytes), ("max_batch_rows", max_batch_rows)):
            if type(value) is not int or not 0 < value <= 2_147_483_647:
                raise ValueError(f"{name} must be a positive signed 32-bit integer")
        self._max_flight_message_bytes = max_flight_message_bytes
        self._max_batch_bytes = max_batch_bytes
        self._max_batch_rows = max_batch_rows
        if (flight_certificate_file is None) != (flight_key_file is None):
            raise ValueError("Flight mutual TLS requires both certificate and private key")
        self._rest = RestTransport(coordinator_url, token, username, password,
                                   ca_file, allow_insecure, max_response_bytes)
        self._allow_insecure = allow_insecure
        self._flight_ca = Path(flight_ca_file).read_bytes() if flight_ca_file else None
        self._flight_certificate = Path(flight_certificate_file).read_bytes() if flight_certificate_file else None
        self._flight_key = Path(flight_key_file).read_bytes() if flight_key_file else None
        self._streams: set[FlightBatchStream] = set()
        self._closed = False

    def __enter__(self) -> Client:
        self._require_open()
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        _close_preserving(self.close, exc)

    def _require_open(self) -> None:
        if self._closed:
            raise PangrovaError("Client is closed")

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        failures = []
        for stream in tuple(self._streams):
            try:
                stream.close()
            except Exception as exc:
                failures.append(exc)
        if failures:
            raise PangrovaError("One or more Flight streams could not be closed") from failures[0]

    def _request_json(self, method: str, path: str, *, body: dict | None = None,
                      headers: dict[str, str] | None = None,
                      timeout: float | None = None,
                      accepted: tuple[int, ...] = (200,)) -> tuple[int, dict]:
        self._require_open()
        if not path.startswith("/v1/"):
            raise ValueError("REST request must target the Coordinator API")
        effective = self.timeout if timeout is None else min(self.timeout, _positive(timeout, "timeout"))
        return self._rest.request(method, path, body, effective, headers, accepted)

    def server_info(self) -> dict:
        """Check the service's advertised REST API compatibility."""
        _, payload = self._request_json("GET", "/v1/server/info")
        current = integer(payload.get("api_version"), "current API version")
        minimum = integer(payload.get("min_api_version"), "minimum API version")
        if not 1 <= minimum <= 2 <= current:
            raise ProtocolError("Coordinator does not support REST API version 2")
        return payload

    def submit(self, sql: str, parameters: Sequence[object] = (), *,
               session_properties: Mapping[str, str] | None = None,
               idempotency_key: str | None = None) -> Query:
        rendered = bind_parameters(sql, parameters)
        properties = dict(session_properties or {})
        if any(type(k) is not str or type(v) is not str for k, v in properties.items()):
            raise TypeError("Session properties must map text keys to text values")
        request_id = str(uuid4())
        key = request_id if idempotency_key is None else idempotency_key
        if not isinstance(key, str) or not key or not key.isascii() or not key.isprintable() or any(c.isspace() for c in key):
            raise ValueError("Invalid idempotency key")
        _, payload = self._request_json("POST", "/v1/query/submit",
            body={"query": rendered, "session_properties": properties},
            headers={"X-Pangrova-Request-Id": request_id, "Idempotency-Key": key})
        return self.resume_query(payload)

    def resume_query(self, receipt: dict) -> Query:
        """Resume a saved acceptance receipt without resubmitting SQL."""
        self._require_open()
        return Query(self, receipt)

    def open_result(self, endpoint: ResultEndpoint, *, timeout: float | None = None) -> FlightBatchStream:
        """Open one authorized Flight ticket. EOF is transport-only, not query success."""
        self._require_open()
        stream = FlightBatchStream(endpoint, timeout=self.query_timeout if timeout is None else _positive(timeout, "timeout"),
            allow_insecure=self._allow_insecure, root_certificates=self._flight_ca,
            certificate_chain=self._flight_certificate, private_key=self._flight_key,
            on_close=self._streams.discard, max_message_bytes=self._max_flight_message_bytes,
            max_batch_bytes=self._max_batch_bytes, max_batch_rows=self._max_batch_rows)
        self._streams.add(stream)
        return stream

    def _metadata_rows(self, sql: str) -> list[dict]:
        # Native SQL SHOW/DESCRIBE returns the connector metadata under the
        # submitting identity, unlike the simplified open-table REST catalog.
        with self.submit(sql).batches() as stream:
            return [row for batch in stream for row in batch.to_pylist()]

    def list_catalogs(self) -> list[str]:
        return sorted({text(row.get("catalog_name"), "catalog name")
                       for row in self._metadata_rows("SHOW CATALOGS")})

    def list_schemas(self, catalog: str) -> list[str]:
        return sorted({text(row.get("schema_name"), "schema name")
                       for row in self._metadata_rows("SHOW SCHEMAS IN " + _identifier(catalog))})

    def list_tables(self, namespace: Sequence[str]) -> list[tuple[tuple[str, ...], str]]:
        if isinstance(namespace, (str, bytes)) or len(namespace) not in {1, 2}:
            raise ValueError("Namespace must contain a catalog and optional schema")
        _qualified_name(namespace)
        schemas = [namespace[1]] if len(namespace) == 2 else self.list_schemas(namespace[0])
        result = []
        for schema in schemas:
            parts = (namespace[0], schema)
            rows = self._metadata_rows("SHOW TABLES IN " + _qualified_name(parts))
            result.extend((parts, text(row.get("table_name"), "table name")) for row in rows)
        return result

    def describe_table(self, namespace: Sequence[str], table: str) -> list[dict]:
        if isinstance(namespace, (str, bytes)) or len(namespace) != 2:
            raise ValueError("Table description requires catalog and schema")
        rows = self._metadata_rows("DESCRIBE TABLE " + _qualified_name((*namespace, table)))
        for row in rows:
            text(row.get("column_name"), "column name")
            text(row.get("data_type"), "column data type")
        return rows


class Query:
    """A single query identity bound to its original acceptance and control ingress."""

    def __init__(self, client: Client, receipt: dict):
        self._client = client
        self._receipt = QueryStatus.from_wire(receipt, receipt=True)
        self._receipt_json = copy.deepcopy(receipt)
        owner = receipt.get("owner_endpoint")
        self._owner = None if owner is None else QueryOwner.from_wire(owner)
        self._version: int | None = None
        self._recovered: QueryStatus | None = None
        self._observer = str(uuid4())
        self._opened = False

    @property
    def query_id(self) -> str:
        return self._receipt.query_id

    @property
    def receipt(self) -> dict:
        """Copy the original receipt for durable application storage; contains sensitive tickets."""
        return copy.deepcopy(self._receipt_json)

    def _route_headers(self, *, recovery: bool = False) -> dict[str, str]:
        if self._owner is None or self._owner.route_ticket is None:
            if recovery:
                raise ProtocolError("Receipt recovery requires a signed route ticket")
            return {}
        # Never send credentials to a new origin supplied by a receipt. Use
        # the signed route ticket on the configured ingress when necessary.
        owner_origin = self._client._rest.origin.split("://", 1)[0] + "://" + authority(self._owner.host, self._owner.port)
        if not recovery and owner_origin == self._client._rest.origin:
            return {}
        return {"X-Pangrova-Query-Route": self._owner.route_ticket}

    @property
    def _path(self) -> str:
        return "/v1/query/" + quote(self.query_id, safe="")

    def _read_status(self, target: str | None, wait_ms: int, timeout: float | None) -> QueryStatus:
        if self._recovered is not None:
            return self._recovered
        options = {"afterVersion": self._version or 0, "waitMs": wait_ms}
        if target is not None:
            options["until"] = target
        headers = self._route_headers()
        headers["X-Pangrova-Query-Observer"] = self._observer
        _, payload = self._client._request_json("GET", self._path + "/state?" + urlencode(options),
            headers=headers, timeout=timeout)
        status = QueryStatus.from_wire(payload)
        if status.query_id != self.query_id or (self._version is not None and status.version < self._version):
            raise ProtocolError("Query status identity or version changed")
        self._version = status.version
        return status

    def status(self) -> QueryStatus:
        """Read the owner's current status without waiting."""
        return self._read_status(None, 0, None)

    def recover(self, *, timeout: float | None = None) -> QueryStatus:
        """Read the durable terminal receipt, not the original result stream."""
        if self._recovered is not None:
            return self._recovered
        _, payload = self._client._request_json("GET", self._path + "/receipt-recovery",
            headers=self._route_headers(recovery=True), timeout=timeout)
        status = QueryStatus.from_wire(payload, recovered=True)
        if status.query_id != self.query_id:
            raise ProtocolError("Recovered query identity changed")
        self._recovered = status
        return status

    def wait(self, target: str = "TERMINAL", *, timeout: float | None = None) -> QueryStatus:
        deadline = monotonic() + (self._client.query_timeout if timeout is None else _positive(timeout, "timeout"))
        return self._wait_deadline(target, deadline)

    def _wait_deadline(self, target: str, deadline: float) -> QueryStatus:
        if target not in {"RESULT_OR_TERMINAL", "TERMINAL", "DRAINED"}:
            raise ValueError("Unknown query wait target")
        recovering = False
        while True:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError(f"Query {self.query_id} status deadline exceeded")
            try:
                status = self.recover(timeout=remaining) if recovering else self._read_status(target,
                    min(5000, max(0, int(min(remaining, self._client.timeout) * 500))), remaining)
            except RequestError as exc:
                if not recovering and exc.code == "QUERY_OWNER_UNAVAILABLE" and self._owner is not None and self._owner.route_ticket:
                    recovering = True
                    continue
                if recovering and exc.code == "QUERY_RECOVERY_PENDING":
                    sleep(min(1.0, max(0.0, deadline - monotonic())))
                    continue
                raise
            if monotonic() >= deadline:
                raise TimeoutError(f"Query {self.query_id} status deadline exceeded")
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
            status, payload = self._client._request_json("POST", self._path + "/cancel",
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
        expected = {200: "ALREADY_TERMINAL", 202: "CANCEL_ACCEPTED", 404: "NOT_FOUND"}[status]
        if (payload.get("query_id") != self.query_id or payload.get("outcome") != expected
                or payload.get("cancelled") is not (status == 202)):
            raise ProtocolError("Cancellation result does not match requested query or status")
        if expected == "NOT_FOUND" and signed:
            try:
                self.recover()
                return "ALREADY_TERMINAL"
            except RequestError as recovery:
                if recovery.status != 404:
                    raise
        return expected

    def profile(self, *, history: bool = False) -> dict:
        path = "/v1/query/profile/" + quote(self.query_id, safe="") + "/json"
        if history:
            path += "?history=true"
        _, payload = self._client._request_json("GET", path, headers=self._route_headers())
        return payload

    def task_attempts(self, *, history: bool = False) -> list[dict]:
        return [object_value(x, "task attempt") for x in _array(self.profile(history=history), "attempts")]

    def batches(self, *, timeout: float | None = None) -> QueryBatchStream:
        """Open a query's one-shot result; exhaust it to establish terminal success."""
        if self._opened:
            raise PangrovaError("Query result has already been opened")
        deadline = monotonic() + (self._client.query_timeout if timeout is None else _positive(timeout, "timeout"))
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
            terminal = self._wait_deadline("TERMINAL", deadline)
            _require_success(terminal)
            return QueryBatchStream(self, None, deadline, terminal)
        if status.endpoint is None:
            raise ProtocolError("Readable query result has no endpoint")
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError(f"Query {self.query_id} result deadline exceeded")
        stream = self._client.open_result(status.endpoint, timeout=remaining)
        return QueryBatchStream(self, stream, deadline, None)


def _require_success(status: QueryStatus) -> None:
    if status.state in {"FAILED", "CANCELLED"}:
        raise QueryError(status.query_id, status.state, status.error)


class QueryBatchStream:
    """Arrow batch iterator that confirms FINISHED after reading actual EOF."""

    def __init__(self, query: Query, stream: FlightBatchStream | None,
                 deadline: float, terminal: QueryStatus | None):
        self._query = query
        self._stream = stream
        self._deadline = deadline
        self._terminal = terminal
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
            self._terminal = terminal
            raise
        except BaseException as primary:
            _close_preserving(self.close, primary)
            raise
        return batch

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            if self._stream is not None:
                self._stream.close()
