"""Validated public query response models."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal, TypedDict
from urllib.parse import urlsplit

from .errors import ProtocolError

class ExtendedColumnDescription(TypedDict):
    """Selected column FILE ownership and textual write default; absent values are None."""

    column_name: str
    data_type: str
    file_storage: Literal["MANAGED", "EXTERNAL"] | None
    write_default: str | None


TERMINAL = frozenset({"FINISHED", "FAILED", "CANCELLED"})
STATES = TERMINAL | {"QUEUED", "PLANNING", "SCHEDULING", "RUNNING", "FINISHING"}


def object_value(value: Any, label: str) -> dict:
    if not isinstance(value, dict):
        raise ProtocolError(f"Expected JSON object: {label}")
    return value


def text(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ProtocolError(f"Expected nonempty text: {label}")
    return value


def integer(value: Any, label: str) -> int:
    if type(value) is not int:
        raise ProtocolError(f"Expected integer: {label}")
    return value


def authority(host: str, port: int) -> str:
    host = text(host, "endpoint host")
    if not 1 <= integer(port, "endpoint port") <= 65535:
        raise ProtocolError("Invalid endpoint port")
    if any(c in host for c in "/?#@[]\\") or any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in host):
        raise ProtocolError("Invalid endpoint host")
    # IPv6 addresses are unbracketed in the server DTO.
    addr = f"[{host}]:{port}" if ":" in host else f"{host}:{port}"
    try:
        parsed = urlsplit("http://" + addr)
        if parsed.hostname is None or parsed.port != port or parsed.username is not None:
            raise ProtocolError("Invalid endpoint host or port")
    except ValueError as exc:
        raise ProtocolError("Invalid endpoint host or port") from exc
    return addr


@dataclass(frozen=True)
class ResultEndpoint:
    host: str
    port: int
    ticket: str = field(repr=False)
    protocol: str

    def __post_init__(self) -> None:
        authority(self.host, self.port)
        text(self.ticket, "result ticket")
        if self.protocol not in ("grpc", "grpc+tls"):
            raise ProtocolError("Unknown result transport protocol")

    @classmethod
    def from_wire(cls, payload: Any) -> ResultEndpoint:
        obj = object_value(payload, "result_endpoint")
        return cls(obj.get("host"), obj.get("port"), obj.get("ticket"), obj.get("protocol"))

    @property
    def uri(self) -> str:
        return self.protocol + "://" + authority(self.host, self.port)


@dataclass(frozen=True)
class QueryOwner:
    coordinator_id: str
    incarnation: str
    host: str
    port: int
    route_ticket: str | None = field(default=None, repr=False)

    @classmethod
    def from_wire(cls, payload: Any) -> QueryOwner:
        obj = object_value(payload, "owner_endpoint")
        host, port = obj.get("host"), obj.get("port")
        authority(host, port)
        ticket = obj.get("route_ticket")
        if ticket is not None:
            text(ticket, "query route ticket")
            if not ticket.isascii() or not ticket.isprintable() or any(c.isspace() for c in ticket):
                raise ProtocolError("Invalid query route ticket")
        return cls(text(obj.get("coordinator_id"), "coordinator ID"),
                   text(obj.get("incarnation"), "owner incarnation"), host, port, ticket)


@dataclass(frozen=True)
class BranchSelection:
    """Server-confirmed connection-scoped table branch selection."""

    table: str
    branch: str | None

    @classmethod
    def from_wire(cls, payload: Any) -> BranchSelection:
        obj = object_value(payload, "branch selection")
        table = text(obj.get("table"), "branch table")
        branch = obj.get("branch")
        if branch is not None:
            branch = text(branch, "selected branch")
        return cls(table, branch)

    @property
    def property_key(self) -> str:
        return "branch.routing." + self.table


@dataclass(frozen=True)
class QueryHistoryStatus:
    """Diagnostic state only: no result endpoint or physical-drain assertion."""

    query_id: str
    state: str

    @classmethod
    def from_wire(cls, payload: Any) -> QueryHistoryStatus:
        obj = object_value(payload, "query history")
        query_id = text(obj.get("query_id"), "query ID")
        state = text(obj.get("state"), "query state")
        if state not in STATES or any(obj.get(key) is not None for key in
                ("result_disposition", "result_endpoint", "version", "drained", "stats", "error", "branch_selection")):
            raise ProtocolError("Invalid historical query status")
        return cls(query_id, state)


@dataclass(frozen=True)
class QueryStatus:
    query_id: str
    state: str
    disposition: str
    endpoint: ResultEndpoint | None = None
    version: int | None = None
    drained: bool | None = None
    error: dict | None = None
    stats: dict | None = None
    branch_selection: BranchSelection | None = None

    @property
    def terminal(self) -> bool:
        return self.state in TERMINAL

    @classmethod
    def from_wire(cls, payload: Any, *, receipt: bool = False, recovered: bool = False) -> QueryStatus:
        obj = object_value(payload, "query response")
        query_id = text(obj.get("query_id"), "query ID")
        state = text(obj.get("state"), "query state")
        disposition = text(obj.get("result_disposition"), "result disposition")
        if state not in STATES or disposition not in {"PENDING", "STREAM", "NONE", "UNAVAILABLE"}:
            raise ProtocolError("Unknown query state or disposition")
        endpoint = None if obj.get("result_endpoint") is None else ResultEndpoint.from_wire(obj["result_endpoint"])
        if (disposition == "STREAM") != (endpoint is not None):
            raise ProtocolError("Result endpoint disagrees with its disposition")
        if state in TERMINAL and disposition == "PENDING":
            raise ProtocolError("Terminal query has pending result disposition")
        error = obj.get("error")
        stats = obj.get("stats")
        if error is not None:
            error = object_value(error, "query error")
        if stats is not None:
            stats = object_value(stats, "query stats")
        branch = None if obj.get("branch_selection") is None else BranchSelection.from_wire(obj["branch_selection"])
        if branch is not None and (state != "FINISHED" or disposition != "NONE" or receipt):
            raise ProtocolError("Branch selection requires successful resultless completion")
        version, drained = obj.get("version"), obj.get("drained")
        if drained is True and state not in TERMINAL:
            raise ProtocolError("Nonterminal query claimed physical drain")
        if recovered:
            if (version is not None or drained is not True or state not in TERMINAL or endpoint is not None
                    or (error is not None and state != "FAILED")):
                raise ProtocolError("Receipt recovery requires a physically drained terminal query")
            if disposition == "UNAVAILABLE" and state != "FINISHED":
                raise ProtocolError("Unavailable stream requires successful retirement")
        elif receipt and (version is not None or drained is not None):
            raise ProtocolError("Submission receipt cannot contain status drain evidence")
        elif disposition == "UNAVAILABLE":
            raise ProtocolError("Live query cannot have an unavailable result")
        elif not receipt:
            if integer(version, "query version") < 0 or type(drained) is not bool:
                raise ProtocolError("Live status requires a valid version and drain flag")
        return cls(query_id, state, disposition, endpoint, version, drained, error, stats, branch)
