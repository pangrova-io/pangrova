"""Exact client-scoped SQL session wire values (not authentication sessions)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType
from collections.abc import Mapping
from uuid import UUID

from .errors import ProtocolError


def canonical_id(value: str) -> str:
    if not isinstance(value, str):
        raise ValueError("SQL session requires a canonical UUID")
    try:
        if str(UUID(value)) == value:
            return value
    except ValueError:
        pass
    raise ValueError("SQL session requires a canonical UUID")


def session_key(value: str) -> str:
    if (not isinstance(value, str) or not 1 <= len(value) <= 256
            or any(not "!" <= c <= "~" or c == "," for c in value)):
        raise ValueError("SQL session requires one bounded Idempotency-Key")
    return value


def session_properties(properties: Mapping[str, str]) -> dict[str, str]:
    if not isinstance(properties, Mapping):
        raise ValueError("SQL session properties require a mapping")
    result = dict(properties)
    if any(key not in {"catalog", "schema", "timezone", "locale"}
           or not isinstance(value, str) for key, value in result.items()):
        raise ValueError("Unsupported SQL session property")
    return result


@dataclass(frozen=True)
class SqlSessionSelection:
    session_id: str
    revision: int

    def __post_init__(self) -> None:
        canonical_id(self.session_id)
        if type(self.revision) is not int or not 0 <= self.revision <= 2**63 - 1:
            raise ValueError("Invalid exact SQL session revision")

    def to_wire(self) -> dict:
        return {"session_id": self.session_id, "revision": self.revision}


@dataclass(frozen=True)
class SqlSessionRevision:
    selection: SqlSessionSelection
    properties: Mapping[str, str]
    expires_at: str

    def __post_init__(self) -> None:
        if not isinstance(self.selection, SqlSessionSelection):
            raise ValueError("SQL session receipt requires a selection")
        object.__setattr__(self, "properties", MappingProxyType(session_properties(self.properties)))
        if not isinstance(self.expires_at, str):
            raise ValueError("SQL session receipt requires an expiry")
        expiry = datetime.fromisoformat(self.expires_at.replace("Z", "+00:00"))
        if expiry.tzinfo is None:
            raise ValueError("SQL session receipt expiry requires timezone")

    @property
    def session_id(self) -> str:
        return self.selection.session_id

    @property
    def revision(self) -> int:
        return self.selection.revision

    @classmethod
    def from_wire(cls, payload: dict) -> SqlSessionRevision:
        try:
            if not isinstance(payload, dict) or set(payload) != {"session_id", "revision", "properties", "expires_at"}:
                raise ValueError("Invalid SQL session receipt")
            return cls(SqlSessionSelection(payload["session_id"], payload["revision"]),
                       payload["properties"], payload["expires_at"])
        except (TypeError, ValueError) as exc:
            raise ProtocolError("Invalid SQL session receipt") from exc
