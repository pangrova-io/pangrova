"""Immutable logical lineage returned by the existing Coordinator REST contract."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .errors import ProtocolError
from .models import integer, object_value, text


def _array(obj: dict, field: str) -> list:
    value = obj.get(field)
    if not isinstance(value, list):
        raise ProtocolError(f"Expected lineage array: {field}")
    return value


@dataclass(frozen=True)
class LineageColumn:
    name: str
    derivation: str

    @classmethod
    def from_wire(cls, value: Any) -> LineageColumn:
        obj = object_value(value, "lineage column")
        derivation = obj.get("derivation")
        if derivation not in ("DIRECT", "TRANSFORM", "AGGREGATE"):
            raise ProtocolError("Unknown lineage column derivation")
        return cls(text(obj.get("name"), "lineage column name"), derivation)


@dataclass(frozen=True)
class LineageDataset:
    namespace: str
    name: str
    columns: tuple[LineageColumn, ...]

    @classmethod
    def from_wire(cls, value: Any) -> LineageDataset:
        obj = object_value(value, "lineage dataset")
        return cls(text(obj.get("namespace"), "lineage namespace"),
                   text(obj.get("name"), "lineage dataset name"),
                   tuple(LineageColumn.from_wire(column) for column in _array(obj, "columns")))


@dataclass(frozen=True)
class QueryLineage:
    """A durable terminal logical fact, not a physical source-version or read grant."""

    query_id: str
    phase: str
    timestamp_ms: int
    sql: str | None = field(repr=False)
    inputs: tuple[LineageDataset, ...]
    outputs: tuple[LineageDataset, ...]

    @classmethod
    def from_wire(cls, value: Any) -> QueryLineage:
        obj = object_value(value, "query lineage")
        phase = obj.get("phase")
        if phase not in ("COMPLETE", "FAIL", "ABORT"):
            raise ProtocolError("Unknown terminal lineage phase")
        timestamp = integer(obj.get("timestampMs"), "lineage timestamp")
        if not 0 <= timestamp <= 9_223_372_036_854_775_807:
            raise ProtocolError("Lineage timestamp is outside the signed 64-bit range")
        sql = obj.get("sql")
        if sql is not None and not isinstance(sql, str):
            raise ProtocolError("Lineage SQL must be text or null")
        return cls(text(obj.get("queryId"), "lineage query ID"), phase, timestamp, sql,
                   tuple(LineageDataset.from_wire(item) for item in _array(obj, "inputs")),
                   tuple(LineageDataset.from_wire(item) for item in _array(obj, "outputs")))
