"""Bounded, explicitly owned native Catalog metadata iteration."""
from __future__ import annotations

from collections.abc import Generator, Iterator
from dataclasses import dataclass
from struct import calcsize
from sys import getsizeof
from time import monotonic
from typing import Generic, Literal, TypedDict, TypeVar

from .errors import PangrovaError, _close_preserving

T = TypeVar("T")
MAX_SCHEMA_NAMES = 4096
MAX_SCHEMA_BYTES = 16 * 1024 * 1024
MAX_COLLECTION_ROWS = 100_000
MAX_COLLECTION_BYTES = 64 * 1024 * 1024


class ExtendedColumnDescription(TypedDict):
    """Selected column FILE ownership and textual write default; absent values are None."""

    column_name: str
    data_type: str
    file_storage: Literal["MANAGED", "EXTERNAL"] | None
    write_default: str | None


@dataclass(frozen=True)
class CatalogCollectionLimits:
    """Explicit row and estimated detached-Python-object byte limits for list helpers."""

    max_rows: int = 4096
    max_bytes: int = 16 * 1024 * 1024

    def __post_init__(self) -> None:
        if type(self.max_rows) is not int or not 1 <= self.max_rows <= MAX_COLLECTION_ROWS:
            raise ValueError("Invalid Catalog collection row limit")
        if type(self.max_bytes) is not int or not 1 <= self.max_bytes <= MAX_COLLECTION_BYTES:
            raise ValueError("Invalid Catalog collection byte limit")


DEFAULT_COLLECTION_LIMITS = CatalogCollectionLimits()


class CatalogMetadataCursor(Iterator[T], Generic[T]):
    """One owned, lazy row iterator; close it explicitly or use a context manager.

    Exhaustion is successful query completion. Early close abandons the current
    managed query through its existing cancellation protocol, not a drain receipt.
    """

    def __init__(self, rows: Generator[T, None, None]):
        self._rows = rows
        self._closed = False
        self._complete = False

    def __enter__(self) -> CatalogMetadataCursor[T]:
        if self._closed:
            raise PangrovaError("Catalog metadata cursor is closed")
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        # Generator close is an explicit abandonment, not a primary failure.
        # Expose uncertain cleanup instead of letting GeneratorExit hide it.
        _close_preserving(self.close, None if isinstance(exc, GeneratorExit) else exc)

    def __iter__(self) -> CatalogMetadataCursor[T]:
        return self

    def __next__(self) -> T:
        if self._complete:
            raise StopIteration
        if self._closed:
            raise PangrovaError("Catalog metadata cursor is closed")
        try:
            return next(self._rows)
        except StopIteration:
            self._complete = self._closed = True
            raise
        except BaseException:
            self._closed = True
            raise

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._rows.close()


def remaining(deadline: float) -> float:
    budget = deadline - monotonic()
    if budget <= 0:
        raise TimeoutError("Catalog metadata deadline exceeded")
    return budget


def require_schema_bounds(max_schemas: int, max_schema_bytes: int) -> None:
    if (type(max_schemas) is not int or not 1 <= max_schemas <= MAX_SCHEMA_NAMES
            or type(max_schema_bytes) is not int or not 1 <= max_schema_bytes <= MAX_SCHEMA_BYTES):
        raise ValueError("Invalid Catalog schema manifest bounds")


def _detached_bytes(value: object) -> int:
    # Arrow scalar conversion produces detached values. Count container and
    # element sizes conservatively (including repeated references); this is
    # the collection's estimated retained object size, not process RSS.
    total = 2 * calcsize("P")  # list slot and conservative list overallocation
    pending = [value]
    while pending:
        item = pending.pop()
        total += getsizeof(item)
        if isinstance(item, dict):
            for key, member in item.items():
                pending.append(key)
                pending.append(member)
        elif isinstance(item, (tuple, list, set, frozenset)):
            pending.extend(item)
    return total


def collect(cursor: CatalogMetadataCursor[T], limits: CatalogCollectionLimits) -> list[T]:
    if not isinstance(limits, CatalogCollectionLimits):
        raise TypeError("Catalog collection requires explicit CatalogCollectionLimits")
    rows: list[T] = []
    size = getsizeof(rows)
    with cursor:
        for row in cursor:
            cost = _detached_bytes(row)
            if len(rows) >= limits.max_rows or cost > limits.max_bytes - size:
                raise PangrovaError("Catalog collection limit exceeded; use the corresponding iter_ method")
            rows.append(row)
            size += cost
    return rows


def sorted_unique(rows: list[T]) -> list[T]:
    """Preserve deterministic list convenience without a second complete set."""
    rows.sort()
    write = 0
    for value in rows:
        if write == 0 or value != rows[write - 1]:
            rows[write] = value
            write += 1
    del rows[write:]
    return rows
