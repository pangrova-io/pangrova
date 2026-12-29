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


class IndexStatus(TypedDict):
    """Native index descriptor and publication/coverage status, retaining SQL nulls."""

    index_name: str | None
    index_type: str | None
    columns: str | None
    state: str | None
    stale_reason: str | None
    created_at: str | None
    algorithm: str | None
    metric: str | None
    index_id: str | None
    generation: int | None
    build_snapshot_id: str | None
    last_indexed_snapshot_id: str | None
    updated_at: str | None
    current_snapshot_id: str | None
    publication_generation: int | None
    publication_snapshot_id: str | None
    published_at: str | None
    freshness_status: str | None
    coverage_status: str | None
    published_source_objects: int | None
    current_files: int | None
    covered_files: int | None
    coverage_ratio: float | None


class MaterializationStatus(TypedDict):
    """Tenant-visible materialization status, including unpublished objects."""

    name: str | None
    tenant_id: str | None
    kind: str | None
    state: str | None
    object_revision: int | None
    definition_revision: int | None
    definer: str | None
    security_mode: str | None
    requested_refresh_mode: str | None
    requested_incremental_strategy: str | None
    active_attempt_id: str | None
    active_attempt_state: str | None
    active_attempt_trigger: str | None
    effective_refresh_kind: str | None
    active_attempt_definition_revision: int | None
    active_attempt_base_object_revision: int | None
    active_attempt_matches_current_revision: bool | None
    published_generation: str | None
    published_definition_revision: int | None
    published_refresh_kind: str | None
    published_table: str | None
    published_at: str | None
    published_readable: bool | None
    source_freshness: str | None
    source_observed_at: str | None
    schedule_state: str | None
    schedule_version: int | None
    target_lag: str | None
    next_due_at: str | None
    last_success_at: str | None
    consecutive_failures: int | None
    created_at: str | None
    updated_at: str | None


class StorageProfileDescription(TypedDict):
    """Visible storage profile metadata, retaining SQL nulls."""

    name: str | None
    type: str | None
    bucket: str | None
    region: str | None
    endpoint: str | None


class SemanticViewStatus(TypedDict):
    """Visible Semantic View version and publication status, retaining SQL nulls."""

    catalog_name: str | None
    schema_name: str | None
    view_name: str | None
    version: int | None
    active: bool | None
    active_version: int | None
    publication_epoch: int | None
    validation_state: str | None
    owner: str | None
    created_at: str | None


class EmbeddingModelDescription(TypedDict):
    """Visible embedding model descriptor from SHOW EMBEDDING MODELS."""

    name: str | None
    provider: str | None
    endpoint: str | None
    dimension: int | None
    max_batch_size: int | None
    version: int | None
    deployment_version: str | None
    deployment_signature_sha256: str | None


# Exact ordered SQL metadata schemas, including the physical integer widths.
# Keep Arrow optional until the cursor opens its result.
INDEX_DESCRIPTOR_FIELDS = (
    ("index_name", "string"), ("index_type", "string"), ("columns", "string"),
    ("state", "string"), ("stale_reason", "string"), ("created_at", "string"),
    ("algorithm", "string"), ("metric", "string"), ("index_id", "string"),
    ("generation", "int32"), ("build_snapshot_id", "string"),
    ("last_indexed_snapshot_id", "string"), ("updated_at", "string"),
)
INDEX_STATUS_FIELDS = INDEX_DESCRIPTOR_FIELDS + (
    ("current_snapshot_id", "string"), ("publication_generation", "int32"),
    ("publication_snapshot_id", "string"), ("published_at", "string"),
    ("freshness_status", "string"), ("coverage_status", "string"),
    ("published_source_objects", "int64"), ("current_files", "int64"),
    ("covered_files", "int64"), ("coverage_ratio", "float64"),
)
MATERIALIZATION_STATUS_FIELDS = (
    ("name", "string"), ("tenant_id", "string"), ("kind", "string"), ("state", "string"),
    ("object_revision", "int64"), ("definition_revision", "int64"), ("definer", "string"),
    ("security_mode", "string"), ("requested_refresh_mode", "string"),
    ("requested_incremental_strategy", "string"), ("active_attempt_id", "string"),
    ("active_attempt_state", "string"), ("active_attempt_trigger", "string"),
    ("effective_refresh_kind", "string"), ("active_attempt_definition_revision", "int64"),
    ("active_attempt_base_object_revision", "int64"), ("active_attempt_matches_current_revision", "bool"),
    ("published_generation", "string"), ("published_definition_revision", "int64"),
    ("published_refresh_kind", "string"), ("published_table", "string"), ("published_at", "string"),
    ("published_readable", "bool"), ("source_freshness", "string"), ("source_observed_at", "string"),
    ("schedule_state", "string"), ("schedule_version", "int64"), ("target_lag", "string"),
    ("next_due_at", "string"), ("last_success_at", "string"), ("consecutive_failures", "int32"),
    ("created_at", "string"), ("updated_at", "string"),
)

SEMANTIC_VIEW_FIELDS = (
    ("catalog_name", "string"), ("schema_name", "string"), ("view_name", "string"),
    ("version", "int64"), ("active", "bool"), ("active_version", "int64"), ("publication_epoch", "int64"),
    ("validation_state", "string"), ("owner", "string"), ("created_at", "string"),
)
EMBEDDING_MODEL_FIELDS = (
    ("name", "string"), ("provider", "string"), ("endpoint", "string"),
    ("dimension", "int32"), ("max_batch_size", "int32"), ("version", "int32"),
    ("deployment_version", "string"), ("deployment_signature_sha256", "string"),
)

STORAGE_PROFILE_FIELDS = (
    ("name", "string"), ("type", "string"), ("bucket", "string"),
    ("region", "string"), ("endpoint", "string"),
)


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
