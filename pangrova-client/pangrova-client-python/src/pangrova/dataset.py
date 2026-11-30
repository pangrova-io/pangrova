"""Immutable Dataset metadata and exact ordinal range contracts."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from re import fullmatch
from typing import Any, Protocol

from .errors import PangrovaError


class DatasetReadError(PangrovaError):
    """The authorized range could not be read exactly as requested."""


class DatasetRangeExpired(DatasetReadError):
    """A reader must obtain a new authorized range rather than reuse its ticket."""


def _text(value: str, label: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{label} must be nonempty")


def _integer(value: int, label: str, minimum: int = 0) -> None:
    if type(value) is not int or value < minimum:
        raise ValueError(f"{label} must be an integer >= {minimum}")


def _projection(columns: Sequence[str]) -> tuple[str, ...]:
    if isinstance(columns, str):
        raise ValueError("columns must be a sequence of names, not one string")
    names = tuple(columns)
    for column in names:
        _text(column, "column")
    if not names or len(set(names)) != len(names):
        raise ValueError("projection must contain unique column names")
    return names


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _epoch_ms(value: int, label: str) -> datetime:
    _integer(value, label, 1)
    try:
        return datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(milliseconds=value)
    except OverflowError as exc:
        raise ValueError(f"{label} is outside the supported timestamp range") from exc


def _check_expiry(expires_at: datetime, clock: Callable[[], datetime] = _now) -> None:
    if not isinstance(expires_at, datetime) or expires_at.utcoffset() is None:
        raise DatasetReadError("read expiry must be timezone-aware")
    if clock() >= expires_at:
        raise DatasetRangeExpired("dataset read expired; reopen at a caller-persisted ordinal")


@dataclass(frozen=True, slots=True)
class DatasetVersionStatus:
    """Exact lifecycle metadata, not authority to open a read."""

    catalog: str
    schema: str
    name: str
    version: int
    state: str
    read_strategy: str
    read_capability: str
    manifest_sha256: str | None
    schema_sha256: str
    columns: tuple[str, ...]
    retention_until_epoch_ms: int
    row_count: int | None = None
    order_version: str | None = None
    generation: str | None = None
    job_id: str | None = None


@dataclass(frozen=True, slots=True)
class SnapshotDatasetManifest:
    """An immutable logical Dataset snapshot, without a row ordinal contract."""

    catalog: str
    schema: str
    name: str
    version: int
    manifest_sha256: str
    schema_sha256: str
    columns: tuple[str, ...]
    retention_until_epoch_ms: int

    def __post_init__(self) -> None:
        for label in ("catalog", "schema", "name"):
            _text(getattr(self, label), label)
        _integer(self.version, "version", 1)
        for label in ("manifest_sha256", "schema_sha256"):
            value = getattr(self, label)
            if not isinstance(value, str) or fullmatch(r"[0-9a-f]{64}", value) is None:
                raise ValueError(f"{label} must be a lowercase SHA-256 digest")
        object.__setattr__(self, "columns", _projection(self.columns))
        _epoch_ms(self.retention_until_epoch_ms, "retention_until_epoch_ms")

    @property
    def retention_until(self) -> datetime:
        return _epoch_ms(self.retention_until_epoch_ms, "retention_until_epoch_ms")


@dataclass(frozen=True, slots=True)
class MaterializedDatasetManifest:
    """Identity and exact row count of an ordered, materialized version; not a direct snapshot read."""

    catalog: str
    schema: str
    name: str
    version: int
    manifest_sha256: str
    schema_sha256: str
    order_version: str
    columns: tuple[str, ...]
    row_count: int
    retention_until_epoch_ms: int

    def __post_init__(self) -> None:
        for label in ("catalog", "schema", "name", "order_version"):
            _text(getattr(self, label), label)
        _integer(self.version, "version", 1)
        for label in ("manifest_sha256", "schema_sha256"):
            value = getattr(self, label)
            if not isinstance(value, str) or fullmatch(r"[0-9a-f]{64}", value) is None:
                raise ValueError(f"{label} must be a lowercase SHA-256 digest")
        object.__setattr__(self, "columns", _projection(self.columns))
        _epoch_ms(self.retention_until_epoch_ms, "retention_until_epoch_ms")
        _integer(self.row_count, "row count")

    @property
    def retention_until(self) -> datetime:
        return _epoch_ms(self.retention_until_epoch_ms, "retention_until_epoch_ms")


@dataclass(frozen=True, slots=True)
class DatasetRangeRequest:
    """A half-open global ordinal range in the published dataset's declared order."""

    manifest: MaterializedDatasetManifest
    start: int
    stop: int
    columns: tuple[str, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.manifest, MaterializedDatasetManifest):
            raise ValueError("An ordered materialized Dataset manifest is required")
        _integer(self.start, "range start")
        _integer(self.stop, "range stop")
        if not self.start < self.stop <= self.manifest.row_count:
            raise ValueError("dataset request must cover a nonempty range inside the immutable dataset")
        object.__setattr__(self, "columns", _projection(self.columns))
        if not set(self.columns).issubset(self.manifest.columns):
            raise ValueError("projection contains a column absent from the published manifest")


class RecordBatch(Protocol):
    """The subset of pyarrow.RecordBatch used to check a received batch."""

    num_rows: int
    schema: Any

    def get_total_buffer_size(self) -> int: ...


@dataclass(frozen=True, slots=True)
class DatasetRangeSession:
    """A verified page receipt with a closeable, ordered Arrow batch stream.

    request is the exact admitted nonempty prefix of the logical request,
    after server-side manifest-derived page planning.
    """

    request: DatasetRangeRequest
    expires_at: datetime
    batches: Iterator[RecordBatch]
