"""Immutable Dataset metadata and exact ordinal range contracts."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from re import fullmatch
from typing import Any, Protocol

from .dataset_tensor import DatasetTensorLayout, DatasetVariableTensorLayout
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
class DatasetSourceVersion:
    """One enrolled logical source version; not a physical object or read grant."""

    source_id: str
    format: str
    snapshot: str

    def __post_init__(self) -> None:
        for label, maximum in (("source_id", 2048), ("format", 64), ("snapshot", 1024)):
            value = getattr(self, label)
            _text(value, label)
            if len(value) > maximum:
                raise ValueError(f"Dataset {label} exceeds its metadata bound")
        parts = self.source_id.split(".")
        if len(parts) != 3 or any(not part.strip() for part in parts):
            raise ValueError("Dataset source version requires a qualified source")


_MAX_SOURCE_VERSIONS = 16


def _canonical_source_versions(values: Sequence[DatasetSourceVersion]) -> tuple[DatasetSourceVersion, ...]:
    if not isinstance(values, Sequence) or not 1 <= len(values) <= _MAX_SOURCE_VERSIONS:
        raise ValueError("Dataset source versions must be a bounded nonempty sequence")
    versions = tuple(values)
    if any(not isinstance(version, DatasetSourceVersion) for version in versions):
        raise ValueError("Invalid Dataset source version")
    keys = [version.source_id.encode("utf-8") for version in versions]
    if any(a >= b for a, b in zip(keys, keys[1:])):
        raise ValueError("Dataset source versions must be unique and canonical")
    return versions


@dataclass(frozen=True, slots=True)
class DatasetPhysicalRead:
    """Qualified physical supply contract; a missing plan digest means preparation is still required."""

    contract_version: str
    plan_sha256: str | None
    max_page_rows: int

    def __post_init__(self) -> None:
        if self.contract_version != "source-occurrence-locator-v1":
            raise ValueError("Unsupported Dataset physical read contract")
        if self.plan_sha256 is not None and (
            type(self.plan_sha256) is not str or fullmatch(r"[0-9a-f]{64}", self.plan_sha256) is None
        ):
            raise ValueError("Invalid Dataset physical plan commitment")
        if type(self.max_page_rows) is not int or not 0 < self.max_page_rows <= 4096:
            raise ValueError("Invalid Dataset physical page budget")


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
    source_versions: tuple[DatasetSourceVersion, ...]
    row_count: int | None = None
    order_version: str | None = None
    generation: str | None = None
    job_id: str | None = None
    physical_read: DatasetPhysicalRead | None = None
    tensor_columns: tuple[DatasetTensorLayout, ...] = ()
    variable_tensor_columns: tuple[DatasetVariableTensorLayout, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "source_versions", _canonical_source_versions(self.source_versions))
        _validate_variable_tensors(self.columns, self.tensor_columns, self.variable_tensor_columns)
        if (type(self.tensor_columns) is not tuple or len(self.tensor_columns) > 32
                or any(not isinstance(layout, DatasetTensorLayout) or layout.column not in self.columns
                       for layout in self.tensor_columns)
                or len({layout.column for layout in self.tensor_columns}) != len(self.tensor_columns)):
            raise ValueError("Tensor columns must belong to the exact Dataset projection")
        if (self.tensor_columns or self.variable_tensor_columns) and (self.state != "PUBLISHED" or self.read_strategy != "SNAPSHOT"):
            raise ValueError("Tensor columns require a published snapshot")
        if self.physical_read is not None and (
            not isinstance(self.physical_read, DatasetPhysicalRead) or self.state != "PUBLISHED"
            or self.read_strategy != "SNAPSHOT"
        ):
            raise ValueError("Physical read is confined to a published qualified snapshot")

    @property
    def retention_until(self) -> datetime:
        return _epoch_ms(self.retention_until_epoch_ms, "retention_until_epoch_ms")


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
    source_versions: tuple[DatasetSourceVersion, ...]
    physical_read: DatasetPhysicalRead | None = None
    tensor_columns: tuple[DatasetTensorLayout, ...] = ()
    variable_tensor_columns: tuple[DatasetVariableTensorLayout, ...] = ()

    def __post_init__(self) -> None:
        for label in ("catalog", "schema", "name"):
            _text(getattr(self, label), label)
        _integer(self.version, "version", 1)
        for label in ("manifest_sha256", "schema_sha256"):
            value = getattr(self, label)
            if not isinstance(value, str) or fullmatch(r"[0-9a-f]{64}", value) is None:
                raise ValueError(f"{label} must be a lowercase SHA-256 digest")
        object.__setattr__(self, "columns", _projection(self.columns))
        object.__setattr__(self, "source_versions", _canonical_source_versions(self.source_versions))
        _validate_variable_tensors(self.columns, self.tensor_columns, self.variable_tensor_columns)
        if (type(self.tensor_columns) is not tuple or len(self.tensor_columns) > 32
                or any(not isinstance(layout, DatasetTensorLayout) or layout.column not in self.columns
                       for layout in self.tensor_columns)
                or len({layout.column for layout in self.tensor_columns}) != len(self.tensor_columns)):
            raise ValueError("Tensor columns must belong to the exact Dataset projection")
        if self.physical_read is not None and not isinstance(self.physical_read, DatasetPhysicalRead):
            raise ValueError("Physical read requires a qualified snapshot descriptor")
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
    source_versions: tuple[DatasetSourceVersion, ...]

    def __post_init__(self) -> None:
        for label in ("catalog", "schema", "name", "order_version"):
            _text(getattr(self, label), label)
        _integer(self.version, "version", 1)
        for label in ("manifest_sha256", "schema_sha256"):
            value = getattr(self, label)
            if not isinstance(value, str) or fullmatch(r"[0-9a-f]{64}", value) is None:
                raise ValueError(f"{label} must be a lowercase SHA-256 digest")
        object.__setattr__(self, "columns", _projection(self.columns))
        object.__setattr__(self, "source_versions", _canonical_source_versions(self.source_versions))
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

    def partition(self, index: int, count: int) -> DatasetRangeRequest | None:
        """Select one caller-assigned ordinal partition in constant space.

        For a fixed count and original range, partition boundaries are stable,
        disjoint and complete; sizes differ by at most one row. Empty trailing
        partitions return None. This is a logical subdivision, not a physical
        split plan, read permission, shuffle, or a guarantee of equal bytes.
        """
        _integer(index, "partition index")
        _integer(count, "partition count", 1)
        if index >= count:
            raise ValueError("partition index must be smaller than partition count")
        width, extra = divmod(self.stop - self.start, count)
        start = self.start + index * width + min(index, extra)
        stop = start + width + (index < extra)
        return replace(self, start=start, stop=stop) if start < stop else None


@dataclass(frozen=True, slots=True)
class DatasetRangeCheckpoint:
    """Application-confirmed position in one exact, immutable materialized range.

    This is a serializable storage read value, not a server receipt, consumption
    transaction or automatic acknowledgement. Advance only after the external
    consumer has successfully processed the exact delivered ordinal interval.
    """

    request: DatasetRangeRequest
    next_position: int

    def __post_init__(self) -> None:
        if not isinstance(self.request, DatasetRangeRequest):
            raise ValueError("Dataset checkpoint requires its original immutable range")
        _integer(self.next_position, "dataset checkpoint position", self.request.start)
        if self.next_position > self.request.stop:
            raise ValueError("Dataset checkpoint position exceeds its original logical range")

    @classmethod
    def begin(cls, request: DatasetRangeRequest) -> DatasetRangeCheckpoint:
        """Start at the logical range's first ordinal, including a nonzero start."""
        if not isinstance(request, DatasetRangeRequest):
            raise ValueError("Dataset checkpoint requires its original immutable range")
        return cls(request, request.start)

    @property
    def complete(self) -> bool:
        return self.next_position == self.request.stop

    def advance(self, start: int, stop: int) -> DatasetRangeCheckpoint:
        """Return a new checkpoint for a caller-confirmed contiguous interval."""
        _integer(start, "consumed start")
        _integer(stop, "consumed stop")
        if start != self.next_position or not start < stop <= self.request.stop:
            raise DatasetReadError("Confirmed Dataset interval must advance the exact contiguous checkpoint")
        return replace(self, next_position=stop)

    def remaining_request(self, expected: DatasetRangeRequest | None = None) -> DatasetRangeRequest | None:
        """Resume the saved range, or return None once all its rows are confirmed.

        An independently loaded expected original request, if supplied, must
        match every manifest/projection/range field. This method performs no I/O;
        normal range admission still reauthorizes and verifies retention.
        """
        if expected is not None and (not isinstance(expected, DatasetRangeRequest) or expected != self.request):
            raise DatasetReadError("Dataset checkpoint differs from the exact manifest, projection or logical range")
        if self.complete:
            return None
        return replace(self.request, start=self.next_position)

    def to_dict(self) -> dict:
        """Versioned JSON-compatible metadata, without a Client, credential or read ticket."""
        manifest = self.request.manifest
        return {
            "checkpoint_version": 2,
            "manifest": {
                "catalog": manifest.catalog, "schema": manifest.schema, "name": manifest.name,
                "version": manifest.version, "manifest_sha256": manifest.manifest_sha256,
                "schema_sha256": manifest.schema_sha256, "order_version": manifest.order_version,
                "columns": list(manifest.columns), "row_count": manifest.row_count,
                "retention_until_epoch_ms": manifest.retention_until_epoch_ms,
                "source_versions": [
                    {"source_id": source.source_id, "format": source.format, "snapshot": source.snapshot}
                    for source in manifest.source_versions
                ],
            },
            "range": {"start": self.request.start, "stop": self.request.stop,
                      "columns": list(self.request.columns)},
            "next_position": self.next_position,
        }

    @classmethod
    def from_dict(cls, payload: dict) -> DatasetRangeCheckpoint:
        """Restore the exact saved value; malformed or unknown encodings fail locally."""
        if (type(payload) is not dict or set(payload) != {"checkpoint_version", "manifest", "range", "next_position"}
                or type(payload["checkpoint_version"]) is not int or payload["checkpoint_version"] != 2):
            raise ValueError("Unsupported Dataset checkpoint encoding")
        manifest, logical = payload["manifest"], payload["range"]
        if (type(manifest) is not dict or set(manifest) != {
                "catalog", "schema", "name", "version", "manifest_sha256", "schema_sha256",
                "order_version", "columns", "row_count", "retention_until_epoch_ms", "source_versions"}
                or type(logical) is not dict or set(logical) != {"start", "stop", "columns"}
                or type(manifest["columns"]) is not list or type(logical["columns"]) is not list
                or type(manifest["source_versions"]) is not list
                or not 1 <= len(manifest["source_versions"]) <= _MAX_SOURCE_VERSIONS):
            raise ValueError("Malformed Dataset checkpoint manifest or range")
        try:
            sources = manifest["source_versions"]
            if any(type(source) is not dict or set(source) != {"source_id", "format", "snapshot"}
                   for source in sources):
                raise ValueError("Malformed Dataset checkpoint source version")
            exact = MaterializedDatasetManifest(**{
                **manifest, "source_versions": tuple(DatasetSourceVersion(**source) for source in sources),
            })
            request = DatasetRangeRequest(exact, logical["start"], logical["stop"], logical["columns"])
            return cls(request, payload["next_position"])
        except (TypeError, ValueError) as exc:
            raise ValueError("Malformed Dataset checkpoint") from exc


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



def _validate_variable_tensors(columns, fixed, variable):
    if (type(fixed) is not tuple or type(variable) is not tuple or len(fixed) + len(variable) > 32
            or any(not isinstance(layout, DatasetTensorLayout) for layout in fixed)
            or any(not isinstance(layout, DatasetVariableTensorLayout)
                   or layout.column not in columns or layout.shape_column not in columns for layout in variable)
            or len({layout.column for layout in (*fixed, *variable)}) != len(fixed) + len(variable)):
        raise ValueError("Variable tensor layout requires its original immutable Dataset projection")
