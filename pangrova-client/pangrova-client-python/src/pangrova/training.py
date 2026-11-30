"""Fixed-topology training reads over an immutable, authorized published manifest.

This module defines the client-side range/acknowledgement contract. An actual
transport must open an exact manifest-derived page of the requested logical
range, return the verified echoed identity and expiration, and own the
lifetime of that page's Arrow stream.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from re import fullmatch
from typing import Any, ContextManager, Protocol


class TrainingReadError(RuntimeError):
    """The authorized range could not be read exactly as requested."""


class TrainingRangeExpired(TrainingReadError):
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
        raise TrainingReadError("read expiry must be timezone-aware")
    if clock() >= expires_at:
        raise TrainingRangeExpired("training read expired; reopen from acknowledged checkpoint")


@dataclass(frozen=True, slots=True)
class TrainingManifest:
    """Identity and row counts from the immutable published manifest, not a live table."""

    catalog: str
    schema: str
    name: str
    version: int
    manifest_sha256: str
    schema_sha256: str
    order_version: str
    columns: tuple[str, ...]
    split_row_counts: tuple[tuple[str, int], ...]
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
        counts = tuple(self.split_row_counts)
        names = set()
        for split, row_count in counts:
            _text(split, "split name")
            _integer(row_count, "split row count")
            if split in names:
                raise ValueError("split names must be unique")
            names.add(split)
        if not counts:
            raise ValueError("manifest must declare at least one split")
        object.__setattr__(self, "split_row_counts", tuple(sorted((split, count) for split, count in counts)))

    @property
    def retention_until(self) -> datetime:
        return _epoch_ms(self.retention_until_epoch_ms, "retention_until_epoch_ms")

    def rows(self, split: str) -> int:
        for key, count in self.split_row_counts:
            if key == split:
                return count
        raise ValueError(f"unknown immutable split: {split!r}")


@dataclass(frozen=True, slots=True)
class TrainingSpec:
    """The fixed topology, projection and immutable order bound by a checkpoint."""

    manifest: TrainingManifest
    split: str
    columns: tuple[str, ...]
    world_size: int = 1
    worker_count: int = 1
    epoch: int = 0

    def __post_init__(self) -> None:
        self.manifest.rows(self.split)
        _integer(self.world_size, "world_size", 1)
        _integer(self.worker_count, "worker_count", 1)
        _integer(self.epoch, "epoch")
        if self.epoch != 0:
            raise ValueError("phase one supports only epoch 0; shuffled epochs are not implemented")
        object.__setattr__(self, "columns", _projection(self.columns))
        if not set(self.columns).issubset(self.manifest.columns):
            raise ValueError("projection contains a column absent from the published manifest")

    @property
    def shard_count(self) -> int:
        return self.world_size * self.worker_count

    def shard(self, rank: int, worker: int) -> int:
        _integer(rank, "rank")
        _integer(worker, "worker")
        if rank >= self.world_size or worker >= self.worker_count:
            raise ValueError("rank or worker does not belong to the fixed training topology")
        return rank * self.worker_count + worker

    def bounds(self, shard: int) -> tuple[int, int]:
        _integer(shard, "shard")
        if shard >= self.shard_count:
            raise ValueError("shard does not belong to the fixed training topology")
        quotient, remainder = divmod(self.manifest.rows(self.split), self.shard_count)
        start = shard * quotient + min(shard, remainder)
        return start, start + quotient + int(shard < remainder)


@dataclass(frozen=True, slots=True)
class TrainingReadRequest:
    """A half-open global ordinal range in the published split's declared order."""

    manifest: TrainingManifest
    split: str
    epoch: int
    start: int
    stop: int
    columns: tuple[str, ...]

    def __post_init__(self) -> None:
        _integer(self.epoch, "epoch")
        if self.epoch != 0:
            raise ValueError("phase one supports only epoch 0")
        _integer(self.start, "range start")
        _integer(self.stop, "range stop")
        if not self.start < self.stop <= self.manifest.rows(self.split):
            raise ValueError("training request must cover a nonempty range inside the immutable split")
        object.__setattr__(self, "columns", _projection(self.columns))
        if not set(self.columns).issubset(self.manifest.columns):
            raise ValueError("projection contains a column absent from the published manifest")


class RecordBatch(Protocol):
    """The subset of pyarrow.RecordBatch used to check a received batch."""

    num_rows: int
    schema: Any

    def get_total_buffer_size(self) -> int: ...


@dataclass(frozen=True, slots=True)
class TrainingRangeSession:
    """A verified page receipt with a closeable, ordered Arrow batch stream.

    request is the exact admitted nonempty prefix of the logical request,
    after server-side manifest-derived page planning.
    """

    request: TrainingReadRequest
    expires_at: datetime
    batches: Iterator[RecordBatch]


class TrainingRangeReader(Protocol):
    """Plan and open a fresh authorized page; release it on exit.

    The returned request must be an exact nonempty prefix of the requested
    logical range with every identity, projection and ordering field unchanged.
    A reader may return the whole requested range when it fits one page.
    """

    def __call__(self, request: TrainingReadRequest) -> ContextManager[TrainingRangeSession]: ...


@dataclass(frozen=True, slots=True)
class TrainingBatchCursor:
    """Logical positions, never a Flight ticket, token or mutable server cursor."""

    spec: TrainingSpec
    shard: int
    start: int
    stop: int


@dataclass(frozen=True, slots=True)
class TrainingBatch:
    cursor: TrainingBatchCursor
    expires_at: datetime
    _payload: RecordBatch

    @property
    def payload(self) -> RecordBatch:
        # DataLoader IPC can keep a prefetched sample after the worker yielded it.
        # The public accessor rechecks expiry at the consuming process as well.
        _check_expiry(self.expires_at)
        return self._payload


@dataclass(frozen=True, slots=True)
class TrainingCheckpoint:
    """Per-shard next global ordinal, acknowledged only by a training consumer.

    Save this value atomically with the corresponding model checkpoint. Prefetch
    or delivery by a worker does not imply optimizer/checkpoint completion.
    """

    spec: TrainingSpec
    positions: tuple[int, ...]

    def __post_init__(self) -> None:
        positions = tuple(self.positions)
        if len(positions) != self.spec.shard_count:
            raise ValueError("checkpoint must describe every fixed shard")
        for shard, position in enumerate(positions):
            _integer(position, "acknowledged position")
            start, stop = self.spec.bounds(shard)
            if not start <= position <= stop:
                raise ValueError("acknowledged position is outside its fixed shard")
        object.__setattr__(self, "positions", positions)

    @classmethod
    def initial(cls, spec: TrainingSpec) -> TrainingCheckpoint:
        return cls(spec, tuple(spec.bounds(shard)[0] for shard in range(spec.shard_count)))

    def acknowledge(self, cursor: TrainingBatchCursor) -> TrainingCheckpoint:
        if cursor.spec != self.spec:
            raise ValueError("batch cursor does not belong to this checkpoint identity")
        start, stop = self.spec.bounds(cursor.shard)
        _integer(cursor.start, "batch start")
        _integer(cursor.stop, "batch stop")
        if not start <= cursor.start < cursor.stop <= stop or cursor.start != self.positions[cursor.shard]:
            raise ValueError("batch acknowledgement must be the next contiguous range of its shard")
        positions = list(self.positions)
        positions[cursor.shard] = cursor.stop
        return TrainingCheckpoint(self.spec, tuple(positions))

    def to_dict(self) -> dict[str, Any]:
        manifest = self.spec.manifest
        return {
            "formatVersion": 1,
            "manifest": {
                "catalog": manifest.catalog, "schema": manifest.schema, "name": manifest.name,
                "version": manifest.version, "manifestSha256": manifest.manifest_sha256,
                "schemaSha256": manifest.schema_sha256, "orderVersion": manifest.order_version,
                "columns": list(manifest.columns), "splitRowCounts": dict(manifest.split_row_counts),
                "retentionUntilEpochMs": manifest.retention_until_epoch_ms,
            },
            "split": self.spec.split, "columns": list(self.spec.columns), "epoch": self.spec.epoch,
            "worldSize": self.spec.world_size, "workerCount": self.spec.worker_count,
            "positions": list(self.positions),
        }

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> TrainingCheckpoint:
        if not isinstance(value, dict) or set(value) != {
            "formatVersion", "manifest", "split", "columns", "epoch", "worldSize", "workerCount", "positions"
        }:
            raise ValueError("invalid checkpoint fields")
        if type(value["formatVersion"]) is not int or value["formatVersion"] != 1:
            raise ValueError("unsupported checkpoint format")
        manifest = value["manifest"]
        if not isinstance(manifest, dict) or set(manifest) != {
            "catalog", "schema", "name", "version", "manifestSha256", "schemaSha256", "orderVersion",
            "columns", "splitRowCounts", "retentionUntilEpochMs"
        } or not isinstance(manifest["splitRowCounts"], dict):
            raise ValueError("invalid checkpoint manifest fields")
        identity = TrainingManifest(
            manifest["catalog"], manifest["schema"], manifest["name"], manifest["version"],
            manifest["manifestSha256"], manifest["schemaSha256"], manifest["orderVersion"],
            manifest["columns"], tuple(manifest["splitRowCounts"].items()), manifest["retentionUntilEpochMs"],
        )
        spec = TrainingSpec(identity, value["split"], value["columns"], value["worldSize"],
                            value["workerCount"], value["epoch"])
        return cls(spec, tuple(value["positions"]))


def iter_training_shard(
    spec: TrainingSpec,
    checkpoint: TrainingCheckpoint,
    rank: int,
    worker: int,
    reader: TrainingRangeReader,
    *,
    prefetch_batches: int = 1,
    max_batch_bytes: int = 64 * 1024 * 1024,
    max_batch_rows: int = 65_536,
    _clock: Callable[[], datetime] = _now,
) -> Iterator[TrainingBatch]:
    """Read one shard from its acknowledged ordinal, with bounded local read-ahead.

    The transport must itself enforce its negotiated frame/request limits. This
    layer bounds retained Arrow batches and rejects oversized received batches;
    it cannot bound bytes allocated by an incompatible transport before receipt.
    Read-ahead is synchronous and page-local; DataLoader workers provide
    independent process prefetch. Each page is independently authorized and
    closed before the next is opened. No failed/expired page is automatically
    retried, no ticket is renewed and no data is acknowledged here.
    """
    if checkpoint.spec != spec:
        raise ValueError("checkpoint identity, projection and topology must match exactly")
    _integer(prefetch_batches, "prefetch_batches")
    if prefetch_batches > 16:
        raise ValueError("prefetch_batches must not exceed 16")
    _integer(max_batch_bytes, "max_batch_bytes", 1)
    _integer(max_batch_rows, "max_batch_rows", 1)
    shard = spec.shard(rank, worker)
    _, stop = spec.bounds(shard)
    start = checkpoint.positions[shard]
    if start == stop:
        return
    while start < stop:
        _check_expiry(spec.manifest.retention_until, _clock)
        logical_range = TrainingReadRequest(spec.manifest, spec.split, spec.epoch, start, stop, spec.columns)
        with reader(logical_range) as session:
            page = session.request
            if (not isinstance(page, TrainingReadRequest)
                    or not start < page.stop <= stop
                    or page != replace(logical_range, stop=page.stop)):
                raise TrainingReadError("training range receipt differs from the exact immutable request prefix")
            _check_expiry(session.expires_at, _clock)
            if session.expires_at > spec.manifest.retention_until:
                raise TrainingReadError("training read expiry exceeds the immutable retention deadline")
            batches = _checked_batches(spec, shard, page, session, max_batch_bytes, max_batch_rows, _clock)
            pending: deque[TrainingBatch] = deque()
            exhausted = False
            while pending or not exhausted:
                while len(pending) <= prefetch_batches and not exhausted:
                    batch = next(batches, None)
                    if batch is None:
                        exhausted = True
                    else:
                        pending.append(batch)
                if pending:
                    _check_expiry(session.expires_at, _clock)
                    yield pending.popleft()
        # Advance the delivery loop only after exact EOF and successful close.
        # The durable consumer checkpoint remains independent of delivery.
        start = page.stop


def _checked_batches(
    spec: TrainingSpec,
    shard: int,
    request: TrainingReadRequest,
    session: TrainingRangeSession,
    max_batch_bytes: int,
    max_batch_rows: int,
    clock: Callable[[], datetime],
) -> Iterator[TrainingBatch]:
    position = request.start
    stream = iter(session.batches)
    while position < request.stop:
        _check_expiry(session.expires_at, clock)
        batch = next(stream, None)
        if batch is None:
            raise TrainingReadError("training stream ended before the exact requested range")
        _check_expiry(session.expires_at, clock)
        size = batch.num_rows
        if type(size) is not int or not 0 < size <= max_batch_rows:
            raise TrainingReadError("training batch row count is empty, invalid or exceeds its bound")
        # Unlike logical nbytes, this includes the size of retained backing
        # buffers, including a sliced Arrow array's shared larger allocation.
        retained_bytes = batch.get_total_buffer_size()
        if type(retained_bytes) is not int or not 0 <= retained_bytes <= max_batch_bytes:
            raise TrainingReadError("training batch exceeds its byte bound")
        if tuple(batch.schema.names) != request.columns:
            raise TrainingReadError("training batch schema does not match the exact projection order")
        end = position + size
        if end > request.stop:
            raise TrainingReadError("training stream exceeds the exact requested range")
        if end == request.stop:
            # Verify EOF before the final cursor can be acknowledged. An extra
            # batch or an EOF error must not turn a malformed read into success.
            if next(stream, None) is not None:
                raise TrainingReadError("training stream contains extra rows after the requested range")
            _check_expiry(session.expires_at, clock)
        yield TrainingBatch(TrainingBatchCursor(spec, shard, position, end), session.expires_at, batch)
        position = end
