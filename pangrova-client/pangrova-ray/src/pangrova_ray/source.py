"""Bounded Ray task planning on the original Pangrova Dataset contracts."""
from __future__ import annotations

from dataclasses import dataclass, field
from collections.abc import Iterator
from contextlib import closing, contextmanager

import pyarrow as pa

from pangrova.dataset import DatasetReadError
from pangrova.integrations._input import InputSelection, InputShard, PhysicalInputShard, WorkerClientFactory
from pangrova.integrations._reader import (discover_physical_shards, open_physical_shard_pages,
                                            open_shard_batches)

ORDINAL = "__pangrova_ordinal"
_MAX_SHARDS = 4096
_RAY_VERSION = "2.56.0"


def _positive(value, name, maximum=(1 << 63) - 1):
    if type(value) is not int or not 1 <= value <= maximum:
        raise ValueError(f"{name} must be a bounded positive integer")


@dataclass(frozen=True, slots=True)
class RayReadPlan:
    """Immutable source plan; its logical roster does not follow Ray parallelism.

    schema is the caller's expected Arrow projection, not an alternate source
    authority. The original reader must authenticate the exact published input.
    """
    selection: InputSelection
    client_factory: WorkerClientFactory
    schema: pa.Schema
    logical_shards: int
    max_block_bytes: int = 16 * 1024 * 1024
    shards: tuple[InputShard, ...] = field(init=False)

    def __post_init__(self):
        if not isinstance(self.selection, InputSelection):
            raise TypeError("An exact InputSelection is required")
        if not isinstance(self.client_factory, WorkerClientFactory):
            raise TypeError("A named worker-local client factory is required")
        if not isinstance(self.schema, pa.Schema) or tuple(self.schema.names) != self.selection.projection:
            raise ValueError("Expected Arrow schema must match the immutable projection")
        if ORDINAL.casefold() in {name.casefold() for name in self.schema.names}:
            raise ValueError("Projection conflicts with the reserved ordinal column")
        _positive(self.logical_shards, "logical_shards", _MAX_SHARDS)
        _positive(self.max_block_bytes, "max_block_bytes", self.selection.budget.max_bytes)
        if self.selection.mode == "PHYSICAL":
            raise ValueError("Physical mode requires an independently verified member plan")
        if self.selection.mode == "SNAPSHOT" and self.logical_shards != 1:
            raise ValueError("Unordered snapshot cannot be split by logical ordinals")
        shards = tuple(shard for i in range(self.logical_shards)
                       if (shard := self.selection.shard(i, self.logical_shards)) is not None)
        if any(shard.request is not None and shard.request.stop - shard.request.start >
               self.selection.budget.max_rows for shard in shards):
            raise ValueError("Logical shard exceeds its caller row budget")
        object.__setattr__(self, "shards", shards)

    @property
    def output_schema(self) -> pa.Schema:
        if self.selection.mode == "MATERIALIZED":
            return self.schema.append(pa.field(ORDINAL, pa.int64(), nullable=False))
        return self.schema


@dataclass(frozen=True, slots=True)
class PhysicalRayReadPlan:
    """Exactly one bounded original metadata page; no global physical roster.

    A discovery cursor is metadata progress only. The consumer must handle
    output progress separately and should use a projected stable sample key.
    Original physical offsets are internal to the SDK, not dense ordinals.
    """
    selection: InputSelection
    client_factory: WorkerClientFactory
    schema: pa.Schema
    shards: tuple[PhysicalInputShard, ...]
    max_block_bytes: int = 16 * 1024 * 1024

    def __post_init__(self):
        if not isinstance(self.selection, InputSelection) or self.selection.mode != "PHYSICAL":
            raise ValueError("Qualified physical selection required")
        if not isinstance(self.client_factory, WorkerClientFactory):
            raise TypeError("A named worker-local factory is required")
        if not isinstance(self.schema, pa.Schema) or tuple(self.schema.names) != self.selection.projection:
            raise ValueError("Expected Arrow schema must match immutable projection")
        if ORDINAL.casefold() in {name.casefold() for name in self.schema.names}:
            raise ValueError("Projection conflicts with reserved ordinal")
        _positive(self.max_block_bytes, "max_block_bytes", self.selection.budget.max_bytes)
        if (type(self.shards) is not tuple or len(self.shards) > 256
                or any(not isinstance(shard, PhysicalInputShard) or shard.selection != self.selection
                       for shard in self.shards)
                or len({shard.shard_id for shard in self.shards}) != len(self.shards)):
            raise ValueError("Expected one bounded distinct original locator page")

    @property
    def output_schema(self):
        return self.schema


def discover_ray_physical_plans(selection: InputSelection, client_factory: WorkerClientFactory,
                                schema: pa.Schema, *, after=None, limit: int = 256,
                                max_block_bytes: int = 16 * 1024 * 1024):
    """Lazily discover exact members through the original SDK metadata owner.

    Consume or persist each bounded plan separately. If next_cursor is not
    None, metadata discovery is not exhausted; it is not an output ACK.
    """
    _positive(limit, "metadata page member bound", 256)
    # Validate before initiating even the bounded metadata request.
    PhysicalRayReadPlan(selection, client_factory, schema, (), max_block_bytes)
    with closing(discover_physical_shards(client_factory, selection, after, limit=limit)) as pages:
        for next_cursor, shards in pages:
            yield next_cursor, PhysicalRayReadPlan(selection, client_factory, schema, shards, max_block_bytes)


def _row_limit(value):
    if value is not None and (type(value) is not int or value < 0 or value >= (1 << 63)):
        raise ValueError("Invalid Ray per-task row limit")
    return value


@dataclass(frozen=True, slots=True)
class _TaskRead:
    factory: WorkerClientFactory
    shard: InputShard | PhysicalInputShard
    schema: pa.Schema
    max_block_bytes: int

    @property
    def output_schema(self):
        if isinstance(self.shard, InputShard) and self.shard.request is not None:
            return self.schema.append(pa.field(ORDINAL, pa.int64(), nullable=False))
        return self.schema


def _task(plan: RayReadPlan | PhysicalRayReadPlan, shard: InputShard | PhysicalInputShard) -> _TaskRead:
    if shard not in plan.shards:
        raise ValueError("Read task differs from the frozen logical roster")
    # A remote read carries just its own shard and selection, never the whole
    # driver roster (which would multiply plan size by the number of tasks).
    return _TaskRead(plan.client_factory, shard, plan.schema, plan.max_block_bytes)


@contextmanager
def _task_stream(task: _TaskRead):
    shard = task.shard
    if isinstance(shard, InputShard):
        with open_shard_batches(task.factory, shard) as stream:
            yield stream
        return

    # Use the core's already verified, bounded page as a read-only draft.
    # Track continuation only in this read attempt, never persist a candidate.
    with open_physical_shard_pages(task.factory, shard, shard.start, task.schema) as pages:
        def batches():
            previous = shard.start
            for start, page, candidate in pages:
                if (start != previous or candidate.plan_sha256 != start.plan_sha256
                        or candidate.member_id != start.member_id or start.exhausted
                        or candidate.confirmed_position < start.confirmed_position
                        or (not candidate.exhausted and candidate.confirmed_position == start.confirmed_position)):
                    raise DatasetReadError("Ray physical page differs from exact member continuation")
                for batch in page:
                    yield None, None, batch
                previous = candidate
            if not previous.exhausted:
                # Core can return when a caller budget is consumed. A full
                # read task cannot silently treat that prefix as completion.
                raise DatasetReadError("Ray physical member did not exhaust within its read budget")
        with closing(batches()) as stream:
            yield stream


def _blocks(task: _TaskRead, row_limit=None) -> Iterator[pa.Table]:
    # Read tasks are replayable and have no application side effects. The
    # framework may cancel before EOF; neither that nor a delivered block is
    # a durable application checkpoint. Each attempt reopens the exact input.
    limit = _row_limit(row_limit)
    if limit == 0:
        return
    shard = task.shard
    request = shard.request if isinstance(shard, InputShard) else None
    next_ordinal = request.start if request is not None else None
    delivered = 0
    delivered_bytes = 0
    with _task_stream(task) as stream:
        for start, stop, batch in stream:
            if not batch.schema.equals(task.schema, check_metadata=True):
                raise DatasetReadError("Ray block differs from its exact expected Arrow schema")
            rows = batch.num_rows
            if request is not None:
                if (type(start) is not int or type(stop) is not int or start != next_ordinal
                        or stop != start + rows or stop > request.stop):
                    raise DatasetReadError("Ray ordinal block differs from its exact logical interval")
                next_ordinal = stop
            elif start is not None or stop is not None:
                raise DatasetReadError("Unordered snapshot cannot supply stable ordinal bounds")
            if not rows:
                continue
            count = rows if limit is None else min(rows, limit - delivered)
            # Arrow slices retain backing buffers. Charge the entire admitted
            # batch plus its eventual ordinal buffer before producing output.
            additional = 8 * count if request is not None else 0
            if batch.get_total_buffer_size() + additional > task.max_block_bytes:
                raise DatasetReadError("Arrow block and ordinals exceed the Ray block byte budget")
            if count != rows:
                batch = batch.slice(0, count)
            table = pa.Table.from_batches([batch])
            if request is not None:
                positions = pa.array(range(start, start + count), type=pa.int64())
                table = table.append_column(task.output_schema.field(ORDINAL), positions)
                del positions
            size = table.get_total_buffer_size()
            if (not table.schema.equals(task.output_schema, check_metadata=True)
                    or size > task.max_block_bytes or size > shard.selection.budget.max_bytes - delivered_bytes):
                raise DatasetReadError("Ray output schema or aggregate byte budget differs")
            delivered += count
            delivered_bytes += size
            yield table
            del table, batch
            # Only an explicit framework prefix may abandon the remainder.
            # Close the original context on cancellation/limit, with no ACK.
            if limit is not None and delivered >= limit and (
                    request is None or delivered < request.stop - request.start):
                return
    if request is not None and next_ordinal != request.stop:
        raise DatasetReadError("Ray logical interval ended without full coverage")


def _ray():
    import ray
    import ray.data

    if ray.__version__ != _RAY_VERSION:
        raise RuntimeError(f"pangrova-ray requires Ray {_RAY_VERSION}; found {ray.__version__}")
    return ray


def datasource(plan: RayReadPlan | PhysicalRayReadPlan):
    """Construct the optional pinned Ray Datasource without opening a source."""
    _ray()
    from ._ray_source import PangrovaDatasource

    return PangrovaDatasource(plan)


def read_dataset(plan: RayReadPlan | PhysicalRayReadPlan, *, concurrency: int | None = None):
    """A read-only Ray Dataset with bounded Ray task concurrency.

    Ray owns scheduling, block spilling, task retry and downstream work. A
    logical shard is not a Ray task count or a committed training result.
    """
    if not isinstance(plan, (RayReadPlan, PhysicalRayReadPlan)):
        raise TypeError("An exact RayReadPlan is required")
    budget = plan.selection.budget.max_concurrency
    if concurrency is None:
        concurrency = min(budget, max(1, len(plan.shards)))
    _positive(concurrency, "concurrency", budget)
    ray = _ray()
    if not plan.shards:
        # Typed empty result only; no credentials, task or real data to load.
        return ray.data.from_arrow(pa.Table.from_batches([], schema=plan.output_schema))
    return ray.data.read_datasource(datasource(plan), concurrency=concurrency)
