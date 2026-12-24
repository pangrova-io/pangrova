"""Read the original authorized Dataset bytes through Daft's public source API."""
from contextlib import aclosing, closing
from dataclasses import replace
from importlib.metadata import version

import pyarrow as pa
from daft.io import DataSource, DataSourceTask
from daft.recordbatch import RecordBatch
from pangrova.integrations._input import InputSelection, InputShard, PhysicalInputShard, WorkerClientFactory
from pangrova.integrations._reader import (discover_physical_shards, open_complete_physical_shard_batches,
                                           open_shard_batches)

from ._bridge import pull_batches
from ._projection import native_scan_columns, projected_columns

_DAFT_VERSION = "0.7.26"


def _convert(batch, expected):
    # The core already validates the original manifest and stream identity.
    if not isinstance(batch, pa.RecordBatch) or not batch.schema.equals(expected, check_metadata=True):
        raise ValueError("Arrow batch differs from the declared Dataset schema")
    converted = RecordBatch.from_arrow_record_batches([batch], expected)
    restored = converted.to_arrow_record_batch()
    if (len(converted) != batch.num_rows
            or not restored.schema.equals(expected, check_metadata=True)):
        raise ValueError("Pinned Daft conversion cannot preserve this exact Arrow schema")
    return converted


def _schema(expected):
    if version("daft") != _DAFT_VERSION:
        raise RuntimeError("Unqualified Daft version")
    if not isinstance(expected, pa.Schema) or len(expected) == 0:
        raise ValueError("Explicit nonempty Arrow schema required")
    # A zero-row roundtrip checks nullability, metadata, nested types and order
    # before creating I/O tasks. Unsupported types are rejected, not coerced.
    empty = pa.RecordBatch.from_arrays([pa.array([], type=f.type) for f in expected], schema=expected)
    return _convert(empty, expected).schema()


class DatasetTask(DataSourceTask):
    def __init__(self, factory, shard, arrow_schema, output_schema=None):
        if not isinstance(factory, WorkerClientFactory) or not isinstance(shard, (InputShard, PhysicalInputShard)):
            raise ValueError("Worker-local factory and exact input shard required")
        if tuple(arrow_schema.names) != shard.selection.projection:
            raise ValueError("Schema differs from selected projection")
        # Only descriptors, never a live client or credential, are serialized.
        self._factory = factory
        self._shard = shard
        self._arrow_schema = arrow_schema
        self._output_schema = arrow_schema if output_schema is None else output_schema
        if tuple(self._output_schema.names) != projected_columns(
                tuple(arrow_schema.names), self._output_schema.names):
            raise ValueError("Output projection does not follow the source schema order")
        expected_output = pa.schema([arrow_schema.field(n) for n in self._output_schema.names],
                                    metadata=arrow_schema.metadata)
        if not self._output_schema.equals(expected_output, check_metadata=True):
            raise ValueError("Projected Arrow schema differs from the original fields")

    @property
    def schema(self):
        return _schema(self._output_schema)

    async def read(self):
        # Validate before opening source; worker independently validates version.
        self.schema
        def stream():
            if isinstance(self._shard, PhysicalInputShard):
                return open_complete_physical_shard_batches(self._factory, self._shard, self._arrow_schema)
            return open_shard_batches(self._factory, self._shard)

        async with aclosing(pull_batches(stream)) as reader:
            async for _, _, batch in reader:
                if not isinstance(batch, pa.RecordBatch) or not batch.schema.equals(
                        self._arrow_schema, check_metadata=True):
                    raise ValueError("Arrow input differs from the exact authorized schema")
                if self._output_schema != self._arrow_schema:
                    batch = batch.select(self._output_schema.names)
                yield _convert(batch, self._output_schema)


class DatasetSource(DataSource):
    def __init__(self, selection, factory, arrow_schema, *, partitions=1, physical_shards=None):
        if not isinstance(selection, InputSelection) or not isinstance(factory, WorkerClientFactory):
            raise ValueError("Exact selection and named worker-local factory required")
        if selection.mode == "PHYSICAL":
            if (partitions != 1 or type(physical_shards) is not tuple
                    or len(physical_shards) > min(256, selection.budget.max_concurrency)
                    or any(not isinstance(shard, PhysicalInputShard) or shard.selection != selection
                           for shard in physical_shards)
                    or len({shard.shard_id for shard in physical_shards}) != len(physical_shards)):
                raise ValueError("Physical reads require one bounded independently qualified member page")
        elif physical_shards is not None:
            raise ValueError("Physical members cannot be applied to an ordinal or snapshot selection")
        if type(partitions) is not int or not 1 <= partitions <= min(4096, selection.budget.max_concurrency):
            raise ValueError("Task count exceeds the explicit selection concurrency budget")
        if selection.mode == "SNAPSHOT" and partitions != 1:
            raise ValueError("Snapshot mode has no independently pageable ordinal tasks")
        _schema(arrow_schema)
        if tuple(arrow_schema.names) != selection.projection:
            raise ValueError("Schema differs from selected projection")
        self._selection = selection
        self._factory = factory
        self._arrow_schema = arrow_schema
        self._partitions = partitions
        self._physical_shards = physical_shards

    @property
    def name(self):
        return "Pangrova Dataset"

    @property
    def schema(self):
        return _schema(self._arrow_schema)

    async def get_tasks(self, pushdowns):
        # The native ScanTask owns its final predicate evaluation/projection.
        # This is the input schema it needs, not a second filtered data path.
        columns = native_scan_columns(self._selection.projection, pushdowns)
        output = pa.schema([self._arrow_schema.field(n) for n in columns],
                           metadata=self._arrow_schema.metadata)
        _schema(output)
        # Zero is exactly empty, and does not need a factory/read grant.
        # For positive native limits retain the complete original bounded
        # input contract: residual filters may need rows beyond the prefix.
        if pushdowns.limit == 0:
            return
        selection = self._selection
        input_schema = self._arrow_schema
        if selection.mode == "MATERIALIZED" and columns != selection.projection:
            # The original core range request supports an explicitly legal
            # subset. New selection digest binds projection; ordinals unchanged.
            selection = replace(selection, projection=columns)
            input_schema = output
        if selection.mode == "PHYSICAL":
            # Never narrow the qualified member's original schema/locator.
            # A legal optimizer projection applies only after original page validation.
            for shard in self._physical_shards:
                yield DatasetTask(self._factory, shard, input_schema, output)
            return
        # A SNAPSHOT must still request the original authorized projection.
        # The task projects locally from the verified Arrow batch.
        for index in range(self._partitions):
            shard = selection.shard(index, self._partitions)
            if shard is not None:
                yield DatasetTask(self._factory, shard, input_schema, output)


def read_dataset(selection, factory, arrow_schema, *, partitions=1):
    return DatasetSource(selection, factory, arrow_schema, partitions=partitions).read()


def discover_physical_sources(selection, factory, arrow_schema, *, after=None, limit=None):
    """Yield one bounded original member page as a replayable Daft source.

    A metadata continuation is not a data cursor or ACK. Applications
    needing exact durable physical consumption use the core checkpoint API.
    Daft owns scheduling, and each source caps simultaneously planned tasks
    to the declared concurrency budget.
    """
    if not isinstance(selection, InputSelection) or selection.mode != "PHYSICAL":
        raise ValueError("An independently qualified physical selection is required")
    maximum = min(256, selection.budget.max_concurrency)
    limit = maximum if limit is None else limit
    if type(limit) is not int or not 1 <= limit <= maximum:
        raise ValueError("Physical member page exceeds explicit task concurrency")
    DatasetSource(selection, factory, arrow_schema, physical_shards=())
    with closing(discover_physical_shards(factory, selection, after, limit=limit)) as pages:
        for next_cursor, shards in pages:
            yield next_cursor, DatasetSource(selection, factory, arrow_schema, physical_shards=shards)
