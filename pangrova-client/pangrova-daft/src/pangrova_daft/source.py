"""Read the original authorized Dataset bytes through Daft's public source API."""
from contextlib import aclosing
from importlib.metadata import version

import pyarrow as pa
from daft.io import DataSource, DataSourceTask
from daft.recordbatch import RecordBatch
from pangrova.integrations._input import InputSelection, InputShard, WorkerClientFactory
from pangrova.integrations._reader import open_shard_batches

from ._bridge import pull_batches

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
    def __init__(self, factory, shard, arrow_schema):
        if not isinstance(factory, WorkerClientFactory) or not isinstance(shard, InputShard):
            raise ValueError("Worker-local factory and exact logical shard required")
        if tuple(arrow_schema.names) != shard.selection.projection:
            raise ValueError("Schema differs from selected projection")
        # Only descriptors, never a live client or credential, are serialized.
        self._factory = factory
        self._shard = shard
        self._arrow_schema = arrow_schema

    @property
    def schema(self):
        return _schema(self._arrow_schema)

    async def read(self):
        # Validate before opening source; worker independently validates version.
        self.schema
        async with aclosing(pull_batches(lambda: open_shard_batches(self._factory, self._shard))) as reader:
            async for _, _, batch in reader:
                yield _convert(batch, self._arrow_schema)


class DatasetSource(DataSource):
    def __init__(self, selection, factory, arrow_schema, *, partitions=1):
        if not isinstance(selection, InputSelection) or not isinstance(factory, WorkerClientFactory):
            raise ValueError("Exact selection and named worker-local factory required")
        if selection.mode == "PHYSICAL":
            raise ValueError("Physical consumption needs application-confirmed checkpoints; Daft read is not an ACK")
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

    @property
    def name(self):
        return "Pangrova Dataset"

    @property
    def schema(self):
        return _schema(self._arrow_schema)

    async def get_tasks(self, pushdowns):
        # Stable pinned Daft Pushdowns fields. Do not silently drop a filter,
        # limit or projection if the optimizer expects us to materialize it.
        if any(getattr(pushdowns, key) is not None for key in
               ("filters", "partition_filters", "limit", "aggregation")):
            raise NotImplementedError("Dataset predicate/limit/aggregate pushdown not qualified")
        if pushdowns.columns is not None and tuple(pushdowns.columns) != self._selection.projection:
            raise NotImplementedError("Dataset projection pushdown not qualified")
        for index in range(self._partitions):
            shard = self._selection.shard(index, self._partitions)
            if shard is not None:
                yield DatasetTask(self._factory, shard, self._arrow_schema)


def read_dataset(selection, factory, arrow_schema, *, partitions=1):
    return DatasetSource(selection, factory, arrow_schema, partitions=partitions).read()
