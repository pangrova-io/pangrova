"""External Ray Data source for a fixed ordered materialized Dataset interval."""

from functools import partial
import math

import pyarrow as pa

from pangrova.dataset import DatasetRangeRequest
from pangrova.dataset_client import iter_dataset_range


ORDINAL = "__pangrova_ordinal"
MAX_TASKS = 4096


def _partitions(request, parallelism):
    if not isinstance(request, DatasetRangeRequest) or ORDINAL.casefold() in {
            name.casefold() for name in request.columns}:
        raise ValueError("Expected a materialized range without the reserved ordinal column")
    if type(parallelism) is not int or not 1 <= parallelism <= MAX_TASKS:
        raise ValueError("Use between 1 and 4096 read tasks")
    count = min(parallelism, request.stop - request.start)
    return tuple(request.partition(index, count) for index in range(count))


def _blocks(connect, request, timeout, max_block_bytes):
    # Open clients in the worker process. The driver sends only the manifest,
    # projection, interval and a factory that obtains credentials on that worker.
    with iter_dataset_range(connect, request, timeout=timeout) as stream:
        for start, stop, batch in stream:
            if not batch.num_rows:
                continue
            if batch.get_total_buffer_size() + 8 * batch.num_rows > max_block_bytes:
                raise ValueError("Arrow block and its ordinals exceed the consumer byte budget")
            positions = pa.array(range(start, stop), type=pa.int64())
            block = pa.Table.from_batches([batch]).append_column(ORDINAL, positions)
            yield block
            del block, positions, batch


def datasource(connect, request, *, timeout=180, max_block_bytes=16 * 1024 * 1024):
    """Build an external datasource. Never close over a Client, a secret or a live stream.

    Ray can replay tasks. Consumers key their own atomic progress by immutable
    request and ordinal. A read task never performs a write or advances a cursor.
    """
    if not callable(connect):
        raise TypeError("A worker-local client factory is required")
    if type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("A positive read timeout is required")
    if type(max_block_bytes) is not int or max_block_bytes <= 0:
        raise ValueError("A positive Arrow block budget is required")
    _partitions(request, 1)
    from ray.data.block import BlockMetadata
    from ray.data.datasource import Datasource, ReadTask

    class MaterializedRangeSource(Datasource):
        def estimate_inmemory_data_size(self):
            # Encoded object bytes cannot predict decoded Arrow memory.
            return None

        def get_read_tasks(self, parallelism, per_task_row_limit=None, data_context=None):
            tasks = []
            for part in _partitions(request, parallelism):
                read = partial(_blocks, connect, part, timeout, max_block_bytes)
                metadata = BlockMetadata(num_rows=part.stop - part.start, size_bytes=None,
                                         input_files=(), exec_stats=None)
                tasks.append(ReadTask(read, metadata, per_task_row_limit=per_task_row_limit))
            return tasks

    return MaterializedRangeSource()
