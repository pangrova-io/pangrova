"""Optional application-side PyTorch consumption; not part of Pangrova SDK.

Install PyTorch separately in the application's environment. Each loader
worker owns its own Client and one caller-assigned disjoint SQL query.
"""

import argparse
import json
import os
from pathlib import Path

import pyarrow as pa
import torch
from torch.utils.data import DataLoader, IterableDataset, get_worker_info

from pangrova import Client


class NumericArrowBatches(IterableDataset):
    def __init__(self, queries, columns):
        self.queries = tuple(queries)
        self.columns = tuple(columns)

    def __iter__(self):
        worker = get_worker_info()
        index = 0 if worker is None else worker.id
        count = 1 if worker is None else worker.num_workers
        if count != len(self.queries):
            raise ValueError("Supply one explicitly disjoint query per external loader worker")
        # Do not serialize a Client or Flight reader into another process.
        with Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"],
                    ca_file=os.environ.get("PANGROVA_REST_CA"),
                    flight_ca_file=os.environ.get("PANGROVA_FLIGHT_CA"),
                    max_batch_rows=8192, max_batch_bytes=16 * 1024 * 1024) as client:
            # A managed Query requests logical cancellation if a graceful
            # consumer shutdown abandons this generator before terminal EOF.
            # Closing only a detached batch stream would stop transport alone.
            with client.submit(self.queries[index]) as query, query.batches() as batches:
                for batch in batches:
                    # Deliberately small numeric example. One bounded batch
                    # converts at a time; arbitrary media uses the FILE reader.
                    arrays = [batch.column(column) for column in self.columns]
                    if any(array.null_count or not (
                            pa.types.is_integer(array.type) or pa.types.is_floating(array.type))
                            for array in arrays):
                        raise ValueError("Example requires non-null integer or floating-point projection")
                    yield tuple(torch.tensor(array.to_numpy(zero_copy_only=False),
                                             dtype=torch.float32) for array in arrays)
                if batches.terminal_status.state != "FINISHED":
                    raise RuntimeError("Query did not finish successfully")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--queries", type=Path, required=True,
                        help="JSON array of caller-assigned, authorized disjoint SELECT statements")
    parser.add_argument("--column", action="append", required=True)
    parser.add_argument("--workers", type=int, default=0)
    args = parser.parse_args()
    if args.workers < 0:
        raise ValueError("Worker count must be nonnegative")
    queries = json.loads(args.queries.read_text(encoding="utf-8"))
    if not isinstance(queries, list) or len(queries) != max(1, args.workers):
        raise ValueError("One explicit SELECT per worker (one when workers=0) is required")
    if any(not isinstance(query, str) or not query.strip() for query in queries):
        raise ValueError("Query list must contain nonempty SQL statements")
    dataset = NumericArrowBatches(queries, args.column)
    options = {"num_workers": args.workers, "batch_size": None}
    if args.workers:
        options.update(prefetch_factor=1, multiprocessing_context="spawn")
    for tensors in DataLoader(dataset, **options):
        print([tuple(tensor.shape) for tensor in tensors])


if __name__ == "__main__":
    main()
