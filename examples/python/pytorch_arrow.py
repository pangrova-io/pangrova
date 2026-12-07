"""Optional application-side PyTorch consumption; not part of Pangrova SDK.

Install PyTorch separately in the application's environment. Each loader
worker owns its own Client and one caller-assigned query or Dataset range.
"""

import argparse
import json
import os
from pathlib import Path

import pyarrow as pa
import torch
from torch.utils.data import DataLoader, IterableDataset, get_worker_info

from pangrova import Client
from pangrova.dataset import DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest, iter_dataset_range
from trainer_rank import RankAssignment, RankCursors, RankLayout


def _connect(max_batch_rows=8192, max_batch_bytes=16 * 1024 * 1024):
    return Client(os.environ["PANGROVA_URL"], token=os.environ.get("PANGROVA_TOKEN"),
                  username=os.environ.get("PANGROVA_USERNAME"), password=os.environ.get("PANGROVA_PASSWORD"),
                  ca_file=os.environ.get("PANGROVA_REST_CA"),
                  flight_ca_file=os.environ.get("PANGROVA_FLIGHT_CA"),
                  flight_certificate_file=os.environ.get("PANGROVA_FLIGHT_CERT"),
                  flight_key_file=os.environ.get("PANGROVA_FLIGHT_KEY"),
                  allow_insecure=os.environ.get("PANGROVA_ALLOW_INSECURE") == "1",
                  query_timeout=float(os.environ.get("PANGROVA_QUERY_TIMEOUT", "180")),
                  max_batch_rows=max_batch_rows, max_batch_bytes=max_batch_bytes)


def _worker_index(layout):
    worker = get_worker_info()
    return layout.global_slot(0, 1) if worker is None else layout.global_slot(worker.id, worker.num_workers)


def _numeric_tensors(batch, columns, *, preserve_int64=False):
    # One bounded batch converts at a time; arbitrary media uses the FILE reader.
    arrays = [batch.column(column) for column in columns]
    if any(array.null_count or not (pa.types.is_integer(array.type) or pa.types.is_floating(array.type))
           for array in arrays):
        raise ValueError("Example requires non-null integer or floating-point projection")
    return tuple(torch.tensor(array.to_numpy(zero_copy_only=False),
                              dtype=torch.int64 if preserve_int64 and pa.types.is_int64(array.type)
                              else torch.float32) for array in arrays)


class NumericArrowBatches(IterableDataset):
    def __init__(self, queries, columns):
        self.queries = tuple(queries)
        self.layout = RankLayout.for_inputs(len(self.queries))
        self.columns = tuple(columns)

    def __iter__(self):
        index = _worker_index(self.layout)
        # Do not serialize a Client or Flight reader into another process.
        with _connect() as client:
            # A managed Query requests logical cancellation if a graceful
            # consumer shutdown abandons this generator before terminal EOF.
            with client.submit(self.queries[index]) as query, query.batches() as batches:
                for batch in batches:
                    yield _numeric_tensors(batch, self.columns)
                if batches.terminal_status.state != "FINISHED":
                    raise RuntimeError("Query did not finish successfully")


class DatasetOrdinalBatches(IterableDataset):
    """External, caller-assigned materialized ranges; not a training scheduler."""

    def __init__(self, manifest, ranges, columns, *, max_batch_rows=8192, max_batch_bytes=16 * 1024 * 1024,
                 checkpoint_dir=None, resume=False, slots=None):
        if ranges is None:
            self.layout = RankLayout.for_slots(slots)
            requests = RankAssignment.whole_version(self.layout, manifest, columns)
        else:
            requests = tuple(DatasetRangeRequest(manifest, start, stop, tuple(columns)) for start, stop in ranges)
            self.layout = RankLayout.for_inputs(len(requests))
        self.progress = RankCursors(self.layout, requests, checkpoint_dir, resume=resume)
        self.with_slot = checkpoint_dir is not None
        self.max_batch_rows = max_batch_rows
        self.max_batch_bytes = max_batch_bytes

    def __iter__(self):
        slot = _worker_index(self.layout) - self.layout.rank * self.layout.slots
        checkpoint = self.progress.cursors[slot]
        request = None if checkpoint is None else checkpoint.remaining_request()
        if request is None:
            return
        # Every immutable page reauthorizes through a new process-local Client.
        # The external application, not this iterator, owns durable progress.
        with iter_dataset_range(lambda: _connect(self.max_batch_rows, self.max_batch_bytes), request) as batches:
            for start, stop, batch in batches:
                # Keep BIGINT identifiers exact, unlike the small float32 SQL example.
                values = (start, stop, *_numeric_tensors(batch, request.columns, preserve_int64=True))
                yield (slot, *values) if self.with_slot else values


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    inputs = parser.add_mutually_exclusive_group(required=True)
    inputs.add_argument("--queries", type=Path, help="JSON array of caller-assigned, authorized disjoint SELECT statements")
    inputs.add_argument("--dataset", help="Exact materialized Dataset catalog.schema.name")
    parser.add_argument("--version", type=int)
    parser.add_argument("--ranges", type=Path, help="Optional explicit global range file; by default read the entire materialized version across ranks")
    parser.add_argument("--column", action="append", required=True)
    parser.add_argument("--workers", type=int, default=0)
    parser.add_argument("--checkpoint-dir", type=Path, help="Dedicated POSIX rank-state directory (Dataset only)")
    parser.add_argument("--resume", action="store_true", help="Require and resume a checkpoint for this exact rank")
    args = parser.parse_args()
    if args.resume and args.checkpoint_dir is None:
        raise ValueError("--resume requires --checkpoint-dir")
    if args.workers < 0:
        raise ValueError("Worker count must be nonnegative")
    count = max(1, args.workers)
    if args.queries is not None:
        if args.version is not None or args.ranges is not None or args.checkpoint_dir is not None:
            raise ValueError("Dataset version/ranges/checkpoints require --dataset")
        queries = json.loads(args.queries.read_text(encoding="utf-8"))
        if not isinstance(queries, list) or RankLayout.for_inputs(len(queries)).slots != count:
            raise ValueError("One explicit SELECT per global rank/loader slot is required")
        if any(not isinstance(query, str) or not query.strip() for query in queries):
            raise ValueError("Query list must contain nonempty SQL statements")
        dataset = NumericArrowBatches(queries, args.column)
    else:
        if args.version is None or args.version <= 0 or len(args.dataset.split(".")) != 3:
            raise ValueError("Provide --dataset catalog.schema.name, positive --version")
        ranges = json.loads(args.ranges.read_text(encoding="utf-8")) if args.ranges is not None else None
        if args.ranges is not None and (not isinstance(ranges, list) or RankLayout.for_inputs(len(ranges)).slots != count):
            raise ValueError("One explicit Dataset range per global rank/loader slot is required")
        with _connect() as client:
            manifest = get_materialized_dataset_manifest(client, *args.dataset.split("."), args.version)
        dataset = DatasetOrdinalBatches(manifest, ranges, args.column, checkpoint_dir=args.checkpoint_dir, resume=args.resume, slots=count)

    options = {"num_workers": args.workers, "batch_size": None}
    if args.workers:
        options.update(prefetch_factor=1, multiprocessing_context="spawn",
                       timeout=float(os.environ.get("PANGROVA_QUERY_TIMEOUT", "180")))
    for values in DataLoader(dataset, **options):
        if args.queries is not None:
            print([tuple(tensor.shape) for tensor in values])
        elif args.checkpoint_dir is not None:
            slot, start, stop, *tensors = values
            print(start, stop, [tuple(tensor.shape) for tensor in tensors], flush=True)
            # The example consumer has returned. A real trainer must coordinate
            # this position with its optimizer/model state, not merely dequeue.
            dataset.progress.consumed(slot, start, stop)
        else:
            start, stop, *tensors = values
            print(start, stop, [tuple(tensor.shape) for tensor in tensors])


if __name__ == "__main__":
    main()
