"""Optional application-side PyTorch consumption using the SDK adapter.

Install PyTorch separately in the application's environment. Each loader
worker owns its own Client and one caller-assigned query or Dataset range.

A Flight frame is not an optimizer-step boundary. Equal logical shard row
counts can produce different numbers of frames per rank. For synchronous DDP,
the application must explicitly group bounded training steps, reconcile
sample identities and tails, and separately qualify its collective policy.
Do not drop, duplicate or pad input merely to match the frame count. For an
uneven-input workload, PyTorch DDP.join is an application choice; additional
non-DDP collectives require its fail-on-early-termination policy. The torchrun
launcher alone does not establish equal optimizer steps or a durable commit.
See https://docs.pytorch.org/docs/stable/generated/torch.nn.parallel.DistributedDataParallel.html
and https://docs.pytorch.org/docs/stable/distributed/elastic/run.html.
"""

import argparse
import json
import os
from dataclasses import dataclass
from pathlib import Path

import torch
from torch.utils.data import DataLoader, IterableDataset, get_worker_info

from pangrova import Client
from pangrova.dataset import DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest
from pangrova.integrations import WorkerClientFactory, open_shard_batches
from pangrova.integrations.torch import local_loader_slot, numeric_tensors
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


class NumericArrowBatches(IterableDataset):
    def __init__(self, queries, columns):
        self.queries = tuple(queries)
        self.layout = RankLayout.for_inputs(len(self.queries))
        self.columns = tuple(columns)

    def __iter__(self):
        index = local_loader_slot(self.layout.slots, self.layout.rank)
        # Do not serialize a Client or Flight reader into another process.
        with _connect() as client:
            # A managed Query requests logical cancellation if a graceful
            # consumer shutdown abandons this generator before terminal EOF.
            with client.submit(self.queries[index]) as query, query.batches() as batches:
                for batch in batches:
                    yield numeric_tensors(batch, self.columns)
                if batches.terminal_status.state != "FINISHED":
                    raise RuntimeError("Query did not finish successfully")


@dataclass(frozen=True, slots=True)
class _ExampleWorkerFactory(WorkerClientFactory):
    """Only immutable numerical batch limits are sent to the local loader.

    Connections and credentials are always obtained in the worker process.
    """
    max_batch_rows: int = 8192
    max_batch_bytes: int = 16 * 1024 * 1024

    def __call__(self):
        return _connect(self.max_batch_rows, self.max_batch_bytes)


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
        self.progress = RankCursors(self.layout, requests, checkpoint_dir, resume=resume,
                                    max_batch_bytes=max_batch_bytes,
                                    timeout_seconds=float(os.environ.get("PANGROVA_QUERY_TIMEOUT", "180")))
        self.with_slot = checkpoint_dir is not None
        self.shards = self.progress.shards
        self.read_checkpoints = tuple(self.progress.checkpoints)
        self.factory = _ExampleWorkerFactory("pytorch_arrow", "_connect", max_batch_rows, max_batch_bytes)

    def __getstate__(self):
        # Spawned DataLoader workers receive immutable read drafts, not the
        # consuming rank's SQLite application owner.
        state = self.__dict__.copy()
        if self.progress is not None:
            state["read_checkpoints"] = tuple(self.progress.checkpoints)
        state["progress"] = None
        return state

    def __iter__(self):
        slot = local_loader_slot(self.layout.slots, self.layout.rank) - self.layout.rank * self.layout.slots
        checkpoint = (self.progress.checkpoints[slot] if self.progress is not None else self.read_checkpoints[slot])
        if checkpoint is None or checkpoint.cursor.remaining_request(self.shards[slot].request) is None:
            return
        # One standard original shard reader and independent task budget.
        # The consuming process, not this iterator, confirms progress.
        with open_shard_batches(self.factory, self.shards[slot], checkpoint=checkpoint.cursor) as batches:
            for start, stop, batch in batches:
                values = (start, stop, *numeric_tensors(batch, self.shards[slot].request.columns))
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
    parser.add_argument("--checkpoint-dir", type=Path, help="Dedicated local application SQLite rank-state directory (Dataset only)")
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
