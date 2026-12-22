"""External Apache Arrow Dataset Scanner consumer for immutable Pangrova Dataset reads.

No extra storage implementation or training-framework dependency belongs in the
SDK. This example consumes one bounded Flight batch at a time, using the
official Arrow Dataset Scanner for local projection/filtering. The external
process should start with ACERO_ALIGNMENT_HANDLING=reallocate: Flight buffers
may not satisfy Acero's data-type-specific alignment. Arrow's own policy copies
only buffers that need alignment, including nested arrays.
"""
from __future__ import annotations

import argparse
from collections.abc import Callable, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass
import os

if __name__ == "__main__":
    os.environ.setdefault("ACERO_ALIGNMENT_HANDLING", "reallocate")

import pyarrow as pa
import pyarrow.dataset as ds

from pangrova import Client
from pangrova.dataset import DatasetRangeCheckpoint, DatasetRangeRequest, SnapshotDatasetManifest
from pangrova.dataset_client import get_snapshot_dataset_manifest, iter_dataset_batches, iter_dataset_range


@dataclass(frozen=True, slots=True)
class ScanProjection:
    columns: tuple[str, ...]
    predicate: ds.Expression | None = None
    batch_rows: int = 8192

    def __post_init__(self):
        if isinstance(self.columns, str):
            raise ValueError("Application projection must be a sequence of column names")
        columns = tuple(self.columns)
        if (not columns or any(not isinstance(column, str) or not column for column in columns)
                or len(set(columns)) != len(columns)):
            raise ValueError("Choose unique nonempty application projection columns")
        object.__setattr__(self, "columns", columns)
        if type(self.batch_rows) is not int or not 0 < self.batch_rows <= 65_536:
            raise ValueError("Choose a positive bounded output batch size")

    def require_source(self, columns: Sequence[str]) -> None:
        if not set(self.columns).issubset(columns):
            raise ValueError("Application projection must be part of the exact Dataset read projection")

    def consume(self, raw: pa.RecordBatch, consume: Callable[[pa.RecordBatch], None]) -> int:
        # Give the scanner exactly one already bounded source batch, rather than
        # a live Flight iterator it could read ahead or materialize independently.
        # Local filter/projection is not Native predicate or projection pushdown.
        scanner = ds.Scanner.from_batches(iter((raw,)), schema=raw.schema, columns=list(self.columns),
                                          filter=self.predicate, batch_size=self.batch_rows,
                                          batch_readahead=0, fragment_readahead=0, use_threads=False,
                                          cache_metadata=False)
        selected = 0
        for batch in scanner.to_batches():
            if batch.num_rows:
                consume(batch)
                selected += batch.num_rows
            del batch
        return selected


def scan_snapshot(client_factory: Callable[[], Client], manifest: SnapshotDatasetManifest,
                  projection: ScanProjection, consume: Callable[[pa.RecordBatch], None]) -> tuple[int, int]:
    """Return raw/selected counts only after the exact retained SQL stream finishes.

    Snapshot output has no stable ordinal; side effects prior to a late query
    failure are the application's responsibility. No checkpoint is inferred.
    """
    projection.require_source(manifest.columns)
    raw_rows = selected_rows = 0
    with iter_dataset_batches(client_factory, manifest) as stream:
        for _, _, raw in stream:
            raw_rows += raw.num_rows
            selected_rows += projection.consume(raw, consume)
            del raw
    return raw_rows, selected_rows


# The application's transaction receives the immutable before/after positions
# and yields a sink. Its successful exit must commit output and checkpoint as
# one operation. Pangrova does not manage the application's transaction store.
BatchTransaction = Callable[[DatasetRangeCheckpoint, DatasetRangeCheckpoint],
                            AbstractContextManager[Callable[[pa.RecordBatch], None]]]


def scan_ordered_range(client_factory: Callable[[], Client], checkpoint: DatasetRangeCheckpoint,
                       request: DatasetRangeRequest, projection: ScanProjection,
                       transaction: BatchTransaction, *, input_batch_budget: int) -> DatasetRangeCheckpoint:
    """Resume the exact ordered range, scanning at most the caller's input batch budget.

    A filtered batch can produce zero, one or several output batches. Advance
    by the *raw* immutable interval only after all Scanner outputs have been
    consumed and the application transaction exits successfully. Even a fully
    filtered raw interval must have its exact position committed. No retry,
    automatic persistence, filtered-output ordinal, or application-level
    exactly-once guarantee is supplied by the SDK. The application must retain
    the same external transformation revision across resume.
    """
    if type(input_batch_budget) is not int or input_batch_budget <= 0:
        raise ValueError("Choose a positive input batch budget")
    projection.require_source(request.columns)
    remaining = checkpoint.remaining_request(request)
    if remaining is None:
        return checkpoint

    with iter_dataset_range(client_factory, remaining) as stream:
        for number, (start, stop, raw) in enumerate(stream, 1):
            candidate = checkpoint.advance(start, stop)
            consumed = False
            with transaction(checkpoint, candidate) as sink:
                projection.consume(raw, sink)
                consumed = True
            if not consumed:
                raise RuntimeError("Application transaction did not finish consuming the input interval")
            checkpoint = candidate
            del raw
            if number >= input_batch_budget:
                break
    return checkpoint


def main():
    parser = argparse.ArgumentParser(description="Stream one logical snapshot into an external Arrow Dataset Scanner")
    parser.add_argument("--dataset", required=True, help="catalog.schema.name")
    parser.add_argument("--version", required=True, type=int)
    parser.add_argument("--column", required=True, action="append")
    parser.add_argument("--batch-rows", type=int, default=8192)
    args = parser.parse_args()
    qualified = args.dataset.split(".")
    if len(qualified) != 3 or not all(qualified) or args.version <= 0:
        parser.error("Select a fully qualified Dataset name and a positive immutable version")

    def connect():
        return Client(os.environ["PANGROVA_URL"], token=os.environ.get("PANGROVA_TOKEN"),
                      username=os.environ.get("PANGROVA_USERNAME"), password=os.environ.get("PANGROVA_PASSWORD"),
                      ca_file=os.environ.get("PANGROVA_REST_CA"),
                      flight_ca_file=os.environ.get("PANGROVA_FLIGHT_CA"),
                      flight_certificate_file=os.environ.get("PANGROVA_FLIGHT_CERT"),
                      flight_key_file=os.environ.get("PANGROVA_FLIGHT_KEY"),
                      allow_insecure=os.environ.get("PANGROVA_ALLOW_INSECURE") == "1",
                      query_timeout=float(os.environ.get("PANGROVA_QUERY_TIMEOUT", "180")),
                      max_batch_rows=8192, max_batch_bytes=16 * 1024 * 1024)

    with connect() as client:
        manifest = get_snapshot_dataset_manifest(client, *qualified, args.version)
    projection = ScanProjection(tuple(args.column), batch_rows=args.batch_rows)
    for source in manifest.source_versions:
        print(source.source_id, source.format, source.snapshot)
    raw, selected = scan_snapshot(connect, manifest, projection, lambda batch: print(batch.num_rows))
    print(f"Finished retained snapshot: input={raw}, selected={selected}")


if __name__ == "__main__":
    main()
