"""Opt-in high-volume Arrow and external PyTorch consumption on a deployed cluster.

No infrastructure, training, dataset creation, or cloud load is started implicitly.
The operator provisions the exact bounded fixture and materialized Dataset version.
"""
from __future__ import annotations

import argparse
from bisect import bisect_right
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import struct
import sys
from time import monotonic

from pangrova.dataset import DatasetRangeCheckpoint, DatasetRangeRequest
from pangrova.dataset_client import get_dataset_version_status, get_materialized_dataset_manifest, iter_dataset_range
from live import connect, identifier, require, require_lineage, run_sql, verify_deployment


MIN_ROWS = 1_000_000
MAX_ROWS = 16_777_216
MIN_PAYLOAD_BYTES = 512 * 1024 * 1024
MAX_BATCH_ROWS = 65_536
MAX_BATCH_BYTES = 64 * 1024 * 1024
COLUMNS = ("id", "feature", "payload")


def fixture_bounds(rows, payload_bytes, workers):
    require(type(rows) is int and MIN_ROWS <= rows <= MAX_ROWS, "Fixture row count must be 1M–16M")
    require(type(payload_bytes) is int and 1 <= payload_bytes <= 4096, "Invalid fixture payload width")
    require(rows * payload_bytes >= MIN_PAYLOAD_BYTES, "Fixture must contain at least 512 MiB logical payload")
    require(type(workers) is int and 2 <= workers <= 8, "Use two to eight explicit external ranges")


def snapshot_token(value):
    if not re.fullmatch(r"[1-9][0-9]{0,18}", value) or int(value) > (1 << 63) - 1:
        raise argparse.ArgumentTypeError("Use the exact positive signed-64-bit Iceberg snapshot ID")
    return value


def ranges_for(rows, workers):
    return tuple((rows * worker // workers, rows * (worker + 1) // workers) for worker in range(workers))


def _numeric(row_id, feature, rows):
    require(type(row_id) is int and 0 <= row_id < rows and type(feature) is int and feature == row_id % 4096,
            "Fixture numeric identity or feature differs from independent oracle")


class RowOracle:
    """Exact fixture coverage with bounded memory, including unordered materialized rows."""
    def __init__(self, rows, payload_bytes, *, ordered):
        require(type(rows) is int and 0 < rows <= MAX_ROWS, "Invalid oracle row limit")
        require(type(payload_bytes) is int and 1 <= payload_bytes <= 4096, "Invalid oracle payload width")
        self.rows = rows
        self.payload = "p" * payload_bytes
        self.count = 0
        self._seen = None if ordered else bytearray((rows + 7) // 8)
        self._sha256 = hashlib.sha256()

    def add(self, row_id, feature, payload):
        _numeric(row_id, feature, self.rows)
        require(type(payload) is str and payload == self.payload, "Fixture payload differs from independent oracle")
        require(self.count < self.rows, "Too many fixture rows")
        if self._seen is None:
            require(row_id == self.count, "Ordered SQL stream skipped, repeated or reordered a row")
        else:
            index, bit = divmod(row_id, 8)
            require(not self._seen[index] & (1 << bit), "Materialized stream repeated a fixture row")
            self._seen[index] |= 1 << bit
        self.count += 1
        self._sha256.update(struct.pack(">qq", row_id, feature))
        self._sha256.update(payload.encode("ascii"))

    def finish(self):
        require(self.count == self.rows, "Fixture stream ended before exact row coverage")
        return self._sha256.hexdigest()


class OrdinalOracle:
    """Per-ordinal-range numeric projection digests, independent of external interleaving."""
    def __init__(self, ranges):
        self.ranges = tuple(ranges)
        require(bool(self.ranges) and self.ranges[0][0] == 0, "Missing ordinal ranges")
        require(all(type(start) is int and type(stop) is int and start < stop
                    and (i == 0 or self.ranges[i-1][1] == start)
                    for i, (start, stop) in enumerate(self.ranges)), "Ordinal ranges must be contiguous and nonempty")
        self._starts = tuple(start for start, _ in self.ranges)
        self._next = [start for start, _ in self.ranges]
        self._sha = [hashlib.sha256() for _ in self.ranges]
        self.rows = self.ranges[-1][1]

    def add(self, ordinal, row_id, feature):
        require(type(ordinal) is int and 0 <= ordinal < self.rows, "Ordinal outside the original Dataset")
        _numeric(row_id, feature, self.rows)
        i = bisect_right(self._starts, ordinal) - 1
        require(ordinal == self._next[i], "Dataset ordinal skipped, repeated or reordered")
        self._next[i] += 1
        self._sha[i].update(struct.pack(">qqq", ordinal, row_id, feature))

    def require_one_range(self, start, stop):
        require(type(start) is int and type(stop) is int and 0 <= start < stop <= self.rows,
                "Invalid external batch ordinal interval")
        i = bisect_right(self._starts, start) - 1
        require(start == self._next[i] and stop <= self.ranges[i][1],
                "External batch crossed, repeated or skipped its assigned range")

    def finish(self):
        require(self._next == [stop for _, stop in self.ranges], "External consumer did not finish exact ranges")
        return tuple(digest.hexdigest() for digest in self._sha)


def rss_bytes(who=resource.RUSAGE_SELF):
    # The Linux evidence runner reports KiB. Local macOS fixtures already report bytes.
    peak = resource.getrusage(who).ru_maxrss
    return peak if sys.platform == "darwin" else peak * 1024


class ScanEvidence:
    def __init__(self, row_bound, byte_bound, rss_limit):
        self.row_bound, self.byte_bound, self.rss_limit = row_bound, byte_bound, rss_limit
        self.started = monotonic()
        self.batches = self.max_batch_rows = self.max_batch_bytes = 0

    def add(self, batch):
        rows, size = batch.num_rows, batch.get_total_buffer_size()
        require(0 < rows <= self.row_bound and 0 < size <= self.byte_bound, "Flight batch exceeded configured bounds")
        self.batches += 1
        self.max_batch_rows = max(self.max_batch_rows, rows)
        self.max_batch_bytes = max(self.max_batch_bytes, size)
        require(rss_bytes() <= self.rss_limit, "Consumer exceeded operator RSS limit")

    def finish(self, rows, payload_bytes, digest):
        elapsed = monotonic() - self.started
        peak = rss_bytes()
        require(self.batches > 1 and peak <= self.rss_limit and elapsed > 0, "Insufficient bounded stream evidence")
        logical = rows * (16 + payload_bytes)
        return {"rows": rows, "logical_data_bytes": logical, "batches": self.batches,
                "max_batch_rows": self.max_batch_rows, "max_retained_batch_bytes": self.max_batch_bytes,
                "main_process_peak_rss_bytes": peak, "elapsed_seconds": elapsed,
                "logical_bytes_per_second_including_validation": logical / elapsed, "ordered_sha256": digest}


def checked_rows(batch, pa):
    require(tuple(batch.schema.names) == COLUMNS and pa.types.is_int64(batch.column(0).type)
            and pa.types.is_int64(batch.column(1).type)
            and (pa.types.is_string(batch.column(2).type) or pa.types.is_large_string(batch.column(2).type)),
            "Flight fixture schema differs from BIGINT, BIGINT, VARCHAR")
    for row_id, feature, payload in zip(*batch.columns):
        yield row_id.as_py(), feature.as_py(), payload.as_py()


def scan_source(args, source, workers, pa, factory, rss_limit):
    oracle = RowOracle(args.rows, args.payload_bytes, ordered=True)
    evidence = ScanEvidence(args.max_batch_rows, args.max_batch_bytes, rss_limit)
    with factory() as client:
        server = client.server_info()
        require(server.get("server_name") == "Pangrova", "Expected authenticated Pangrova REST v2 service")
        snapshots = run_sql(client, f"SHOW SNAPSHOTS FROM {source}")
        require(args.snapshot_token in {str(row["snapshot_id"]) for row in snapshots}, "Exact source snapshot absent")
        query = f"SELECT id, feature, payload FROM {source} FOR SYSTEM_VERSION AS OF {args.snapshot_token} " \
                f"WHERE id >= 0 AND id < {args.rows} ORDER BY id"
        with client.submit(query) as handle:
            with handle.batches() as batches:
                for batch in batches:
                    evidence.add(batch)
                    for values in checked_rows(batch, pa):
                        oracle.add(*values)
                require(batches.terminal_status.state == "FINISHED", "Source Flight EOF lacks terminal success")
            require(handle.wait("DRAINED").drained, "Source query did not physically drain")
            attempts = handle.task_attempts()
            used = {attempt["workerId"] for attempt in attempts}
            require(bool(used) and used <= workers, "Source task attempts lack deployed Worker provenance")
    result = evidence.finish(args.rows, args.payload_bytes, oracle.finish())
    result["observed_source_workers"] = len(used)
    return result


def scan_dataset(args, source, namespace, ranges, pa, factory, rss_limit):
    with factory() as client:
        status = get_dataset_version_status(client, *namespace, args.dataset_name, args.dataset_version)
        require_lineage(status, source, args.snapshot_token)
        manifest = get_materialized_dataset_manifest(client, *namespace, args.dataset_name, args.dataset_version)
    require(manifest.row_count == args.rows and manifest.columns == COLUMNS,
            "Materialized Dataset identity, projection or exact row count differs")
    request = DatasetRangeRequest(manifest, 0, args.rows, COLUMNS)
    checkpoint = DatasetRangeCheckpoint.begin(request)
    prefix = DatasetRangeRequest(manifest, 0, args.rows // 3, COLUMNS)
    rows = RowOracle(args.rows, args.payload_bytes, ordered=False)
    ordinals = OrdinalOracle(ranges)
    evidence = ScanEvidence(args.max_batch_rows, args.max_batch_bytes, rss_limit)

    def consume(current, progress):
        with iter_dataset_range(factory, current) as batches:
            for start, stop, batch in batches:
                evidence.add(batch)
                require(start == progress.next_position and stop - start == batch.num_rows,
                        "Materialized batch changed its admitted ordinal interval")
                for ordinal, (row_id, feature, payload) in enumerate(checked_rows(batch, pa), start):
                    rows.add(row_id, feature, payload)
                    ordinals.add(ordinal, row_id, feature)
                progress = progress.advance(start, stop)
        require(progress.next_position == current.stop, "Materialized range ended early")
        return progress

    checkpoint = consume(prefix, checkpoint)
    restored = DatasetRangeCheckpoint.from_dict(json.loads(json.dumps(checkpoint.to_dict())))
    remainder = restored.remaining_request(request)
    require(remainder is not None and remainder.start == prefix.stop, "Checkpoint lost exact original request")
    completed = consume(remainder, restored)
    require(completed.complete and completed.remaining_request(request) is None, "Exhausted checkpoint was not local")
    result = evidence.finish(args.rows, args.payload_bytes, rows.finish())
    result["checkpoint_split"] = prefix.stop
    result["manifest_sha256"] = manifest.manifest_sha256
    return manifest, ordinals.finish(), result


def scan_torch(args, manifest, ranges, expected_digests, torch, rss_limit):
    # This is the actual documented external application, not an SDK trainer.
    example_dir = Path(__file__).parents[3] / "examples/python"
    sys.path.insert(0, str(example_dir))
    from pytorch_arrow import DatasetOrdinalBatches
    dataset = DatasetOrdinalBatches(manifest, ranges, ("id", "feature"),
                                    max_batch_rows=args.max_batch_rows, max_batch_bytes=args.max_batch_bytes)
    loader = torch.utils.data.DataLoader(dataset, num_workers=args.torch_workers,
                                         batch_size=None, prefetch_factor=1, multiprocessing_context="spawn",
                                         timeout=float(os.environ.get("PANGROVA_QUERY_TIMEOUT", "180")))
    ordinals = OrdinalOracle(ranges)
    started = monotonic()
    count = batches = 0
    for start, stop, ids, features in loader:
        ordinals.require_one_range(start, stop)
        require(ids.dtype == features.dtype == torch.int64 and ids.ndim == features.ndim == 1
                and ids.numel() == features.numel() == stop - start <= args.max_batch_rows,
                "External tensors lost exact BIGINT schema or row bounds")
        for ordinal, (row_id, feature) in enumerate(zip(ids.tolist(), features.tolist()), start):
            ordinals.add(ordinal, row_id, feature)
        count += stop - start
        batches += 1
        require(rss_bytes() <= rss_limit, "External consumer parent exceeded operator RSS limit")
    require(count == args.rows and batches > 1 and ordinals.finish() == expected_digests,
            "External DataLoader changed exact Dataset ordinal projection")
    elapsed = monotonic() - started
    parent_peak, child_peak = rss_bytes(), rss_bytes(resource.RUSAGE_CHILDREN)
    require(0 < child_peak <= args.child_rss_limit_mib * 1024 * 1024 and parent_peak <= rss_limit,
            "External worker peak RSS absent or exceeded its operator limit")
    return {"framework": "PyTorch", "version": str(torch.__version__), "rows": count, "batches": batches,
            "loader_workers": args.torch_workers, "prefetch_factor": 1, "main_process_peak_rss_bytes": parent_peak,
            "largest_terminated_child_peak_rss_bytes": child_peak, "elapsed_seconds": elapsed,
            "ordinal_projection_sha256": list(expected_digests)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", required=True, type=identifier)
    parser.add_argument("--schema", required=True, type=identifier)
    parser.add_argument("--source-table", required=True, type=identifier)
    parser.add_argument("--snapshot-token", required=True, type=snapshot_token)
    parser.add_argument("--dataset-name", required=True, type=identifier)
    parser.add_argument("--dataset-version", required=True, type=int)
    parser.add_argument("--rows", required=True, type=int)
    parser.add_argument("--payload-bytes", required=True, type=int)
    parser.add_argument("--rss-limit-mib", required=True, type=int)
    parser.add_argument("--child-rss-limit-mib", type=int)
    parser.add_argument("--max-batch-rows", type=int, default=MAX_BATCH_ROWS)
    parser.add_argument("--max-batch-bytes", type=int, default=MAX_BATCH_BYTES)
    parser.add_argument("--torch-workers", type=int, default=2)
    parser.add_argument("--arrow-only", action="store_true", help="Explicit partial scope; no external framework claim")
    parser.add_argument("--deployment-evidence", required=True, type=Path)
    parser.add_argument("--metrics", required=True, type=Path, help="New output path outside the checkout")
    args = parser.parse_args()
    require(sys.platform.startswith("linux"), "Resource evidence requires Linux")
    fixture_bounds(args.rows, args.payload_bytes, args.torch_workers)
    require(0 < args.dataset_version <= (1 << 63) - 1 and args.rss_limit_mib > 0
            and (args.arrow_only or (args.child_rss_limit_mib is not None and args.child_rss_limit_mib > 0)),
            "Invalid version or operator RSS limits")
    require(0 < args.max_batch_rows <= MAX_BATCH_ROWS and 0 < args.max_batch_bytes <= MAX_BATCH_BYTES,
            "Consumer batch limits exceed canonical acceptance bounds")
    require(not args.metrics.exists() and args.metrics.parent.is_dir(), "Metrics must use a new output path")
    require(Path(__file__).resolve().parents[3] not in args.metrics.resolve().parents, "Keep evidence outside checkout")
    deployment = verify_deployment(args.deployment_evidence)
    wheel_digest = os.environ.get("PANGROVA_ACCEPTANCE_WHEEL_SHA", "")
    require(re.fullmatch(r"[0-9a-f]{64}", wheel_digest) is not None, "Installed wheel digest is required")
    import pyarrow as pa
    import pyarrow.flight  # Fail before any workload if Flight is unavailable.
    torch = None
    if not args.arrow_only:
        import torch
        from importlib.metadata import version
        require(version("torch") == os.environ.get("PANGROVA_ACCEPTANCE_TORCH_VERSION"),
                "Installed PyTorch package differs from the exact approved version")
    namespace = (args.catalog, args.schema)
    source = ".".join((*namespace, args.source_table))
    ranges = ranges_for(args.rows, args.torch_workers)
    rss_limit = args.rss_limit_mib * 1024 * 1024
    require(rss_bytes() <= rss_limit, "Runtime already exceeds operator main process RSS limit")
    factory = lambda: connect(max_batch_rows=args.max_batch_rows, max_batch_bytes=args.max_batch_bytes)
    result = {"source_revision": os.environ["PANGROVA_ACCEPTANCE_REVISION"], "sdk_wheel_sha256": wheel_digest,
              "declared_deployment_image_digest": deployment.image_digest,
              "declared_worker_count": len(deployment.worker_ids), "source_id": source,
              "dataset_id": ".".join((*namespace, args.dataset_name)), "dataset_version": args.dataset_version,
              "pyarrow_version": pa.__version__, "snapshot_token": args.snapshot_token,
              "scope": "arrow-only" if args.arrow_only else "arrow-and-pytorch",
              "rss_limit_bytes": rss_limit, "fixture_payload_bytes_per_row": args.payload_bytes}
    result["source"] = scan_source(args, source, deployment.worker_ids, pa, factory, rss_limit)
    manifest, digests, result["dataset"] = scan_dataset(args, source, namespace, ranges, pa, factory, rss_limit)
    result["dataset"]["ordinal_projection_sha256"] = list(digests)
    if not args.arrow_only:
        result["external_consumer"] = scan_torch(args, manifest, ranges, digests, torch, rss_limit)
    with args.metrics.open("x", encoding="utf-8") as output:
        json.dump(result, output, indent=2, allow_nan=False)
        output.write("\n")
    print("LIVE ARROW CONSUMER ACCEPTANCE PASSED" if args.arrow_only
          else "LIVE ARROW AND PYTORCH CONSUMER ACCEPTANCE PASSED", flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        detail = str(error) if type(error) is AssertionError else type(error).__name__
        print("LIVE CONSUMER ACCEPTANCE FAILED: " + detail, file=sys.stderr)
        raise SystemExit(1)
