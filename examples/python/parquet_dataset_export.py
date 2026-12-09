"""Write one bounded ordered Dataset interval to external Parquet with PyArrow.

This is a consumer-owned interchange file, not a new storage connector or
server-side publication. Trainer, framework state, and output/checkpoint
transactions belong to the external application.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, replace
import hashlib
import io
import json
import os
from pathlib import Path
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq

from pangrova import Client
from pangrova.dataset import DatasetRangeCheckpoint, DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest, iter_dataset_range

LAYOUT = "pangrova-ordered-parquet-v1"
FOOTER_KEY = b"pangrova.dataset-publication"
MAX_FILE_BYTES = 512 * 1024 * 1024
MAX_FILE_ROWS = 1_048_576
MAX_ROW_GROUPS = 4096
MAX_ROW_GROUP_ROWS = 8192
COPY_WINDOW = 64 * 1024


@dataclass(frozen=True, slots=True)
class ParquetArtifact:
    """Closed verified temporary file, available during the publication callback."""

    path: Path
    start: int
    stop: int
    size: int
    sha256: str
    row_groups: int


class _BoundedOutput(io.RawIOBase):
    """Check encoded Parquet bytes before writing them to temporary disk."""

    def __init__(self, target, maximum):
        super().__init__()
        self.target = target
        self.maximum = maximum

    def writable(self):
        return True

    def tell(self):
        return self.target.tell()

    def write(self, data):
        if len(data) > self.maximum - self.tell():
            raise ValueError("Parquet output exceeds its byte budget; choose fewer rows")
        written = self.target.write(data)
        if written != len(data):
            raise IOError("Incomplete Parquet output write")
        return written


def _footer(request):
    # Exact original manifest and projection plus this file's immutable global
    # interval. It carries no grant, credential, physical URI, or Flight ticket.
    return json.dumps({"layout": LAYOUT, "range": DatasetRangeCheckpoint.begin(request).to_dict()},
                      ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")


def export_parquet(factory, request, checkpoint, work_dir, publish, *,
                   max_rows=MAX_FILE_ROWS, row_group_rows=MAX_ROW_GROUP_ROWS, max_bytes=MAX_FILE_BYTES):
    """Write one bounded file, then let the application commit receipt + position.

    Only a successful complete range and closed Parquet writer invokes
    publish(before, after, artifact). That callback owns the durable external
    output/checkpoint transaction. No local schema inference, pandas conversion,
    whole-Dataset table, or physical object listing occurs.
    """
    if (not isinstance(request, DatasetRangeRequest) or not isinstance(checkpoint, DatasetRangeCheckpoint)
            or type(max_rows) is not int or not 0 < max_rows <= MAX_FILE_ROWS
            or type(row_group_rows) is not int or not 0 < row_group_rows <= MAX_ROW_GROUP_ROWS
            or type(max_bytes) is not int or not 0 < max_bytes <= MAX_FILE_BYTES):
        raise ValueError("An exact ordered range and positive bounded Parquet budgets are required")
    remaining = checkpoint.remaining_request(request)
    if remaining is None:
        return checkpoint
    part = replace(remaining, stop=min(remaining.stop, remaining.start + max_rows))
    footer = _footer(part)
    with tempfile.TemporaryDirectory(prefix=".dataset-parquet-", dir=work_dir) as stage:
        artifact = Path(stage) / "data.parquet"
        schema = None
        groups = 0
        position = part.start
        with artifact.open("wb", buffering=0) as target:
            with pa.PythonFile(_BoundedOutput(target, max_bytes), mode="w") as output:
                writer = None
                try:
                    with iter_dataset_range(factory, part) as batches:
                        for start, stop, batch in batches:
                            if start != position or stop - start != batch.num_rows:
                                raise ValueError("Parquet batch differs from its exact Dataset ordinal interval")
                            if writer is None:
                                schema = batch.schema
                                if FOOTER_KEY in (schema.metadata or {}):
                                    raise ValueError("Source schema already uses the publication footer key")
                                writer = pq.ParquetWriter(output, schema, version="2.6", compression="zstd",
                                                          use_compliant_nested_type=False)
                                writer.add_key_value_metadata({FOOTER_KEY: footer})
                            elif not batch.schema.equals(schema, check_metadata=True):
                                raise ValueError("Parquet source schema changed between exact Dataset batches")
                            groups += (batch.num_rows + row_group_rows - 1) // row_group_rows
                            if groups > MAX_ROW_GROUPS:
                                raise ValueError("Parquet metadata exceeds its row-group budget; choose fewer rows")
                            writer.write_batch(batch, row_group_size=row_group_rows)
                            position = stop
                            del batch
                finally:
                    if writer is not None:
                        writer.close()
            os.fsync(target.fileno())
        if position != part.stop or schema is None:
            raise ValueError("Parquet file did not cover its exact assigned interval")
        # Independently reopen the completed file's typed schema and row-group
        # inventory before its receipt becomes visible to the application.
        with pq.ParquetFile(artifact) as reader:
            metadata = reader.metadata
            if (metadata.num_rows != part.stop - part.start or metadata.num_row_groups != groups
                    or metadata.metadata.get(FOOTER_KEY) != footer
                    or not reader.schema_arrow.equals(schema, check_metadata=True)):
                raise ValueError("Completed Parquet metadata differs from the selected Dataset interval or schema")
        digest = hashlib.sha256()
        size = 0
        with artifact.open("rb") as source:
            for chunk in iter(lambda: source.read(COPY_WINDOW), b""):
                size += len(chunk)
                digest.update(chunk)
        if not 0 < size <= max_bytes:
            raise ValueError("Completed Parquet file exceeds the encoded byte budget")
        candidate = checkpoint.advance(part.start, part.stop)
        publish(checkpoint, candidate, ParquetArtifact(artifact, part.start, part.stop, size,
                                                       digest.hexdigest(), groups))
    return candidate


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", required=True, help="catalog.schema.name")
    parser.add_argument("--version", required=True, type=int)
    parser.add_argument("--column", required=True, action="append")
    parser.add_argument("--start", type=int, default=0)
    parser.add_argument("--stop", type=int)
    parser.add_argument("--checkpoint", type=Path, help="Previously application-committed checkpoint JSON")
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--max-rows", type=int, default=MAX_FILE_ROWS)
    parser.add_argument("--row-group-rows", type=int, default=MAX_ROW_GROUP_ROWS)
    parser.add_argument("--max-bytes", type=int, default=MAX_FILE_BYTES)
    args = parser.parse_args()
    name = args.dataset.split(".")
    if len(name) != 3 or not all(name):
        parser.error("Choose a qualified Dataset name")
    args.output_dir.mkdir(parents=True, exist_ok=True)

    def connect():
        return Client(os.environ["PANGROVA_URL"], token=os.environ.get("PANGROVA_TOKEN"),
                      username=os.environ.get("PANGROVA_USERNAME"), password=os.environ.get("PANGROVA_PASSWORD"),
                      ca_file=os.environ.get("PANGROVA_REST_CA"), flight_ca_file=os.environ.get("PANGROVA_FLIGHT_CA"),
                      flight_certificate_file=os.environ.get("PANGROVA_FLIGHT_CERT"),
                      flight_key_file=os.environ.get("PANGROVA_FLIGHT_KEY"), max_batch_rows=8192,
                      max_batch_bytes=8 * 1024 * 1024)

    with connect() as client:
        manifest = get_materialized_dataset_manifest(client, *name, args.version)
    if not manifest.row_count and args.start == 0 and args.stop is None and args.checkpoint is None:
        print("Empty ordered Dataset: no Parquet file or new read")
        return
    request = DatasetRangeRequest(manifest, args.start, manifest.row_count if args.stop is None else args.stop,
                                  tuple(args.column))
    checkpoint = (DatasetRangeCheckpoint.from_dict(json.loads(args.checkpoint.read_text(encoding="utf-8")))
                  if args.checkpoint else DatasetRangeCheckpoint.begin(request))
    files = []

    def publish(before, after, artifact):
        # A content-addressed candidate is immutable. Encoder versions/Flight
        # batch boundaries may produce a different valid candidate on replay.
        # The application must choose one receipt and commit it with its cursor.
        target = args.output_dir / f"{artifact.sha256}.parquet"
        try:
            os.link(artifact.path, target)
        except FileExistsError:
            with target.open("rb") as source:
                digest = hashlib.sha256()
                for chunk in iter(lambda: source.read(COPY_WINDOW), b""):
                    digest.update(chunk)
            if target.stat().st_size != artifact.size or digest.hexdigest() != artifact.sha256:
                raise ValueError("Existing content-addressed output differs from its receipt")
        directory = os.open(args.output_dir, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        files.append({"path": target.name, "sha256": artifact.sha256, "size": artifact.size,
                      "start": before.next_position, "stop": after.next_position, "row_groups": artifact.row_groups})

    result = export_parquet(connect, request, checkpoint, args.output_dir, publish, max_rows=args.max_rows,
                            row_group_rows=args.row_group_rows, max_bytes=args.max_bytes)
    print(json.dumps({"checkpoint": result.to_dict(), "files": files}, sort_keys=True, separators=(",", ":")))


if __name__ == "__main__":
    main()
