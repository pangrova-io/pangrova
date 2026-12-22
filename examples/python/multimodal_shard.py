"""Export one immutable materialized Dataset interval as an external multimodal TAR shard.

The application defines COLUMNS in its published ordered Dataset. Each sample
has an inline UTF-8 caption and an exact conditional FILE version of its
image, document, audio or video, with the original content digest. This is an application-owned
WebDataset-style shard layout, not a server-side export format or trainer.
Only the application owns shard publication and its consumption checkpoint.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, replace
import hashlib
import io
import json
import os
from pathlib import Path
import re
import tarfile
import tempfile

from pangrova import Client
from pangrova.dataset import DatasetRangeCheckpoint, DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest, iter_dataset_range
from pangrova.files import FileClient, FileLocation, FileSpace, FileVersion

COLUMNS = ("sample_id", "caption", "media_path", "media_version", "media_size",
           "media_etag", "media_sha256", "media_type")
LAYOUT = "ordinal-caption-media-tar-v1"
COPY_WINDOW = 64 * 1024
MAX_CAPTION_BYTES = 1024 * 1024
MAX_SHARD_BYTES = 512 * 1024 * 1024
MAX_SHARD_SAMPLES = 4096
MEDIA_EXTENSIONS = {"image/png": "png", "image/jpeg": "jpg", "text/plain": "document.txt",
                    "application/pdf": "pdf", "video/mp4": "mp4", "audio/wav": "wav"}


@dataclass(frozen=True)
class ShardArtifact:
    """Private verified artifact, valid only during the application publication callback."""

    path: Path
    start: int
    stop: int
    bytes: int
    sha256: str


def _space_value(space):
    return {"kind": space.kind, "catalog": space.catalog, "schema": space.schema, "space": space.space}


def _record_bytes(size):
    return tarfile.BLOCKSIZE + ((size + tarfile.BLOCKSIZE - 1) // tarfile.BLOCKSIZE) * tarfile.BLOCKSIZE


def _archive_bytes(records):
    return ((records + 2 * tarfile.BLOCKSIZE + tarfile.RECORDSIZE - 1)
            // tarfile.RECORDSIZE) * tarfile.RECORDSIZE


def _member(name, size):
    # Fixed short ordinal names, zero timestamp/owner, no filesystem pathname
    # metadata. USTAR headers are deterministic and require no extended records.
    info = tarfile.TarInfo(name)
    info.size = size
    info.mode = 0o644
    return info


class _SequentialMedia:
    """Adapt the existing joined FILE chunk stream for TAR's exact bounded reads."""

    def __init__(self, chunks):
        self.chunks = iter(chunks)
        self.pending = memoryview(b"")
        self.digest = hashlib.sha256()
        self.count = 0

    def read(self, size):
        if type(size) is not int or not 0 <= size <= COPY_WINDOW:
            raise ValueError("TAR media copy exceeds its read window")
        output = bytearray(size)
        copied = 0
        while copied < size:
            if not self.pending:
                chunk = next(self.chunks, None)
                if chunk is None:
                    break
                if not chunk:
                    raise ValueError("FILE media stream made no progress")
                self.pending = memoryview(chunk)
            width = min(size - copied, len(self.pending))
            output[copied:copied + width] = self.pending[:width]
            self.pending = self.pending[width:]
            copied += width
        result = bytes(memoryview(output)[:copied])
        self.digest.update(result)
        self.count += len(result)
        return result

    def finish(self, size, expected_sha256):
        if (self.pending or next(self.chunks, None) is not None or self.count != size
                or self.digest.hexdigest() != expected_sha256):
            raise ValueError("TAR media differs from its original FILE size or SHA-256")


def _sample(space, manifest, ordinal, row):
    sample_id, caption, path, version, size, etag, expected, mime = row
    if (not isinstance(sample_id, str) or not sample_id or len(sample_id.encode("utf-8")) > 1024
            or not isinstance(caption, str) or not isinstance(mime, str) or mime not in MEDIA_EXTENSIONS
            or not isinstance(expected, str) or re.fullmatch("[0-9a-f]{64}", expected) is None
            or type(size) is not int or not 0 < size <= MAX_SHARD_BYTES):
        raise ValueError("Invalid multimodal sample descriptor")
    text = caption.encode("utf-8")
    if len(text) > MAX_CAPTION_BYTES:
        raise ValueError("Sample caption exceeds its byte budget")
    source = FileVersion(FileLocation(space.kind, space.catalog, space.schema, space.space, path),
                         version, size, etag)
    metadata = json.dumps({
        "layout": LAYOUT, "ordinal": ordinal, "sample_id": sample_id,
        "dataset": {"catalog": manifest.catalog, "schema": manifest.schema, "name": manifest.name,
                    "version": manifest.version, "manifest_sha256": manifest.manifest_sha256},
        "media": {"space": _space_value(space), "path": source.location.path, "version": source.version,
                  "size": source.size, "etag": source.etag, "sha256": expected, "mime_type": mime},
        "caption_sha256": hashlib.sha256(text).hexdigest(),
    }, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return text, source, expected, MEDIA_EXTENSIONS[mime], metadata


def _digest_file(path):
    digest = hashlib.sha256()
    count = 0
    with path.open("rb") as source:
        for block in iter(lambda: source.read(COPY_WINDOW), b""):
            digest.update(block)
            count += len(block)
    return count, digest.hexdigest()


def export_shard(factory, files, space, checkpoint, request, work_dir, publish, *,
                 max_samples=128, max_shard_bytes=MAX_SHARD_BYTES):
    """Build one deterministic, bounded shard and hand it to the application.

    publish(before, after, artifact) must durably commit the output receipt and
    its application-owned checkpoint before returning. If it fails, reload the
    application's state; no checkpoint advances automatically. The original
    FILE space, layout and immutable Dataset assignment are job identity.
    """
    if (not isinstance(request, DatasetRangeRequest) or request.columns != COLUMNS
            or not isinstance(checkpoint, DatasetRangeCheckpoint)
            or type(max_samples) is not int or not 0 < max_samples <= MAX_SHARD_SAMPLES
            or type(max_shard_bytes) is not int or not tarfile.RECORDSIZE <= max_shard_bytes <= MAX_SHARD_BYTES):
        raise ValueError("An exact multimodal range and positive bounded shard budget are required")
    remaining = checkpoint.remaining_request(request)
    if remaining is None:
        return checkpoint
    shard = replace(remaining, stop=min(remaining.stop, remaining.start + max_samples))
    with tempfile.TemporaryDirectory(prefix=".multimodal-shard-", dir=work_dir) as stage:
        archive = Path(stage) / "samples.tar"
        records = 0
        position = shard.start
        with tarfile.open(archive, "w", format=tarfile.USTAR_FORMAT, copybufsize=COPY_WINDOW) as output:
            with iter_dataset_range(factory, shard) as batches:
                for start, _, batch in batches:
                    for ordinal, row in enumerate(zip(*(batch.column(name) for name in COLUMNS)), start):
                        if ordinal != position:
                            raise ValueError("TAR sample ordinal differs from the exact Dataset interval")
                        text, source, expected, extension, metadata = _sample(
                            space, shard.manifest, ordinal, tuple(value.as_py() for value in row))
                        records += sum(_record_bytes(size) for size in (len(text), source.size, len(metadata)))
                        if _archive_bytes(records) > max_shard_bytes:
                            raise ValueError("Selected shard exceeds its byte budget; choose fewer samples")
                        stem = f"{ordinal:020d}"
                        output.addfile(_member(stem + ".txt", len(text)), io.BytesIO(text))
                        # Sequential external export obtains one exact FILE read,
                        # without per-window grants or a whole media allocation.
                        with files.open_range(source) as chunks:
                            reader = _SequentialMedia(chunks)
                            output.addfile(_member(stem + "." + extension, source.size), reader)
                            reader.finish(source.size, expected)
                        output.addfile(_member(stem + ".json", len(metadata)), io.BytesIO(metadata))
                        position += 1
        if position != shard.stop:
            raise ValueError("TAR shard did not cover its exact assigned interval")
        count, sha256 = _digest_file(archive)
        if count != _archive_bytes(records) or count > max_shard_bytes:
            raise ValueError("Completed TAR bytes differ from the bounded planned record extent")
        with archive.open("rb") as source:
            os.fsync(source.fileno())
        candidate = checkpoint.advance(shard.start, shard.stop)
        publish(checkpoint, candidate, ShardArtifact(archive, shard.start, shard.stop, count, sha256))
    return candidate


def local_shard_publisher(directory, identity, receipts):
    """Single application writer; publish deterministic immutable local TAR files.

    The printed state is not automatically committed with filesystem output.
    A replay of an unpublished cursor can reuse only byte-identical output.
    """
    job = hashlib.sha256(json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    def publish(before, after, artifact):
        target = directory / f"{job}-{artifact.start:020d}-{artifact.stop:020d}.tar"
        try:
            os.link(artifact.path, target)
        except FileExistsError:
            if _digest_file(target) != (artifact.bytes, artifact.sha256):
                raise ValueError("Existing application shard differs from exact replay")
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        receipts.append({"path": target.name, "bytes": artifact.bytes, "sha256": artifact.sha256,
                         "start": before.next_position, "stop": after.next_position})
    return publish


def qualified(text):
    parts = text.split(".")
    if len(parts) != 3 or not all(parts):
        raise argparse.ArgumentTypeError("Use three qualified name parts")
    return parts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", required=True, type=qualified)
    parser.add_argument("--version", required=True, type=int)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--stage", type=qualified)
    group.add_argument("--volume", type=qualified)
    parser.add_argument("--worker-origin", required=True, action="append")
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--checkpoint", type=Path, help="Previously printed application state JSON")
    parser.add_argument("--partitions", type=int, default=1)
    parser.add_argument("--partition", type=int, default=0)
    parser.add_argument("--max-samples", type=int, default=128)
    parser.add_argument("--max-shard-bytes", type=int, default=MAX_SHARD_BYTES)
    args = parser.parse_args()
    if not 0 <= args.partition < args.partitions:
        parser.error("Partition must be inside a positive fixed partition count")
    args.output_dir.mkdir(parents=True, exist_ok=True)

    def connect():
        return Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"],
                      ca_file=os.environ.get("PANGROVA_REST_CA"), flight_ca_file=os.environ.get("PANGROVA_FLIGHT_CA"),
                      flight_certificate_file=os.environ.get("PANGROVA_FLIGHT_CERT"),
                      flight_key_file=os.environ.get("PANGROVA_FLIGHT_KEY"), max_batch_rows=2048,
                      max_batch_bytes=8 * 1024 * 1024)

    space = FileSpace("stages" if args.stage else "volumes", *(args.stage or args.volume))
    with connect() as client:
        manifest = get_materialized_dataset_manifest(client, *args.dataset, args.version)
        if not set(COLUMNS).issubset(manifest.columns):
            raise ValueError("Dataset lacks required multimodal descriptor columns")
        request = (DatasetRangeRequest(manifest, 0, manifest.row_count, COLUMNS).partition(
            args.partition, args.partitions) if manifest.row_count else None)
        if request is None:
            if args.checkpoint is not None:
                raise ValueError("Active checkpoint does not have a current assigned range")
            return
        initial = DatasetRangeCheckpoint.begin(request)
        identity = {"layout": LAYOUT, "space": _space_value(space), "range": initial.to_dict(),
                    "max_samples": args.max_samples, "max_shard_bytes": args.max_shard_bytes}
        checkpoint = initial
        if args.checkpoint is not None:
            with args.checkpoint.open("rb") as saved:
                raw = json.load(saved)
            if type(raw) is not dict or raw.get("identity") != identity or "checkpoint" not in raw:
                raise ValueError("Saved application checkpoint differs from its FILE space, layout or assignment")
            checkpoint = DatasetRangeCheckpoint.from_dict(raw["checkpoint"])
        files = FileClient(client, worker_origins=args.worker_origin, ca_file=os.environ.get("PANGROVA_FILE_CA"),
                           chunk_bytes=COPY_WINDOW)
        receipts = []
        result = export_shard(connect, files, space, checkpoint, request, args.output_dir,
                              local_shard_publisher(args.output_dir, identity, receipts),
                              max_samples=args.max_samples, max_shard_bytes=args.max_shard_bytes)
        print(json.dumps({"identity": identity, "checkpoint": result.to_dict(), "shards": receipts},
                         sort_keys=True, separators=(",", ":")))


if __name__ == "__main__":
    main()
