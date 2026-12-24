"""Read synchronized RGB/depth frames from an explicitly versioned Training Dataset.

The application's materialized Dataset contains the scalar COLUMNS below. Each row
points to one packed frame in a caller-selected Stage or Volume: width*height RGB8
pixels in row-major order, followed by the same number of little-endian uint16
depths (mm). An ingest application records offsets, SHA-256 and the original FILE
version/ETag from the upload or HEAD receipt. This raw layout is an example, not a
Pangrova storage format. Timestamp is the producer's synchronized time in ns.

The media object must remain available at that version. Publishing its descriptor
does not pin external bytes or grant access. Replacement fails the conditional
read; never resolve the path as "latest" or dereference a managed FILE URI here.

Example (install pangrova[arrow], set PANGROVA_URL and PANGROVA_TOKEN):
  python rgbd_episode.py --dataset lake.training.frames --version 7 \
      --volume lake.robot.media --worker-origin https://worker.example:8081
"""

import argparse
from contextlib import contextmanager
from dataclasses import dataclass, replace
import hashlib
import os
import re
import struct

from pangrova import Client
from pangrova.dataset import DatasetRangeCheckpoint, DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest, iter_dataset_range
from pangrova.files import FileClient, FileLocation, FileSpace, FileVersion
from rgbd_metadata import nonnegative_i64

COLUMNS = ("episode_id", "timestamp_ns", "width", "height", "object_path", "object_version",
           "object_size", "object_etag", "frame_offset", "frame_sha256")
MAX_FRAME_BYTES = 16 * 1024 * 1024
FRAME_LAYOUT = "packed-rgb8-depth-u16le-v1"


@dataclass(frozen=True)
class RGBDFrame:
    episode_id: str
    timestamp_ns: int
    width: int
    height: int
    rgb8: memoryview
    depth_mm_le: memoryview


def read_frame(files, space, episode, timestamp, width, height, path, version, size, etag, offset, sha256):
    if (not isinstance(episode, str) or not episode or not nonnegative_i64(timestamp)
            or type(width) is not int or type(height) is not int or min(width, height) <= 0
            or not isinstance(sha256, str) or re.fullmatch("[0-9a-f]{64}", sha256) is None):
        raise ValueError("Invalid RGB-D observation metadata")
    source = FileVersion(FileLocation(space.kind, space.catalog, space.schema, space.space, path),
                         version, size, etag)
    pixels = width * height
    length = 5 * pixels
    if length > MAX_FRAME_BYTES or type(offset) is not int or not 0 <= offset <= size - length:
        raise ValueError("RGB-D frame exceeds object or frame budget")
    frame = memoryview(bytearray(length))
    copied = 0
    digest = hashlib.sha256()
    with files.open_range(source, start=offset, stop=offset + length) as chunks:
        for chunk in chunks:
            end = copied + len(chunk)
            if end > length:
                raise ValueError("RGB-D stream exceeded its declared extent")
            frame[copied:end] = chunk
            digest.update(chunk)
            copied = end
    if copied != length or digest.hexdigest() != sha256:
        raise ValueError("RGB-D frame length or SHA-256 mismatch")
    view = frame.toreadonly()
    return RGBDFrame(episode, timestamp, width, height, view[:3 * pixels], view[3 * pixels:])


def numpy_planes(frame: RGBDFrame):
    """Optional external NumPy views; no media copy, model, or SDK dependency.

    The returned arrays retain this frame's bounded allocation and are read-only.
    An external decoder or trainer chooses its own writable tensor conversion.
    """
    import numpy as np

    rgb = np.frombuffer(frame.rgb8, dtype=np.uint8).reshape(frame.height, frame.width, 3)
    depth = np.frombuffer(frame.depth_mm_le, dtype="<u2").reshape(frame.height, frame.width)
    return rgb, depth


@contextmanager
def frames_in_range(factory, files, space, request):
    """Yield caller-selected immutable global ordinals and their verified media."""
    if not isinstance(request, DatasetRangeRequest) or request.columns != COLUMNS:
        raise ValueError("An exact materialized RGB-D descriptor range is required")
    with iter_dataset_range(factory, request) as batches:
        def stream():
            for start, _, batch in batches:
                for ordinal, row in enumerate(zip(*(batch.column(name) for name in COLUMNS)), start):
                    frame = read_frame(files, space, *(value.as_py() for value in row))
                    try:
                        yield ordinal, frame
                    finally:
                        del frame
        rows = stream()
        try:
            yield rows
        finally:
            rows.close()


@contextmanager
def frames(factory, files, space, manifest):
    """Hold one descriptor batch and one frame at a time if the caller releases consumed frames."""
    if not set(COLUMNS).issubset(manifest.columns):
        raise ValueError("Dataset lacks required RGB-D descriptor columns")
    if not manifest.row_count:
        yield iter(())
        return
    request = DatasetRangeRequest(manifest, 0, manifest.row_count, COLUMNS)
    with frames_in_range(factory, files, space, request) as indexed:
        rows = (frame for _, frame in indexed)
        try:
            yield rows
        finally:
            rows.close()


def consume_frame_range(factory, files, space, checkpoint, request, transaction, *, frame_budget):
    """Consume at most one caller-selected frame budget from a saved range.

    Request only the exact bounded descriptor extent for this invocation and
    drain it through successful terminal EOF. The application transaction
    receives the original and proposed immutable ordinal checkpoint and yields
    a sink (ordinal, frame). It must commit output and checkpoint together;
    reading or decoding never advances it.
    The application also persists its fixed FileSpace and FRAME_LAYOUT as part
    of its job identity. No training state, shuffle, or automatic retry lives
    in Pangrova. Restore the application's saved checkpoint after a failure.
    """
    if (type(frame_budget) is not int or frame_budget <= 0
            or not isinstance(checkpoint, DatasetRangeCheckpoint)
            or not isinstance(request, DatasetRangeRequest) or request.columns != COLUMNS):
        raise ValueError("An exact RGB-D range, checkpoint and positive frame budget are required")
    remaining = checkpoint.remaining_request(request)
    if remaining is None:
        return checkpoint
    # Every retained row is one synchronized frame. Request only this invocation's
    # exact consumption extent, rather than abandoning a larger admitted read
    # after the last allowed frame. Do not replace the application's full
    # immutable checkpoint assignment with this transient read interval.
    portion = replace(remaining, stop=min(remaining.stop, remaining.start + frame_budget))
    with frames_in_range(factory, files, space, portion) as indexed:
        for ordinal, frame in indexed:
            candidate = checkpoint.advance(ordinal, ordinal + 1)
            consumed = False
            with transaction(checkpoint, candidate) as sink:
                sink(ordinal, frame)
                consumed = True
            if not consumed:
                raise RuntimeError("Application transaction did not finish consuming the frame")
            checkpoint = candidate
            del frame
    return checkpoint


def qualified(text):
    names = text.split(".")
    if len(names) != 3 or not all(names):
        raise argparse.ArgumentTypeError("Use three qualified name parts")
    return names


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", required=True, type=qualified)
    parser.add_argument("--version", required=True, type=int)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--stage", type=qualified)
    group.add_argument("--volume", type=qualified)
    parser.add_argument("--worker-origin", action="append", required=True)
    parser.add_argument("--partitions", type=int, default=1, help="Fixed number of application-assigned ordinal slots")
    parser.add_argument("--partition", type=int, default=0, help="This consumer's global ordinal slot")
    args = parser.parse_args()
    if not 0 <= args.partition < args.partitions:
        parser.error("Partition must be inside a positive fixed partition count")

    def connect():
        return Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"],
                      ca_file=os.environ.get("PANGROVA_REST_CA"), flight_ca_file=os.environ.get("PANGROVA_FLIGHT_CA"),
                      flight_certificate_file=os.environ.get("PANGROVA_FLIGHT_CERT"),
                      flight_key_file=os.environ.get("PANGROVA_FLIGHT_KEY"), max_batch_rows=2048,
                      max_batch_bytes=8 * 1024 * 1024)

    space = FileSpace("stages" if args.stage else "volumes", *(args.stage or args.volume))
    with connect() as client:
        manifest = get_materialized_dataset_manifest(client, *args.dataset, args.version)
        files = FileClient(client, worker_origins=args.worker_origin, ca_file=os.environ.get("PANGROVA_FILE_CA"))
        if not set(COLUMNS).issubset(manifest.columns):
            raise ValueError("Dataset lacks required RGB-D descriptor columns")
        if not manifest.row_count:
            return
        request = DatasetRangeRequest(manifest, 0, manifest.row_count, COLUMNS).partition(
            args.partition, args.partitions)
        if request is None:
            return
        with frames_in_range(connect, files, space, request) as rows:
            for ordinal, frame in rows:
                # Optional external numpy_planes(frame) exposes the same bounded allocation.
                pixel = (frame.height // 2) * frame.width + frame.width // 2
                rgb = tuple(frame.rgb8[3 * pixel:3 * pixel + 3])
                depth = struct.unpack_from("<H", frame.depth_mm_le, 2 * pixel)[0]
                print(ordinal, frame.episode_id, frame.timestamp_ns, rgb, depth)
                del frame


if __name__ == "__main__":
    main()
