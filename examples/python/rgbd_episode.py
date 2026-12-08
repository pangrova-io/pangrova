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
from dataclasses import dataclass
import hashlib
import os
import re
import struct

from pangrova import Client
from pangrova.dataset import DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest, iter_dataset_range
from pangrova.files import FileClient, FileLocation, FileSpace, FileVersion

COLUMNS = ("episode_id", "timestamp_ns", "width", "height", "object_path", "object_version",
           "object_size", "object_etag", "frame_offset", "frame_sha256")
MAX_FRAME_BYTES = 16 * 1024 * 1024


@dataclass(frozen=True)
class RGBDFrame:
    episode_id: str
    timestamp_ns: int
    width: int
    height: int
    rgb8: memoryview
    depth_mm_le: memoryview


def read_frame(files, space, episode, timestamp, width, height, path, version, size, etag, offset, sha256):
    if (not isinstance(episode, str) or not episode or type(timestamp) is not int or timestamp < 0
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
            frame[copied:end] = chunk
            digest.update(chunk)
            copied = end
    if copied != length or digest.hexdigest() != sha256:
        raise ValueError("RGB-D frame length or SHA-256 mismatch")
    view = frame.toreadonly()
    return RGBDFrame(episode, timestamp, width, height, view[:3 * pixels], view[3 * pixels:])


@contextmanager
def frames(factory, files, space, manifest):
    """Hold one descriptor batch and one frame at a time if the caller releases consumed frames."""
    if not set(COLUMNS).issubset(manifest.columns):
        raise ValueError("Dataset lacks required RGB-D descriptor columns")
    if not manifest.row_count:
        yield iter(())
        return
    request = DatasetRangeRequest(manifest, 0, manifest.row_count, COLUMNS)
    with iter_dataset_range(factory, request) as batches:
        def stream():
            for _, _, batch in batches:
                for row in zip(*(batch.column(name) for name in COLUMNS)):
                    yield read_frame(files, space, *(value.as_py() for value in row))
        rows = stream()
        try:
            yield rows
        finally:
            rows.close()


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
    args = parser.parse_args()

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
        with frames(connect, files, space, manifest) as rows:
            for frame in rows:
                # A caller may expose the same two bounded planes as NumPy/PyTorch tensors.
                pixel = (frame.height // 2) * frame.width + frame.width // 2
                rgb = tuple(frame.rgb8[3 * pixel:3 * pixel + 3])
                depth = struct.unpack_from("<H", frame.depth_mm_le, 2 * pixel)[0]
                print(frame.episode_id, frame.timestamp_ns, rgb, depth)
                del frame


if __name__ == "__main__":
    main()
