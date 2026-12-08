"""Dataset Arrow Flight + file-backed HTTP ranges; not a deployed Pangrova Worker."""

from dataclasses import replace
import hashlib
from pathlib import Path
import struct
import sys
import tempfile
from threading import Thread
import unittest

import pyarrow as pa
import pyarrow.flight as flight

from pangrova import Client, PangrovaError
from pangrova.dataset_client import get_materialized_dataset_manifest
from pangrova.files import FileClient, FileLocation, FileSpace
from test_client import coordinator
from test_dataset_client import FixtureRest
from test_seekable_file import SparseRangeFixture

EXAMPLES = Path(__file__).resolve().parents[3] / "examples/python"
sys.path.insert(0, str(EXAMPLES))
try:
    from rgbd_episode import COLUMNS, MAX_FRAME_BYTES, frames, read_frame
finally:
    sys.path.remove(str(EXAMPLES))


class DescriptorFlight(flight.FlightServerBase):
    def __init__(self, rows):
        super().__init__(location="grpc://127.0.0.1:0")
        self.rows = rows
        self.calls = []

    def do_get(self, context, ticket):
        prefix, start, stop = ticket.ticket.decode().split(":")
        if prefix != "fixture-range-ticket":
            raise ValueError("Unexpected ticket")
        bounds = int(start), int(stop)
        self.calls.append(bounds)
        table = pa.Table.from_pylist(self.rows[slice(*bounds)])
        return flight.RecordBatchStream(table)


class RGBDEpisodeTest(unittest.TestCase):
    def test_dataset_and_file_streams_deliver_synchronized_planes_across_pages(self):
        space = FileSpace("volumes", "lake", "robot", "sensors")
        location = FileLocation("volumes", "lake", "robot", "sensors", "arm01/front.rgbd")
        # Real row-major RGB8 and 16-bit depths. A recording contains an opaque
        # header and footer; neither is part of any selected observation.
        colors = [bytes([20 + i, 40, 60, 80, 100, 120]) for i in range(3)]
        depths = [struct.pack("<HH", 1000 + i, 2050 + i) for i in range(3)]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "front.rgbd"
            path.write_bytes(b"HEADER" + b"".join(a + b for a, b in zip(colors, depths)) + b"END")
            store = SparseRangeFixture(path, location)
            timestamps = [19_000_000_000_000_000 + i for i in range(3)]
            rows = [dict(zip(COLUMNS, ("arm01", timestamps[i], 2, 1, location.path, store.version,
                                       store.size, store.etag, 6 + i * 10,
                                       hashlib.sha256(colors[i] + depths[i]).hexdigest()))) for i in range(3)]
            server = DescriptorFlight(rows)
            thread = Thread(target=server.serve)
            thread.start()
            self.addCleanup(thread.join)
            self.addCleanup(server.shutdown)
            rest = FixtureRest(server)
            self.addCleanup(rest.close)
            rest.manifest["columns"] = list(COLUMNS)
            rest.segments = [(0, 2, 48 << 20), (2, 3, 48 << 20)]
            with rest.client() as client:
                manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
            with store.worker() as origin, coordinator(store.coordinator(origin)) as url:
                with Client(url, allow_insecure=True) as client:
                    files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                    with frames(rest.client, files, space, manifest) as stream:
                        actual = [(f.episode_id, f.timestamp_ns, bytes(f.rgb8), bytes(f.depth_mm_le),
                                   f.rgb8.readonly, f.depth_mm_le.readonly) for f in stream]
                    self.assertEqual(actual, list(zip(["arm01"] * 3, timestamps, colors, depths, [True] * 3, [True] * 3)))
                    self.assertEqual(server.calls, [(0, 2), (2, 3)])
                    self.assertEqual(store.ranges, [(6, 16), (16, 26), (26, 36)])
                    self.assertEqual(store.bytes_served, 30)
                    self.assertEqual(rest.range_observations, [("fixture-read-1", "FINISHED"),
                                                               ("fixture-read-2", "FINISHED")])
                    # Same path and size are not sufficient after replacement.
                    store.version = "new-version"
                    with self.assertRaises(PangrovaError):
                        read_frame(files, space, *rows[0].values())
                    self.assertEqual(store.bytes_served, 30)
                    store.version = rows[0]["object_version"]
                    corrupt = rows[0] | {"frame_sha256": "f" * 64}
                    with self.assertRaisesRegex(ValueError, "SHA-256"):
                        read_frame(files, space, *corrupt.values())
                    with frames(rest.client, files, space, replace(manifest, row_count=0)) as stream:
                        self.assertEqual(list(stream), [])
                    self.assertEqual(server.calls, [(0, 2), (2, 3)])

    def test_invalid_extents_rejected_before_io(self):
        space = FileSpace("stages", "lake", "robot", "recordings")
        row = dict(zip(COLUMNS, ("unit7", 0, 2, 1, "rgbd/data.bin", "v1", 10, None, 0, "0" * 64)))
        for changes in ({"width": MAX_FRAME_BYTES}, {"height": -1}, {"frame_offset": 1}, {"timestamp_ns": None}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                read_frame(None, space, *(row | changes).values())


if __name__ == "__main__":
    unittest.main()
