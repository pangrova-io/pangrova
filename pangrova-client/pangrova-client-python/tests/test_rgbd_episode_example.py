"""Dataset Arrow Flight + file-backed HTTP ranges; not a deployed Pangrova Worker."""

from contextlib import contextmanager
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import sqlite3
import struct
import sys
import tempfile
from threading import Thread
import unittest

import pyarrow as pa
import pyarrow.flight as flight

from pangrova import Client, PangrovaError
from pangrova.dataset import DatasetRangeCheckpoint, DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest
from pangrova.files import FileClient, FileLocation, FileSpace
from test_client import coordinator
from test_dataset_client import FixtureRest
from test_seekable_file import SparseRangeFixture

EXAMPLES = Path(__file__).resolve().parents[3] / "examples/python"
sys.path.insert(0, str(EXAMPLES))
try:
    from rgbd_episode import (COLUMNS, FRAME_LAYOUT, MAX_FRAME_BYTES, consume_frame_range,
                              frames, read_frame)
finally:
    sys.path.remove(str(EXAMPLES))


class DescriptorFlight(flight.FlightServerBase):
    def __init__(self, rows):
        self.endpoint_host = "127.0.0.1"
        self.endpoint_protocol = "grpc"
        super().__init__(location=f"{self.endpoint_protocol}://{self.endpoint_host}:0")
        # This tiny fixed server fixture owns its Arrow descriptor table before
        # the consumer's memory measurement. The first Arrow conversion may
        # initialize PyArrow's optional dependencies; cold server startup is
        # not part of the client's bounded media streaming allocation.
        self.table = pa.Table.from_pylist(rows)
        self.calls = []

    def do_get(self, context, ticket):
        prefix, start, stop = ticket.ticket.decode().split(":")
        if prefix != "fixture-range-ticket":
            raise ValueError("Unexpected ticket")
        bounds = int(start), int(stop)
        self.calls.append(bounds)
        return flight.RecordBatchStream(self.table.slice(bounds[0], bounds[1] - bounds[0]))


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

    def consumer_planes(self, frame, ordinal):
        self.assertTrue(frame.rgb8.readonly)
        self.assertTrue(frame.depth_mm_le.readonly)
        self.assertEqual(struct.unpack("<HH", frame.depth_mm_le), (5000 + ordinal, 65530 + ordinal))
        return bytes(frame.rgb8), bytes(frame.depth_mm_le)

    def test_explicit_ordinal_partition_resumes_frame_consumption_from_durable_checkpoint(self):
        space = FileSpace("volumes", "lake", "robot", "sensors")
        location = FileLocation(space.kind, space.catalog, space.schema, space.space, "camera/front.rgbd")
        # Synthetic independent observations at exact nanosecond timestamps,
        # including values beyond float64's integer precision.
        count = 6
        colors = [bytes([i + 1, i + 11, i + 21, i + 31, i + 41, i + 51]) for i in range(count)]
        depths = [struct.pack("<HH", 5000 + i, 65530 + i) for i in range(count)]
        timestamps = [19_000_000_000_000_000 + i for i in range(count)]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "front.rgbd"
            path.write_bytes(b"HEADER" + b"".join(a + b for a, b in zip(colors, depths)) + b"END")
            store = SparseRangeFixture(path, location)
            descriptors = [dict(zip(COLUMNS, ("synthetic-episode", timestamps[i], 2, 1, location.path,
                                store.version, store.size, store.etag, 6 + i * 10,
                                hashlib.sha256(colors[i] + depths[i]).hexdigest()))) for i in range(count)]
            flight_server = DescriptorFlight(descriptors)
            thread = Thread(target=flight_server.serve)
            thread.start()
            self.addCleanup(thread.join)
            self.addCleanup(flight_server.shutdown)
            rest = FixtureRest(flight_server)
            self.addCleanup(rest.close)
            rest.manifest["columns"] = list(COLUMNS)
            rest.manifest["splitRowCounts"] = {"all": count}
            rest.segments = [(0, 5, 48 << 20), (5, 6, 48 << 20)]
            with rest.client() as client:
                manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
            request = DatasetRangeRequest(manifest, 0, count, COLUMNS).partition(1, 2)
            self.assertEqual((request.start, request.stop), (3, 6))
            # This SQLite database belongs to the consuming application. Its
            # output rows and confirmed cursor share one real transaction.
            database_path = Path(directory) / "consumer.db"
            identity = json.dumps([FRAME_LAYOUT, space.kind, space.catalog, space.schema, space.space])

            @contextmanager
            def database():
                connection = sqlite3.connect(database_path)
                try:
                    with connection:
                        yield connection
                finally:
                    connection.close()

            with database() as connection:
                connection.executescript("""
                    CREATE TABLE consumer_state (identity TEXT NOT NULL, checkpoint TEXT NOT NULL);
                    CREATE TABLE observations (ordinal INTEGER PRIMARY KEY, timestamp_ns INTEGER NOT NULL,
                        rgb BLOB NOT NULL, depth BLOB NOT NULL);
                """)
                connection.execute("INSERT INTO consumer_state VALUES (?, ?)",
                                   (identity, json.dumps(DatasetRangeCheckpoint.begin(request).to_dict())))

            def load():
                with database() as connection:
                    saved_identity, state = connection.execute("SELECT * FROM consumer_state").fetchone()
                    self.assertEqual(saved_identity, identity)
                    return DatasetRangeCheckpoint.from_dict(json.loads(state))

            @contextmanager
            def transaction(before, after):
                with database() as connection:
                    def consume(ordinal, frame):
                        rgb, depth = self.consumer_planes(frame, ordinal)
                        connection.execute("INSERT INTO observations VALUES (?, ?, ?, ?)",
                                           (ordinal, frame.timestamp_ns, rgb, depth))

                    yield consume
                    self.assertEqual(connection.execute(
                        "UPDATE consumer_state SET checkpoint = ? WHERE identity = ? AND checkpoint = ?",
                        (json.dumps(after.to_dict()), identity, json.dumps(before.to_dict()))).rowcount, 1)

            with store.worker() as origin, coordinator(store.coordinator(origin)) as url:
                with Client(url, allow_insecure=True) as client:
                    files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                    first = consume_frame_range(rest.client, files, space, load(), request,
                                                transaction, frame_budget=1)
                    self.assertEqual(first.next_position, 4)
                    self.assertEqual(first, load())
                    self.assertEqual(store.ranges, [(36, 46)])
                    self.assertEqual(flight_server.calls, [(3, 4)])
                    self.assertEqual(rest.range_observations, [("fixture-read-1", "FINISHED")])
                    self.assertEqual(rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-1"))
                # Fresh FILE client and a freshly deserialized durable checkpoint.
                with Client(url, allow_insecure=True) as client:
                    files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                    completed = consume_frame_range(rest.client, files, space, load(), request,
                                                    transaction, frame_budget=4)
                    self.assertTrue(completed.complete)
                    self.assertEqual(completed, load())
                    self.assertEqual(store.ranges, [(36, 46), (46, 56), (56, 66)])
                    self.assertEqual(store.bytes_served, 30)
                    self.assertEqual(flight_server.calls, [(3, 4), (4, 5), (5, 6)])
                    self.assertEqual(consume_frame_range(rest.client, files, space, completed, request,
                                                         transaction, frame_budget=1), completed)
                    self.assertEqual(flight_server.calls, [(3, 4), (4, 5), (5, 6)])
                    self.assertEqual(store.bytes_served, 30)
                    self.assertEqual(rest.range_observations, [("fixture-read-1", "FINISHED"),
                                                               ("fixture-read-2", "FINISHED"),
                                                               ("fixture-read-3", "FINISHED")])
            with database() as connection:
                self.assertEqual(connection.execute("SELECT * FROM observations ORDER BY ordinal").fetchall(),
                                 [(i, timestamps[i], colors[i], depths[i]) for i in range(3, count)])
            opens = [event[2] for event in rest.events if event[1] == "/v1/training-datasets/open-range"]
            self.assertTrue(all(page["columns"] == list(COLUMNS) for page in opens))
            self.assertEqual([(page["start"], page["stop"]) for page in opens],
                             [(3, 4), (4, 5), (5, 6)])

    def test_repeated_frame_budgets_never_read_or_reopen_unassigned_descriptors(self):
        count = 128
        space = FileSpace("volumes", "lake", "robot", "sensors")
        location = FileLocation(space.kind, space.catalog, space.schema, space.space, "robot/recording.rgbd")
        colors = [bytes([i, i + 1, i + 2, i + 3, i + 4, i + 5]) for i in range(count)]
        depths = [struct.pack("<HH", 5000 + i, 6000 + i) for i in range(count)]
        timestamps = [19_000_000_000_000_000 + i for i in range(count)]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "recording.rgbd"
            path.write_bytes(b"HEADER" + b"".join(a + b for a, b in zip(colors, depths)) + b"END")
            store = SparseRangeFixture(path, location)
            descriptors = [dict(zip(COLUMNS, ("long-episode", timestamps[i], 2, 1, location.path,
                                store.version, store.size, store.etag, 6 + i * 10,
                                hashlib.sha256(colors[i] + depths[i]).hexdigest()))) for i in range(count)]
            server = DescriptorFlight(descriptors)
            thread = Thread(target=server.serve)
            thread.start()
            self.addCleanup(thread.join)
            self.addCleanup(server.shutdown)
            rest = FixtureRest(server)
            self.addCleanup(rest.close)
            rest.manifest.update(columns=list(COLUMNS), splitRowCounts={"all": count})
            # Physical metadata pages (48MiB each) and frame budget do not align.
            rest.segments = [(0, 47, 48 << 20), (47, 91, 48 << 20), (91, 128, 48 << 20)]
            with rest.client() as client:
                manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
            request = DatasetRangeRequest(manifest, 0, count, COLUMNS)
            committed = DatasetRangeCheckpoint.begin(request)
            actual = []

            @contextmanager
            def transaction(before, after):
                nonlocal committed
                self.assertEqual(before, committed)
                self.assertEqual(before.request, request)
                def consume(ordinal, frame):
                    actual.append((ordinal, frame.timestamp_ns, bytes(frame.rgb8), bytes(frame.depth_mm_le)))
                yield consume
                # This fixture reconstructs the exact application checkpoint on
                # every invocation; durable SQLite commit is tested separately.
                committed = DatasetRangeCheckpoint.from_dict(after.to_dict())

            stops = [(0, 16), (16, 32), (32, 47), (47, 48), (48, 64),
                     (64, 80), (80, 91), (91, 96), (96, 112), (112, 128)]
            with store.worker() as origin, coordinator(store.coordinator(origin)) as url:
                for start in range(0, count, 16):
                    # New application FILE Client on every independent resume.
                    with Client(url, allow_insecure=True) as client:
                        files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                        checkpoint = consume_frame_range(rest.client, files, space, committed, request,
                                                         transaction, frame_budget=16)
                        self.assertEqual(checkpoint, committed)
                        self.assertEqual(checkpoint.next_position, start + 16)
                        self.assertEqual(checkpoint.request, request)
                        self.assertEqual(server.calls[-1][1], start + 16)
                        self.assertEqual(rest.range_observations[-1][1], "FINISHED")
            self.assertTrue(committed.complete)
            self.assertEqual(server.calls, stops)
            self.assertEqual(actual, [(i, timestamps[i], colors[i], depths[i]) for i in range(count)])
            self.assertEqual(store.ranges, [(6 + i * 10, 16 + i * 10) for i in range(count)])
            self.assertEqual(store.bytes_served, count * 10)
            self.assertEqual(rest.range_observations, [
                (f"fixture-read-{i + 1}", "FINISHED") for i in range(len(stops))
            ])
            self.assertEqual(len([event for event in rest.events if event[0] == "DELETE"]), len(stops))

    def test_invalid_extents_rejected_before_io(self):
        space = FileSpace("stages", "lake", "robot", "recordings")
        row = dict(zip(COLUMNS, ("unit7", 0, 2, 1, "rgbd/data.bin", "v1", 10, None, 0, "0" * 64)))
        for changes in ({"width": MAX_FRAME_BYTES}, {"height": -1}, {"frame_offset": 1}, {"timestamp_ns": None}, {"timestamp_ns": 2**63},
                        {"timestamp_ns": True}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                read_frame(None, space, *(row | changes).values())


if __name__ == "__main__":
    unittest.main()
