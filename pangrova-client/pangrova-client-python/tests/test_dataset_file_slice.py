"""Public SDK with loopback TLS Dataset/FILE fixtures and a real external Parquet consumer."""

from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
import unittest

import pyarrow as pa
import pyarrow.flight as flight
import pyarrow.parquet as pq

from pangrova import Client
from pangrova.dataset import DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest, open_dataset_record_batch_reader
from pangrova.files import FileClient, FileLocation, FileVersion
from test_client import coordinator
from test_dataset_client import FixtureFlight, FixtureRest
from test_seekable_file import SparseRangeFixture


class DatasetFileSliceTest(unittest.TestCase):
    def test_project_one_parquet_row_group_from_a_versioned_packed_member(self):
        tls = (Path(__file__).resolve().parents[3]
               / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls")
        cert, key = tls / "localhost-cert.pem", tls / "localhost-key.pem"
        location = FileLocation("volumes", "lake", "robot", "sensors", "episode.pack")
        # Independently readable Parquet member, not an arbitrary compressed archive slice.
        ids = list(range(256))
        table = pa.table({"tick": ids, "unselected_camera": [bytes([i]) * 8192 for i in ids]})
        sink = pa.BufferOutputStream()
        pq.write_table(table, sink, row_group_size=64, compression="none", use_dictionary=False)
        member = sink.getvalue().to_pybytes()
        with TemporaryDirectory() as temp, ExitStack() as stack:
            path = Path(temp) / "episode.pack"
            start = 17
            stop = start + len(member)
            path.write_bytes(b"H" * start + member + b"NEIGHBOR")
            store = SparseRangeFixture(path, location)
            descriptor = {"path": location.path, "version": store.version, "size": store.size, "etag": store.etag,
                          "start": start, "stop": stop}

            class PublishedDescriptor(FixtureFlight):
                def do_get(self, context, ticket):
                    if ticket.ticket != b"fixture-range-ticket:0:1":
                        raise ValueError("Unexpected published range ticket")
                    return flight.RecordBatchStream(pa.Table.from_pylist([descriptor]))

            server = PublishedDescriptor(tls=(cert.read_bytes(), key.read_bytes()))
            thread = Thread(target=server.serve)
            thread.start()
            stack.callback(thread.join)
            stack.callback(server.shutdown)
            rest = FixtureRest(server, tls=(str(cert), str(key)))
            stack.callback(rest.close)
            rest.manifest.update(columns=list(descriptor), splitRowCounts={"all": 1})
            rest.segments = [(0, 1, 1024)]
            with rest.client() as client:
                manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
            request = DatasetRangeRequest(manifest, 0, 1, tuple(descriptor))
            worker = stack.enter_context(store.worker(tls=(str(cert), str(key))))
            coord = store.coordinator(worker)
            url = stack.enter_context(coordinator(coord, tls=(str(cert), str(key))))
            client = stack.enter_context(Client(url, ca_file=str(cert)))
            files = FileClient(client, worker_origins=[worker], ca_file=str(cert))
            with open_dataset_record_batch_reader(rest.client, request) as reader:
                batch = reader.read_next_batch()
                row = batch.to_pylist()[0]
                self.assertEqual(row["path"], location.path)
                version = FileVersion(location, row["version"], row["size"], row["etag"])
                window = 65536
                with files.open_seekable(version, start=row["start"], stop=row["stop"],
                                         window_bytes=window, max_read_bytes=window) as source:
                    with pq.ParquetFile(source) as parquet:
                        values = parquet.read_row_group(2, columns=["tick"], use_threads=False)
                        self.assertEqual(values.to_pydict(), {"tick": ids[128:192]})
                self.assertIsNone(next(reader, None))
            self.assertEqual(rest.range_observations, [("fixture-read-1", "FINISHED")])
            self.assertEqual(rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-1"))
            self.assertTrue(store.ranges)
            self.assertTrue(all(start <= a < b <= stop and b - a <= window for a, b in store.ranges))
            self.assertLess(store.bytes_served, len(member) // 4)
            self.assertEqual([r[3]["operation"] for r in coord.requests], ["read"] * len(store.ranges))
