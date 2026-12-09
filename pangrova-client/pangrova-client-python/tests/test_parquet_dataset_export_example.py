"""Real HTTP/Flight to typed PyArrow Parquet export and external Scanner reopen."""

from contextlib import contextmanager
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import random
import shutil
import sqlite3
import sys
import tempfile
from threading import Thread
import unittest

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.flight as flight
import pyarrow.parquet as pq

from pangrova.dataset import DatasetRangeCheckpoint, DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest
from test_dataset_client import FixtureRest

EXAMPLES = Path(__file__).resolve().parents[3] / "examples/python"
sys.path.insert(0, str(EXAMPLES))
try:
    from parquet_dataset_export import FOOTER_KEY, LAYOUT, export_parquet
finally:
    sys.path.remove(str(EXAMPLES))


class TypedFlight(flight.FlightServerBase):
    def __init__(self):
        self.endpoint_host = "127.0.0.1"
        self.endpoint_protocol = "grpc"
        super().__init__(location=f"{self.endpoint_protocol}://{self.endpoint_host}:0")
        self.calls = 0
        schema = pa.schema([
            pa.field("id", pa.int64(), nullable=False),
            pa.field("embedding", pa.list_(pa.float32(), 3), metadata={b"feature": b"synthetic-rgb"}),
            pa.field("capture", pa.struct([
                pa.field("timestamp", pa.timestamp("ns", "UTC")), pa.field("note", pa.string()),
            ])),
            pa.field("weight", pa.decimal128(12, 3)),
            pa.field("payload", pa.binary()),
        ], metadata={b"corpus": b"synthetic-observations"})
        rng = random.Random(23)
        self.table = pa.Table.from_arrays([
            pa.array([9007199254740993 + i for i in range(9)], type=pa.int64()),
            pa.array([[i, i + 0.25, i + 0.5] for i in range(9)], type=schema.field("embedding").type),
            pa.array([None if i == 6 else {"timestamp": 1_700_000_000_000_000_000 + i,
                                           "note": None if i == 4 else f"frame {i}"}
                      for i in range(9)], type=schema.field("capture").type),
            pa.array([None if i == 5 else Decimal(i).scaleb(-3) for i in range(9)],
                     type=schema.field("weight").type),
            pa.array([rng.randbytes(120_000 + i) for i in range(9)], type=pa.binary()),
        ], schema=schema)

    def do_get(self, context, ticket):
        self.calls += 1
        prefix, start, stop = ticket.ticket.decode().split(":")
        if prefix != "fixture-range-ticket":
            raise ValueError("unexpected fixture ticket")
        partition = self.table.slice(int(start), int(stop) - int(start))
        return flight.GeneratorStream(partition.schema, partition.to_batches(max_chunksize=2))


class ParquetDatasetExportExampleTest(unittest.TestCase):
    def setUp(self):
        self.flight = TypedFlight()
        thread = Thread(target=self.flight.serve)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(self.flight.shutdown)
        self.rest = FixtureRest(self.flight)
        self.addCleanup(self.rest.close)
        self.rest.manifest.update(columns=self.flight.table.column_names, splitRowCounts={"all": 9},
            sourceVersions=[
                {"sourceId": "lake.raw.camera", "format": "LANCE", "snapshot": "9007199254740993"},
                {"sourceId": "lake.raw.events", "format": "PAIMON", "snapshot": "10"},
                {"sourceId": "lake.raw.labels", "format": "ICEBERG", "snapshot": "9007199254740995"},
            ])
        self.rest.segments = [(0, 4, 48 << 20), (4, 7, 48 << 20), (7, 9, 48 << 20)]
        with self.rest.client() as client:
            self.manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        self.request = DatasetRangeRequest(self.manifest, 1, 8, self.manifest.columns)

    def test_typed_parquet_preserves_mixed_lineage_and_resumes_exact_application_commit(self):
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root)
            state_path = directory / "application.db"

            @contextmanager
            def database():
                connection = sqlite3.connect(state_path)
                try:
                    with connection:
                        yield connection
                finally:
                    connection.close()

            with database() as connection:
                connection.executescript("""
                    CREATE TABLE checkpoint (state TEXT NOT NULL);
                    CREATE TABLE outputs (start INTEGER PRIMARY KEY, stop INTEGER NOT NULL,
                        name TEXT NOT NULL, size INTEGER NOT NULL, sha256 TEXT NOT NULL);
                """)
                connection.execute("INSERT INTO checkpoint VALUES (?)",
                                   (json.dumps(DatasetRangeCheckpoint.begin(self.request).to_dict()),))

            def load():
                with database() as connection:
                    return DatasetRangeCheckpoint.from_dict(json.loads(connection.execute(
                        "SELECT state FROM checkpoint").fetchone()[0]))

            def commit(before, candidate, artifact):
                self.assertLessEqual(artifact.size, 1024 * 1024)
                self.assertEqual(hashlib.sha256(artifact.path.read_bytes()).hexdigest(), artifact.sha256)
                self.assertGreater(artifact.row_groups, 0)
                target = directory / f"{artifact.start}-{artifact.stop}.parquet"
                shutil.copyfile(artifact.path, target)
                with pq.ParquetFile(target) as reader:
                    footer = json.loads(reader.metadata.metadata[FOOTER_KEY])
                    self.assertEqual(footer["layout"], LAYOUT)
                    frozen = DatasetRangeCheckpoint.from_dict(footer["range"])
                    self.assertEqual(frozen.request.manifest, self.manifest)
                    self.assertEqual((frozen.request.start, frozen.request.stop), (artifact.start, artifact.stop))
                    self.assertEqual(frozen.request.columns, self.request.columns)
                    self.assertEqual(reader.schema_arrow, self.flight.table.schema)
                    self.assertEqual(reader.metadata.num_row_groups, artifact.row_groups)
                    for index in range(artifact.row_groups):
                        self.assertLessEqual(reader.metadata.row_group(index).num_rows, 2)
                    self.assertTrue(reader.schema_arrow.equals(self.flight.table.schema, check_metadata=True))
                with database() as connection:
                    connection.execute("INSERT INTO outputs VALUES (?, ?, ?, ?, ?)",
                                       (artifact.start, artifact.stop, target.name, artifact.size, artifact.sha256))
                    self.assertEqual(connection.execute("UPDATE checkpoint SET state = ? WHERE state = ?",
                                   (json.dumps(candidate.to_dict()), json.dumps(before.to_dict()))).rowcount, 1)

            first = export_parquet(self.rest.client, self.request, load(), directory, commit,
                                   max_rows=4, row_group_rows=2, max_bytes=1024 * 1024)
            self.assertEqual(first.next_position, 5)
            self.assertEqual(first, load())
            complete = export_parquet(self.rest.client, self.request, load(), directory, commit,
                                      max_rows=4, row_group_rows=2, max_bytes=1024 * 1024)
            self.assertTrue(complete.complete)
            self.assertEqual(complete, load())
            with database() as connection:
                receipts = connection.execute("SELECT start, stop, name, size, sha256 FROM outputs ORDER BY start").fetchall()
            self.assertEqual([(start, stop) for start, stop, _, _, _ in receipts], [(1, 5), (5, 8)])
            # Independent official Arrow Dataset Scanner reads explicit committed
            # files, not an output-directory discovery list. Keep timestamp
            # nanoseconds in typed Arrow, rather than coercing through Python.
            for start, stop, filename, size, sha256 in receipts:
                path = directory / filename
                self.assertEqual(path.stat().st_size, size)
                self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(), sha256)
                scanner = ds.dataset(path, format="parquet").scanner(
                    batch_size=1, use_threads=False, batch_readahead=0, fragment_readahead=0)
                position = start
                for batch in scanner.to_batches():
                    self.assertEqual(batch.num_rows, 1)
                    expected = self.flight.table.slice(position, 1)
                    self.assertTrue(pa.Table.from_batches([batch]).equals(expected, check_metadata=True))
                    position += 1
                self.assertEqual(position, stop)
            opens = [event[2] for event in self.rest.events if event[1] == "/v1/training-datasets/open-range"]
            self.assertEqual([(item["start"], item["stop"]) for item in opens], [(1, 4), (4, 5), (5, 7), (7, 8)])
            calls = self.flight.calls
            self.assertEqual(export_parquet(self.rest.client, self.request, load(), directory, commit), complete)
            self.assertEqual(self.flight.calls, calls)
            self.assertEqual(list(directory.glob(".dataset-parquet-*")), [])

    def test_regular_small_output_budget_does_not_publish_partial_file_or_advance_position(self):
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root)
            checkpoint = DatasetRangeCheckpoint.begin(self.request)
            receipts = []
            with self.assertRaisesRegex(ValueError, "Parquet output exceeds its byte budget"):
                export_parquet(self.rest.client, self.request, checkpoint, directory, lambda *args: receipts.append(args),
                               max_rows=1, row_group_rows=1, max_bytes=4096)
            self.assertEqual(receipts, [])
            self.assertEqual(checkpoint.next_position, self.request.start)
            self.assertEqual(list(directory.iterdir()), [])
            self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-1"))


if __name__ == "__main__":
    unittest.main()
