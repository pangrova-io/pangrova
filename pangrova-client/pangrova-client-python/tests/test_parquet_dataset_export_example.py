"""Real HTTP/Flight to typed PyArrow Parquet export and external Scanner reopen."""

from base64 import b64encode
from contextlib import contextmanager
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import random
import shutil
import sqlite3
import subprocess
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
    from parquet_dataset_export import EMPTY_LAYOUT, FOOTER_KEY, LAYOUT, export_empty_parquet, export_parquet
finally:
    sys.path.remove(str(EXAMPLES))


class TypedFlight(flight.FlightServerBase):
    def __init__(self):
        self.endpoint_host = "127.0.0.1"
        self.endpoint_protocol = "grpc"
        super().__init__(location=f"{self.endpoint_protocol}://{self.endpoint_host}:0")
        self.calls = 0
        self.batch_rows = 2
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
        return flight.GeneratorStream(partition.schema, partition.to_batches(max_chunksize=self.batch_rows))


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

    def _empty_version(self, rest, schema):
        rest.manifest.update(columns=schema.names, splitRowCounts={"all": 0})
        stream = pa.BufferOutputStream()
        with pa.ipc.new_stream(stream, schema):
            pass
        payload = stream.getvalue().to_pybytes()
        rest.schema_response = {"arrowSchema": {
            "format": "ARROW_IPC_SCHEMA_STREAM_V1",
            "logicalSchemaSha256": rest.manifest["schemaSha256"],
            "ipcSha256": hashlib.sha256(payload).hexdigest(),
            "ipcBase64": b64encode(payload).decode("ascii"),
        }}
        with rest.client() as client:
            return get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)

    def test_empty_parquet_uses_published_projected_schema_no_flight_or_range(self):
        schema = self.flight.table.schema
        manifest = self._empty_version(self.rest, schema)
        projection = ("capture", "id", "embedding", "weight")
        expected = pa.schema([schema.field(name) for name in projection], metadata=schema.metadata)
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root)
            receipts = []

            def commit(artifact):
                self.assertEqual((artifact.start, artifact.stop, artifact.row_groups), (0, 0, 0))
                self.assertEqual(artifact.size, artifact.path.stat().st_size)
                self.assertEqual(artifact.sha256, hashlib.sha256(artifact.path.read_bytes()).hexdigest())
                with pq.ParquetFile(artifact.path) as reader:
                    self.assertTrue(reader.schema_arrow.equals(expected, check_metadata=True))
                    footer = json.loads(reader.metadata.metadata[FOOTER_KEY].decode("utf-8"))
                    self.assertEqual(footer["layout"], EMPTY_LAYOUT)
                    self.assertNotIn("range", footer)
                    self.assertNotIn("checkpoint", footer)
                    self.assertEqual(footer["projection"], list(projection))
                    self.assertEqual(footer["manifest"]["manifest_sha256"], manifest.manifest_sha256)
                    self.assertEqual(footer["manifest"]["schema_sha256"], manifest.schema_sha256)
                    self.assertEqual(footer["manifest"]["row_count"], 0)
                    self.assertEqual(footer["manifest"]["source_versions"], [
                        {"source_id": item.source_id, "format": item.format, "snapshot": item.snapshot}
                        for item in manifest.source_versions
                    ])
                target = directory / (artifact.sha256 + ".parquet")
                shutil.copyfile(artifact.path, target)
                receipts.append(target)

            export_empty_parquet(lambda: self.rest.client("ordinary-token"), manifest,
                                 projection, directory, commit, max_bytes=1 << 20)
            self.assertEqual(len(receipts), 1)
            dataset = ds.dataset(receipts, format="parquet")
            self.assertTrue(dataset.schema.equals(expected, check_metadata=True))
            scanner = dataset.scanner(batch_size=1, use_threads=False, batch_readahead=0, fragment_readahead=0)
            self.assertEqual(sum(batch.num_rows for batch in scanner.to_batches()), 0)
            self.assertEqual(list(directory.glob(".dataset-parquet-*")), [])
        self.assertEqual(self.flight.calls, 0)
        self.assertTrue(all(event[0] == "GET" for event in self.rest.events))
        self.assertEqual(self.rest.authorizations[-1][1], "Bearer ordinary-token")

    def test_empty_parquet_rejects_non_roundtrip_schema_and_publishes_nothing(self):
        # Official Arrow 20 writes date64 as Parquet DATE/date32. Just because
        # there are no rows does not justify silently replacing the source type.
        manifest = self._empty_version(self.rest, pa.schema([pa.field("date", pa.date64())]))
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root)
            receipts = []
            with self.assertRaisesRegex(ValueError, "Completed Parquet metadata differs"):
                export_empty_parquet(self.rest.client, manifest, ("date",), directory, receipts.append)
            self.assertEqual(receipts, [])
            self.assertEqual(list(directory.iterdir()), [])
        self.assertEqual(self.flight.calls, 0)

    def test_empty_cli_emits_content_addressed_schema_candidate_without_checkpoint(self):
        # Actual TLS GET by the CLI, not a rewritten SDK endpoint/factory.
        tls = (Path(__file__).resolve().parents[3]
                / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls")
        cert, key = tls / "localhost-cert.pem", tls / "localhost-key.pem"
        rest = FixtureRest(self.flight, tls=(str(cert), str(key)))
        self.addCleanup(rest.close)
        schema = pa.schema([pa.field("id", pa.int64(), nullable=False)], metadata={b"scope": b"fixture"})
        self._empty_version(rest, schema)
        env = {key: value for key, value in os.environ.items() if not key.startswith("PANGROVA_")}
        env.update(PANGROVA_URL=f"https://localhost:{rest.http.server_port}",
                   PANGROVA_TOKEN="ordinary-token", PANGROVA_REST_CA=str(cert))
        with tempfile.TemporaryDirectory() as root:
            result = subprocess.run([sys.executable, str(EXAMPLES / "parquet_dataset_export.py"),
                                     "--dataset", "lake.training.samples", "--version", "7",
                                     "--column", "id", "--output-dir", root], env=env, timeout=30,
                                    capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            receipt = json.loads(result.stdout)
            self.assertIsNone(receipt["checkpoint"])
            self.assertEqual(len(receipt["files"]), 1)
            file = receipt["files"][0]
            self.assertEqual((file["start"], file["stop"], file["row_groups"]), (0, 0, 0))
            path = Path(root) / file["path"]
            self.assertEqual(path.stat().st_size, file["size"])
            self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(), file["sha256"])
            self.assertEqual(path.name, file["sha256"] + ".parquet")
            with pq.ParquetFile(path) as reader:
                self.assertTrue(reader.schema_arrow.equals(schema, check_metadata=True))
                self.assertEqual(reader.metadata.num_rows, 0)
        self.assertEqual(self.flight.calls, 0)
        self.assertTrue(all(event[0] == "GET" for event in rest.events))
        self.assertEqual(rest.authorizations[-1][1], "Bearer ordinary-token")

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

    def test_fine_grained_flight_batches_make_bounded_row_groups_across_exact_pages(self):
        rows = 4097
        schema = pa.schema([
            pa.field("id", pa.int64(), nullable=False),
            pa.field("label", pa.string(), metadata={b"kind": b"label"}),
            pa.field("embedding", pa.list_(pa.float32(), 2)),
        ], metadata={b"corpus": b"fine-grained"})
        self.flight.table = pa.Table.from_arrays([
            pa.array([9007199254740993 + i for i in range(rows)], type=pa.int64()),
            pa.array([None if i % 7 == 0 else f"sample-{i}" for i in range(rows)], type=pa.string()),
            pa.array([[i, None if i % 11 == 0 else i + 0.5] for i in range(rows)], type=schema.field("embedding").type),
        ], schema=schema)
        self.flight.batch_rows = 1
        self.rest.manifest.update(columns=schema.names, splitRowCounts={"all": rows})
        self.rest.segments = [(start, min(rows, start + 1025), 48 << 20) for start in range(0, rows, 1025)]
        with self.rest.client() as client:
            manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        request = DatasetRangeRequest(manifest, 0, rows, tuple(schema.names))
        checkpoint = DatasetRangeCheckpoint.begin(request)
        receipts = []
        with tempfile.TemporaryDirectory() as root:
            def commit(before, after, artifact):
                self.assertEqual(before, checkpoint)
                self.assertTrue(after.complete)
                self.assertEqual(artifact.row_groups, 33)
                self.assertLess(artifact.size, 1 << 20)
                self.assertEqual(artifact.size, artifact.path.stat().st_size)
                self.assertEqual(artifact.sha256, hashlib.sha256(artifact.path.read_bytes()).hexdigest())
                with pq.ParquetFile(artifact.path) as reader:
                    self.assertEqual(reader.metadata.num_row_groups, 33)
                    self.assertEqual([reader.metadata.row_group(i).num_rows for i in range(33)], [128] * 32 + [1])
                    self.assertTrue(reader.schema_arrow.equals(schema, check_metadata=True))
                scanner = ds.dataset(artifact.path, format="parquet").scanner(
                    batch_size=53, use_threads=False, batch_readahead=0, fragment_readahead=0)
                position = 0
                for batch in scanner.to_batches():
                    self.assertTrue(pa.Table.from_batches([batch]).equals(
                        self.flight.table.slice(position, batch.num_rows), check_metadata=True))
                    position += batch.num_rows
                self.assertEqual(position, rows)
                receipts.append(artifact)
            self.assertTrue(export_parquet(self.rest.client, request, checkpoint, Path(root), commit,
                                           row_group_rows=128, max_bytes=16 << 20).complete)
            self.assertEqual(len(receipts), 1)
            self.assertEqual(list(Path(root).iterdir()), [])
        opens = [event[2] for event in self.rest.events if event[1] == "/v1/training-datasets/open-range"]
        self.assertEqual([(item["start"], item["stop"]) for item in opens],
                         [(0, 1025), (1025, 2050), (2050, 3075), (3075, 4097)])
        self.assertEqual(len([event for event in self.rest.events if event[0] == "DELETE"]), 4)
        self.assertEqual(self.flight.calls, 4)

    def test_large_values_flush_pending_buffers_and_keep_existing_direct_write_path(self):
        schema = pa.schema([pa.field("id", pa.int64()), pa.field("payload", pa.binary())])
        # Three 1.5 MiB rows followed by an already bounded 4.5 MiB input
        # batch, then two small rows. A four-row target is not a byte budget.
        self.flight.table = pa.Table.from_arrays([
            pa.array(range(6), type=pa.int64()),
            pa.array([bytes([i + 1]) * size for i, size in enumerate(
                [1536 << 10, 1536 << 10, 1536 << 10, 4608 << 10, 1024, 1024])], type=pa.binary()),
        ], schema=schema)
        self.flight.batch_rows = 1
        self.rest.manifest.update(columns=schema.names, splitRowCounts={"all": 6})
        self.rest.segments = [(0, 3, 48 << 20), (3, 6, 48 << 20)]
        with self.rest.client() as client:
            manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        request = DatasetRangeRequest(manifest, 0, 6, tuple(schema.names))
        with tempfile.TemporaryDirectory() as root:
            def commit(before, after, artifact):
                self.assertTrue(after.complete)
                with pq.ParquetFile(artifact.path) as reader:
                    self.assertEqual(artifact.row_groups, 4)
                    self.assertEqual([reader.metadata.row_group(i).num_rows for i in range(4)], [2, 1, 1, 2])
                    self.assertTrue(reader.schema_arrow.equals(schema, check_metadata=True))
                    self.assertTrue(reader.read().equals(self.flight.table))
            self.assertTrue(export_parquet(self.rest.client, request, DatasetRangeCheckpoint.begin(request),
                                           Path(root), commit, row_group_rows=4).complete)
            self.assertEqual(list(Path(root).iterdir()), [])
        self.assertEqual(self.flight.calls, 2)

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
