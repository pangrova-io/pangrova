"""External real Arrow Dataset Scanner and public Dataset HTTP/Flight contract fixture."""
from contextlib import contextmanager
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
from threading import Thread
import unittest
from weakref import ref

import pyarrow.dataset as ds

from pangrova.dataset import DatasetRangeCheckpoint, DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest, get_snapshot_dataset_manifest
from test_dataset_client import FixtureFlight, FixtureRest

EXAMPLES = Path(__file__).resolve().parents[3] / "examples/python"
sys.path.insert(0, str(EXAMPLES))
try:
    from arrow_dataset_scanner import ScanProjection, scan_ordered_range, scan_snapshot
finally:
    sys.path.remove(str(EXAMPLES))


class ArrowDatasetScannerTest(unittest.TestCase):
    def setUp(self):
        self.flight = FixtureFlight()
        thread = Thread(target=self.flight.serve)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(self.flight.shutdown)
        self.rest = FixtureRest(self.flight)
        self.addCleanup(self.rest.close)
        self.rest.manifest["sourceVersions"] = [
            {"sourceId": "lake.raw.camera", "format": "LANCE", "snapshot": "6"},
            {"sourceId": "lake.raw.events", "format": "PAIMON", "snapshot": "8"},
            {"sourceId": "lake.raw.labels", "format": "ICEBERG", "snapshot": "10"},
        ]

    def test_logical_snapshot_scans_mixed_sources_with_actual_arrow_projection_and_filter(self):
        self.flight.label_bytes = 4 * 1024 * 1024
        self.rest.manifest.update(readStrategy="SNAPSHOT", readCapability="SNAPSHOT_SQL")
        for key in ("splitRowCounts", "orderVersion", "epoch", "generation", "jobId"):
            del self.rest.manifest[key]
        with self.rest.client() as client:
            snapshot = get_snapshot_dataset_manifest(client, "lake", "training", "samples", 7)
        self.assertEqual([source.format for source in snapshot.source_versions], ["LANCE", "PAIMON", "ICEBERG"])
        observed = []
        previous = []

        def consume(batch):
            self.assertTrue(all(value() is None for value in previous))
            self.assertEqual(batch.schema.names, ["id"])
            self.assertLessEqual(batch.num_rows, 1)
            observed.extend(batch.column(0).to_pylist())
            previous[:] = [ref(batch)]

        result = scan_snapshot(self.rest.client, snapshot,
                               ScanProjection(("id",), ds.field("id") >= 1, batch_rows=1), consume)
        self.assertEqual(result, (3, 2))
        self.assertEqual(observed, [1, 2])
        self.assertTrue(all(value() is None for value in previous))
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-snapshot"))
        self.assertEqual(self.flight.calls, 1)

    def test_materialized_filtered_intervals_resume_from_durable_original_range(self):
        self.flight.rows = list(range(7))
        self.rest.manifest["columns"] = ["id"]
        self.rest.manifest["splitRowCounts"] = {"all": 7}
        self.rest.segments = [(0, 4, 48 << 20), (4, 7, 48 << 20)]
        with self.rest.client() as client:
            manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        request = DatasetRangeRequest(manifest, 0, 7, ("id",))
        projection = ScanProjection(("id",), (ds.field("id") >= 2) & (ds.field("id") <= 4), batch_rows=1)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "application.db"

            @contextmanager
            def database():
                connection = sqlite3.connect(path)
                try:
                    with connection:
                        yield connection
                finally:
                    connection.close()

            with database() as connection:
                connection.executescript("""
                    CREATE TABLE outputs (id INTEGER PRIMARY KEY);
                    CREATE TABLE checkpoint (state TEXT NOT NULL);
                """)
                connection.execute("INSERT INTO checkpoint VALUES (?)",
                                   (json.dumps(DatasetRangeCheckpoint.begin(request).to_dict()),))

            def load():
                with database() as connection:
                    return DatasetRangeCheckpoint.from_dict(json.loads(connection.execute(
                        "SELECT state FROM checkpoint").fetchone()[0]))

            @contextmanager
            def commit(before, candidate):
                with database() as connection:
                    saved = json.dumps(before.to_dict())

                    def sink(batch):
                        connection.executemany("INSERT INTO outputs VALUES (?)",
                                               [(value,) for value in batch.column(0).to_pylist()])

                    yield sink
                    self.assertEqual(connection.execute("UPDATE checkpoint SET state = ? WHERE state = ?",
                                                        (json.dumps(candidate.to_dict()), saved)).rowcount, 1)

            # Entire first input interval is filtered, but its raw progress must
            # be persisted. Stop before the first Flight page finishes.
            first = scan_ordered_range(self.rest.client, load(), request, projection, commit, input_batch_budget=1)
            self.assertEqual(first.next_position, 2)
            self.assertFalse(first.complete)
            with database() as connection:
                self.assertEqual(connection.execute("SELECT * FROM outputs").fetchall(), [])
            self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-1"))

            complete = scan_ordered_range(self.rest.client, load(), request, projection, commit, input_batch_budget=10)
            self.assertTrue(complete.complete)
            self.assertEqual(complete, load())
            self.assertEqual(complete.request.manifest.source_versions, manifest.source_versions)
            with database() as connection:
                self.assertEqual(connection.execute("SELECT * FROM outputs ORDER BY id").fetchall(),
                                 [(2,), (3,), (4,)])
            opens = [event[2] for event in self.rest.events if event[1] == "/v1/training-datasets/open-range"]
            self.assertEqual([(page["start"], page["stop"]) for page in opens], [(0, 4), (2, 4), (4, 7)])
            calls = self.flight.calls
            self.assertEqual(scan_ordered_range(self.rest.client, load(), request, projection, commit,
                                                input_batch_budget=1), complete)
            self.assertEqual(self.flight.calls, calls)


if __name__ == "__main__":
    unittest.main()
