"""Exercise public snapshot and materialized reads against installed roles."""

from contextlib import closing
from importlib.metadata import version
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

import pyarrow as pa

from pangrova import Client
from pangrova.dataset import DatasetRangeRequest, MaterializedDatasetManifest
from pangrova.dataset_client import get_dataset_manifest, get_snapshot_dataset_manifest, iter_dataset_range

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "examples/python"))
from physical_dataset_dispatch import PhysicalDatasetDispatch

SCHEMA = pa.schema([pa.field("id", pa.int64())])
EXPECTED = [7, 101, 102, 103, 104, 105]
WORKERS = 2


def connect():
    return Client(os.environ["PANGROVA_URL"], allow_insecure=True,
                  username=os.environ["PANGROVA_USERNAME"], password=os.environ["PANGROVA_PASSWORD"],
                  flight_ca_file=os.environ["PANGROVA_FLIGHT_CA"],
                  flight_certificate_file=os.environ["PANGROVA_FLIGHT_CERT"],
                  flight_key_file=os.environ["PANGROVA_FLIGHT_KEY"])


def snapshot():
    with connect() as client:
        return get_snapshot_dataset_manifest(client, "spec_catalog", "default", "mixed_physical_dataset", 1)


def consume(database, rank, action, workers, generation):
    import torch

    def write(connection, previous, batches, candidate):
        for batch in batches:
            values = torch.tensor(batch.column(0).to_pylist(), dtype=torch.int64)
            for item in values.tolist():
                connection.execute("INSERT INTO observations VALUES (?, ?, ?)", (item, rank, previous.member_id))
        if action == "stop":
            # Only the disposable test process exits here, before SQLite commits either mutation.
            os._exit(71)

    worker = PhysicalDatasetDispatch(database, snapshot(), SCHEMA, workers, generation=generation)
    for _ in range(32):
        if worker.consume_member(connect, rank, write, max_rows=1, max_bytes=65536, max_pages=1) is None:
            return
        if action == "one":
            return
    raise AssertionError("Member budget exhausted")


class PublicSnapshot(unittest.TestCase):
    def test_restart_before_commit(self):
        manifest = snapshot()
        self.assertIsNotNone(manifest.physical_read)
        extra = len(manifest.source_versions) - 2
        self.assertIn(extra, (0, 1))
        with TemporaryDirectory() as directory:
            database = Path(directory) / "consumer.db"
            dispatcher = PhysicalDatasetDispatch(database, manifest, SCHEMA, WORKERS)
            with closing(sqlite3.connect(database)) as sql:
                sql.execute("CREATE TABLE observations(id INTEGER, rank INTEGER, member TEXT, PRIMARY KEY(member,id))")
                for _ in range(16):
                    if not dispatcher.discover_page(connect, limit=1):
                        break
                    dispatcher = PhysicalDatasetDispatch(database, snapshot(), SCHEMA, WORKERS)
                else:
                    self.fail("Metadata budget exhausted")
                before = sql.execute("SELECT token FROM dispatch_members ORDER BY ordinal").fetchall()
                self.assertGreaterEqual(len(before), 2)

                def run(rank, action="resume", workers=WORKERS, generation=0):
                    result = subprocess.run([sys.executable, "-I", __file__, "consume", str(database), str(rank),
                                             action, str(workers), str(generation)], timeout=90, check=False)
                    self.assertEqual(result.returncode, 71 if action == "stop" else 0)

                run(0, "stop")
                self.assertEqual(sql.execute("SELECT count(*) FROM observations").fetchone(), (0,))
                self.assertEqual(sql.execute("SELECT token FROM dispatch_members ORDER BY ordinal").fetchall(), before)
                run(1)
                run(0, "one")
                committed = sql.execute("SELECT token FROM dispatch_members ORDER BY ordinal").fetchall()
                self.assertNotEqual(committed, before)
                self.assertEqual(len(committed), 3 + extra)
                # The old consumer has selected its checkpoint when it requests a fresh connection.
                # Cut over before the Flight read to prove even a reused rank cannot commit it.
                def cutover():
                    self.assertEqual(dispatcher.reassign(3), 1)
                    return connect()

                with self.assertRaisesRegex(RuntimeError, "generation changed"):
                    dispatcher.consume_member(cutover, 0, self.fail, max_rows=1, max_bytes=65536, max_pages=1)
                self.assertEqual(sql.execute("SELECT token FROM dispatch_members ORDER BY ordinal").fetchall(),
                                 committed)
                dispatcher = PhysicalDatasetDispatch(database, snapshot(), SCHEMA, 3, generation=1)
                run(2, workers=3, generation=1)
                run(0, workers=3, generation=1)
                self.assertTrue(dispatcher.complete())
                rows = sql.execute("""SELECT id FROM observations o JOIN dispatch_members d
                                      ON d.member=o.member AND d.worker=o.rank ORDER BY id""").fetchall()
                self.assertEqual([row[0] for row in rows], [7] * extra + EXPECTED)
                self.assertEqual(sql.execute("SELECT count(DISTINCT rank) FROM observations").fetchone(), (3,))
            print("Dataset Python manifest=" + manifest.manifest_sha256 + " plan=" + manifest.physical_read.plan_sha256,
                  "members=" + str(len(before)), "rows=" + str(len(rows)), "torch=" + version("torch"),
                  "generation=1 ranks=2->3 stale_commit=rejected")


class PublicMaterialization(unittest.TestCase):
    def test_reopen_and_resume(self):
        def discover():
            with connect() as client:
                return get_dataset_manifest(client, "lake", "db", "mixed_materialized", 1)

        def read(manifest, start, stop):
            request = DatasetRangeRequest(manifest, start, stop, ("id",))
            values = []
            cursor = start
            with iter_dataset_range(connect, request, timeout=90) as batches:
                for begin, end, batch in batches:
                    self.assertEqual(begin, cursor)
                    self.assertEqual(batch.num_rows, end - begin)
                    self.assertEqual(batch.schema.names, ["id"])
                    self.assertEqual(batch.column(0).type, pa.int64())
                    values.extend(batch.column(0).to_pylist())
                    cursor = end
            self.assertEqual(cursor, stop)
            return values

        first = discover()
        self.assertIsInstance(first, MaterializedDatasetManifest)
        self.assertEqual(len(first.source_versions), 3)
        self.assertEqual(first.row_count, 7)
        prefix = read(first, 0, 2)
        reopened = discover()
        self.assertEqual(first, reopened)
        observed = prefix + read(reopened, 2, 7)
        self.assertEqual(sorted(observed), [7] + EXPECTED)
        self.assertEqual(read(reopened, 1, 6), observed[1:6])
        print("Materialized Python manifest=" + first.manifest_sha256 + " rows=" + ",".join(map(str, observed)))


if __name__ == "__main__":
    if len(sys.argv) == 7 and sys.argv[1] == "consume":
        consume(sys.argv[2], int(sys.argv[3]), sys.argv[4], int(sys.argv[5]), int(sys.argv[6]))
    elif len(sys.argv) == 2 and sys.argv[1] == "materialized":
        unittest.main(argv=[__file__, "PublicMaterialization"])
    else:
        unittest.main(defaultTest="PublicSnapshot")
