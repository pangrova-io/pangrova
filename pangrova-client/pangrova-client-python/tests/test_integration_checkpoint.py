import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from pangrova.dataset import DatasetReadError
from pangrova.integrations._checkpoint import ApplicationCheckpoint, LocalCheckpointStore
from test_integration_contract import IntegrationContractTest


class CheckpointTest(unittest.TestCase):
    def test_atomic_commit_failure_retry_and_fenced_owner(self):
        fixture = IntegrationContractTest()
        fixture.setUp()
        shard = fixture.select().shard(0, 1)
        initial = ApplicationCheckpoint.begin(shard, "worker-one")
        initial.require_shard(shard)
        with TemporaryDirectory() as path:
            db = Path(path) / "app.db"
            store = LocalCheckpointStore(db)
            store.enroll(initial)
            with sqlite3.connect(db) as con:
                con.execute("CREATE TABLE outputs(key TEXT PRIMARY KEY, value INTEGER)")
            next_cursor = initial.cursor.advance(0, 3)
            candidate = initial.next(next_cursor, model_state_sha256="a" * 64, random_state_sha256="b" * 64)
            self.assertEqual(ApplicationCheckpoint.from_wire(candidate.wire()), candidate)

            def fail(con, key):
                con.execute("INSERT INTO outputs VALUES (?, ?)", (key, 3))
                raise IOError("model checkpoint was not ready")

            with self.assertRaises(IOError):
                store.acknowledge(initial, candidate, fail)
            self.assertEqual(store.read(initial), initial)
            with sqlite3.connect(db) as con:
                self.assertEqual(con.execute("SELECT count(*) FROM outputs").fetchone()[0], 0)

            def accidental_commit(con, key):
                con.execute("INSERT INTO outputs VALUES (?, ?)", (key, 3))
                con.commit()

            with self.assertRaises(sqlite3.DatabaseError):
                store.acknowledge(initial, candidate, accidental_commit)

            # Both direct and implicit transaction escapes must be blocked,
            # while owner rollback and subsequent ordinary SQL still work.
            def accidental_rollback(con, key):
                con.execute("INSERT INTO outputs VALUES (?, ?)", (key, 3))
                con.rollback()

            def accidental_script(con, key):
                con.execute("INSERT INTO outputs VALUES (?, ?)", (key, 3))
                con.executescript("INSERT INTO outputs VALUES ('escaped', 9);")

            for forbidden in (accidental_rollback, accidental_script):
                with self.assertRaises(sqlite3.DatabaseError):
                    store.acknowledge(initial, candidate, forbidden)
                self.assertEqual(store.read(initial), initial)
                with sqlite3.connect(db) as con:
                    self.assertEqual(con.execute("SELECT count(*) FROM outputs").fetchone()[0], 0)
            self.assertEqual(store.read(initial), initial)
            with sqlite3.connect(db) as con:
                self.assertEqual(con.execute("SELECT count(*) FROM outputs").fetchone()[0], 0)
            replacement = store.handoff(initial, "worker-two")
            rebound = replacement.next(next_cursor, model_state_sha256="a" * 64, random_state_sha256="b" * 64)
            self.assertEqual(candidate.output_key, rebound.output_key)

            def write(con, key):
                con.execute("INSERT INTO outputs VALUES (?, ?)", (key, 3))

            with self.assertRaisesRegex(DatasetReadError, "fenced"):
                store.acknowledge(initial, candidate, write)
            store.acknowledge(replacement, rebound, write)
            self.assertEqual(store.read(initial), rebound)
            self.assertEqual(store.read(initial).cursor.remaining_request(shard.request).start, 3)
            with self.assertRaises(DatasetReadError):
                store.acknowledge(replacement, rebound, write)
            with sqlite3.connect(db) as con:
                self.assertEqual(con.execute("SELECT count(*) FROM outputs").fetchone()[0], 1)

    def test_two_real_connections_one_wins(self):
        fixture = IntegrationContractTest()
        fixture.setUp()
        initial = ApplicationCheckpoint.begin(fixture.select().shard(0, 1), "original")
        with TemporaryDirectory() as path:
            db = Path(path) / "app.db"
            store = LocalCheckpointStore(db)
            store.enroll(initial)

            def attempt(owner):
                try:
                    LocalCheckpointStore(db).handoff(initial, owner)
                    return True
                except DatasetReadError:
                    return False

            with ThreadPoolExecutor(2) as pool:
                self.assertEqual(sum(pool.map(attempt, ("replacement-a", "replacement-b"))), 1)
            self.assertEqual(store.read(initial).generation, 1)
