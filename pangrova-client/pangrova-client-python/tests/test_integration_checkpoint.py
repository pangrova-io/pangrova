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

    def test_receipt_callback_cannot_modify_original_control_table_or_escape_via_trigger(self):
        fixture = IntegrationContractTest()
        fixture.setUp()
        initial = ApplicationCheckpoint.begin(fixture.select().shard(0, 1), "original")
        candidate = initial.next(initial.cursor.advance(0, 3))
        with TemporaryDirectory() as path:
            db = Path(path) / "app.db"
            store = LocalCheckpointStore(db)
            store.enroll(initial)
            with sqlite3.connect(db) as con:
                con.execute("CREATE TABLE outputs (key TEXT PRIMARY KEY)")
                con.execute("CREATE TABLE indirect (key TEXT)")
                con.execute("""CREATE TRIGGER bad_trigger AFTER INSERT ON indirect
                               BEGIN DELETE FROM pangrova_application_checkpoint; END""")
            forbidden = (
                "DELETE FROM pangrova_application_checkpoint",
                "UPDATE pangrova_application_checkpoint SET wire='wrong'",
                "INSERT INTO pangrova_application_checkpoint VALUES ('other','other',0,'wrong',NULL)",
                "DROP TABLE pangrova_application_checkpoint",
                "ALTER TABLE pangrova_application_checkpoint RENAME TO wrong",
                "CREATE TEMP TABLE PANGROVA_APPLICATION_CHECKPOINT (wire TEXT)",
                "CREATE TEMP VIEW pangrova_application_checkpoint AS SELECT 'wrong' AS wire",
                "CREATE TRIGGER bad_owner AFTER UPDATE ON pangrova_application_checkpoint BEGIN SELECT 1; END",
                "CREATE INDEX bad_idx ON pangrova_application_checkpoint (wire)",
                "PRAGMA writable_schema=ON",
                "INSERT INTO indirect VALUES ('indirect')",
            )
            for sql in forbidden:
                def write(con, key):
                    con.execute("INSERT INTO outputs VALUES (?)", (key,))
                    con.execute(sql)
                with self.subTest(sql=sql), self.assertRaises(sqlite3.DatabaseError):
                    store.acknowledge(initial, candidate, write)
                self.assertEqual(store.read(initial), initial)
                with sqlite3.connect(db) as con:
                    self.assertEqual(con.execute("SELECT count(*) FROM outputs").fetchone()[0], 0)
                    self.assertEqual(con.execute("SELECT count(*) FROM indirect").fetchone()[0], 0)

            # Existing owner-table triggers can suppress or modify the
            # trusted update. They are never allowed on the original owner;
            # normal application-table triggers remain allowed.
            for trigger in (
                "CREATE TRIGGER bad_owner BEFORE UPDATE ON pangrova_application_checkpoint BEGIN SELECT RAISE(IGNORE); END",
                "CREATE TRIGGER bad_owner AFTER UPDATE ON pangrova_application_checkpoint BEGIN DELETE FROM pangrova_application_checkpoint; END",
            ):
                with sqlite3.connect(db) as con:
                    con.execute(trigger)
                with self.assertRaisesRegex(DatasetReadError, "control-table triggers"):
                    store.acknowledge(initial, candidate,
                                      lambda con, key: con.execute("INSERT INTO outputs VALUES (?)", (key,)))
                with sqlite3.connect(db) as con:
                    self.assertEqual(con.execute("SELECT count(*) FROM outputs").fetchone()[0], 0)
                    con.execute("DROP TRIGGER bad_owner")
                self.assertEqual(store.read(initial), initial)

            def good_write(con, key):
                # Other ordinary application tables/DDL/DML remain allowed.
                con.execute("CREATE TABLE IF NOT EXISTS app_state (value INTEGER)")
                con.execute("INSERT INTO app_state VALUES (3)")
                con.execute("INSERT INTO outputs VALUES (?)", (key,))
            self.assertEqual(store.acknowledge(initial, candidate, good_write), candidate)
            self.assertEqual(store.read(initial), candidate)
            with sqlite3.connect(db) as con:
                self.assertEqual(con.execute("SELECT value FROM app_state").fetchall(), [(3,)])
                self.assertEqual(con.execute("SELECT key FROM outputs").fetchall(), [(candidate.output_key,)])

    def test_enroll_read_and_schema_require_the_same_original_owner(self):
        fixture = IntegrationContractTest()
        fixture.setUp()
        initial = ApplicationCheckpoint.begin(fixture.select().shard(0, 2), "original")
        foreign = ApplicationCheckpoint.begin(fixture.select().shard(1, 2), "other")
        with TemporaryDirectory() as path:
            db = Path(path) / "app.db"
            store = LocalCheckpointStore(db)
            for sql in (
                "CREATE TRIGGER bad_enroll BEFORE INSERT ON pangrova_application_checkpoint BEGIN SELECT RAISE(IGNORE); END",
                "CREATE TRIGGER bad_enroll AFTER INSERT ON pangrova_application_checkpoint BEGIN DELETE FROM pangrova_application_checkpoint; END",
            ):
                with sqlite3.connect(db) as con:
                    con.execute(sql)
                with self.assertRaisesRegex(DatasetReadError, "control-table triggers"):
                    store.enroll(initial)
                with sqlite3.connect(db) as con:
                    self.assertEqual(con.execute("SELECT count(*) FROM pangrova_application_checkpoint").fetchone()[0], 0)
                    con.execute("DROP TRIGGER bad_enroll")
            store.enroll(initial)
            with sqlite3.connect(db) as con:
                con.execute("UPDATE pangrova_application_checkpoint SET wire=?", (foreign.wire(),))
            with self.assertRaisesRegex(DatasetReadError, "original row identity"):
                store.read(initial)
            with sqlite3.connect(db) as con:
                con.execute("UPDATE pangrova_application_checkpoint SET wire=?", (initial.wire(),))
            self.assertEqual(store.read(initial), initial)

            incompatible = Path(path) / "incompatible.db"
            with sqlite3.connect(incompatible) as con:
                con.execute("""CREATE TABLE pangrova_application_checkpoint (
                    selection TEXT NOT NULL, shard TEXT NOT NULL, epoch INTEGER NOT NULL,
                    wire TEXT NOT NULL, pending_stage_output TEXT)""")
            with self.assertRaisesRegex(DatasetReadError, "control schema"):
                LocalCheckpointStore(incompatible)
            with sqlite3.connect(incompatible) as con:
                self.assertEqual(len(con.execute("PRAGMA table_info(pangrova_application_checkpoint)").fetchall()), 5)

    def test_obsolete_four_column_owner_is_rejected_without_mutating_existing_database(self):
        fixture = IntegrationContractTest()
        fixture.setUp()
        initial = ApplicationCheckpoint.begin(fixture.select().shard(0, 1), "original")
        with TemporaryDirectory() as path:
            db = Path(path) / "obsolete.db"
            with sqlite3.connect(db) as con:
                con.execute("""CREATE TABLE pangrova_application_checkpoint (
                    selection TEXT NOT NULL, shard TEXT NOT NULL, epoch INTEGER NOT NULL,
                    wire TEXT NOT NULL, PRIMARY KEY(selection, shard, epoch))""")
                con.execute("INSERT INTO pangrova_application_checkpoint VALUES (?, ?, ?, ?)",
                            (initial.selection_digest, initial.shard_id, initial.epoch, initial.wire()))
                con.execute("CREATE TABLE application_records(value TEXT)")
                con.execute("INSERT INTO application_records VALUES ('preserved')")
                schema = con.execute("SELECT sql FROM sqlite_schema ORDER BY name").fetchall()
                rows = con.execute("SELECT * FROM pangrova_application_checkpoint").fetchall()

            with self.assertRaisesRegex(DatasetReadError, "control schema"):
                LocalCheckpointStore(db)

            with sqlite3.connect(db) as con:
                self.assertEqual(con.execute("SELECT sql FROM sqlite_schema ORDER BY name").fetchall(), schema)
                self.assertEqual(con.execute("SELECT * FROM pangrova_application_checkpoint").fetchall(), rows)
                self.assertEqual(con.execute("SELECT * FROM application_records").fetchall(), [("preserved",)])
                self.assertEqual(len(con.execute("PRAGMA table_info(pangrova_application_checkpoint)").fetchall()), 4)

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
