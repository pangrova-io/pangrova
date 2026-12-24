import io
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from dataclasses import replace
from hashlib import sha256
import unittest

from pangrova import Client, ConnectionError, ProtocolError, RequestError
from pangrova.dataset import DatasetReadError
from pangrova.files import FileClient, FileLocation, FileSpace
from pangrova.integrations import (ApplicationCheckpoint, LocalCheckpointStore,
                                   FileOutputIntent, FileOutputOutcomeUncertain, FileOutputRosterIntent,
                                   submit_stage_output_with_authority,
                                   FileOutputRosterAttempt, FileRosterOutputAuthority, submit_file_roster_with_authority)
from pangrova.integrations._output import (StageOutputIntent, VerifiedStageArtifact, require_published_stage_output,
                                          submit_or_observe_stage_output, verify_acknowledged_stage_artifact)
from pangrova.stage import StageClient, StageSource
from test_client import CoordinatorFixture, coordinator
from test_files import FileFixture
import test_integration_contract
from stage_output_fixture import ExternalStageAuthorityFixture, lost_post_stage, receipt_fixture_intent
from ecosystem_file_driver_fixture import single_put_stage_driver_fixture


def submit_one_roster(owner, previous, files, stage, intent, payload, **options):
    roster = FileOutputRosterIntent((intent,))
    supplied = None if payload is None else {intent.location.path: payload}
    if isinstance(owner, LocalCheckpointStore):
        return owner.submit_file_outputs(previous, files, stage, roster, supplied, **options)
    return submit_file_roster_with_authority(owner, previous, files, stage, roster, supplied, **options)


class StageOutputTest(unittest.TestCase):
    def test_known_upload_original_head_bytes_and_terminal_stage_receipts(self):
        fixture = test_integration_contract.IntegrationContractTest()
        fixture.setUp()
        checkpoint = ApplicationCheckpoint.begin(fixture.select().shard(0, 1), "owner")
        candidate = checkpoint.next(checkpoint.cursor.advance(0, 3))
        location = FileLocation("stages", "lake", "data", "incoming", "images/item.png")
        worker = FileFixture(3)
        worker.version = "put-version"
        worker.head_immutable_version = worker.version
        with worker.worker() as origin, coordinator(worker.coord(origin)) as endpoint:
            with Client(endpoint, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[origin], allow_insecure=True)
                uploaded = files.put_file(location, io.BytesIO(b"xxx"), size=3)
                artifact = verify_acknowledged_stage_artifact(
                    files, uploaded, sha256(b"xxx").hexdigest(), "image/png", max_bytes=3, timeout=3)
                with self.assertRaises(DatasetReadError):
                    verify_acknowledged_stage_artifact(files, uploaded, sha256(b"yyy").hexdigest(), "image/png",
                                                       max_bytes=3, timeout=3)
                with self.assertRaises(ValueError):
                    verify_acknowledged_stage_artifact(files, uploaded, sha256(b"xxx").hexdigest(), "image/png",
                                                       max_bytes=2, timeout=3)
        self.assertEqual(sum(item[0] == "PUT" for item in worker.requests), 1)
        intent = StageOutputIntent(candidate, "a" * 64, "11111111-1111-1111-1111-111111111111",
                                   "22222222-2222-2222-2222-222222222222", (artifact,))
        self.assertEqual(StageOutputIntent.from_wire(intent.wire()), intent)
        changed = replace(intent, artifacts=(replace(artifact, source=replace(artifact.source,
                                                  immutable_version_id="other")),))
        self.assertEqual(changed.request.import_id, intent.request.import_id)
        self.assertNotEqual(changed.request.request_sha256(), intent.request.request_sha256())
        control = CoordinatorFixture()
        status = dict(importId=intent.request.import_id, state="PUBLISHED", requestedSources=1,
                      discoveredSources=1, manifestSha256="b" * 64, requestSha256=intent.request.request_sha256())
        source = dict(ordinal=0, relativePath=artifact.source.relative_path, phase="PUBLISHED",
                      sourceSha256="c" * 64, sizeBytes=3, contentSha256=artifact.content_sha256,
                      mimeType="image/png", discoveryFailureCode=None)
        calls = []

        def respond(method, path, body):
            calls.append(method)
            if method == "POST":
                self.assertEqual(body, intent.request.to_wire())
                return 202, dict(status)
            if "/sources?" in path:
                return 200, dict(status=status, offset=0, nextOffset=None, sources=[dict(source)])
            return 200, dict(status)

        control.override = respond
        saved = []

        def mark(value):
            if saved:
                if saved[0] != value:
                    raise ValueError("Changed original attempt")
                return False
            saved.append(value)
            return True

        with coordinator(control) as endpoint, Client(endpoint, allow_insecure=True) as client:
            stage = StageClient(client)
            self.assertEqual(submit_or_observe_stage_output(stage, intent, mark).state, "PUBLISHED")
            self.assertEqual(submit_or_observe_stage_output(stage, intent, mark).state, "PUBLISHED")
            self.assertEqual(require_published_stage_output(stage, intent).manifest_sha256, "b" * 64)
            with self.assertRaises(ValueError):
                submit_or_observe_stage_output(stage, changed, mark)
            source["contentSha256"] = "f" * 64
            with self.assertRaises(DatasetReadError):
                require_published_stage_output(stage, intent)
        self.assertEqual(calls.count("POST"), 1)




class FrozenStagePageTest(unittest.TestCase):
    def test_second_page_must_match_original_terminal_identity_before_yield(self):
        _, intent = receipt_fixture_intent()
        control = CoordinatorFixture()
        status = dict(importId=intent.request.import_id, state="PUBLISHED", requestedSources=2,
                      discoveredSources=2, manifestSha256="b" * 64, requestSha256=intent.request.request_sha256())
        sources = [dict(ordinal=ordinal, relativePath=artifact.source.relative_path, phase="PUBLISHED",
                        sourceSha256="c" * 64, sizeBytes=artifact.source.size_bytes,
                        contentSha256=artifact.content_sha256, mimeType=artifact.mime_type,
                        discoveryFailureCode=None) for ordinal, artifact in enumerate(intent.artifacts)]
        changes = {}
        calls = []

        def respond(method, path, body):
            self.assertEqual(method, "GET")
            if "/sources?" not in path:
                return 200, status
            offset = 1 if "offset=1" in path else 0
            calls.append(offset)
            page_status = {**status, **changes} if offset else status
            return 200, dict(status=page_status, offset=offset,
                             nextOffset=None if offset else 1, sources=[sources[offset]])

        control.override = respond
        with coordinator(control) as endpoint, Client(endpoint, allow_insecure=True) as client:
            stage = StageClient(client)
            expected = stage.status_for(intent.request)
            self.assertEqual(tuple(row.relative_path for row in stage.iter_sources(
                intent.request.import_id, page_size=1, expected_status=expected)),
                tuple(artifact.source.relative_path for artifact in intent.artifacts))
            self.assertEqual(calls, [0, 1])
            for mutation in ({"manifestSha256": "e" * 64}, {"requestSha256": "d" * 64},
                             {"requestSha256": None}, {"requestedSources": 1, "discoveredSources": 1},
                             {"state": "RUNNING"}):
                changes.clear()
                changes.update(mutation)
                with self.subTest(mutation=mutation):
                    with closing(stage.iter_sources(
                            intent.request.import_id, page_size=1, expected_status=expected)) as pages:
                        self.assertEqual(next(pages).relative_path, sources[0]["relativePath"])
                        with self.assertRaises(ProtocolError):
                            next(pages)


class DurableStageOutputTest(unittest.TestCase):
    def intent(self, initial):
        source = VerifiedStageArtifact(FileSpace("stages", "lake", "data", "incoming"),
                                       StageSource("images/item.png", "immutable", 3),
                                       sha256(b"xxx").hexdigest(), "image/png")
        return StageOutputIntent(initial.next(initial.cursor.advance(0, 3)), "a"*64,
                                 "11111111-1111-1111-1111-111111111111",
                                 "22222222-2222-2222-2222-222222222222", (source,))

    def test_reopened_current_schema_lost_post_takeover_rollback_and_exact_receipt(self):
        fixture = test_integration_contract.IntegrationContractTest()
        fixture.setUp()
        initial = ApplicationCheckpoint.begin(fixture.select().shard(0, 1), "original")
        intent = self.intent(initial)
        with TemporaryDirectory() as directory:
            database = Path(directory) / "application.db"
            # Reopen the exact current owner with its original pending column.
            with sqlite3.connect(database) as con:
                con.execute("""CREATE TABLE pangrova_application_checkpoint (
                            selection TEXT NOT NULL, shard TEXT NOT NULL, epoch INTEGER NOT NULL, wire TEXT NOT NULL,
                            pending_stage_output TEXT, PRIMARY KEY(selection, shard, epoch))""")
                con.execute("INSERT INTO pangrova_application_checkpoint VALUES (?, ?, ?, ?, ?)",
                            (initial.selection_digest, initial.shard_id, initial.epoch, initial.wire(), None))
                con.execute("CREATE TABLE output_receipts (key TEXT PRIMARY KEY, manifest TEXT NOT NULL)")
            store = LocalCheckpointStore(database)
            self.assertEqual(store.read(initial), initial)
            self.assertIsNone(store.pending_stage_output(initial))

            def write(con, key, status):
                self.assertEqual(key, intent.candidate.output_key)
                con.execute("INSERT INTO output_receipts VALUES (?, ?)", (key, status.manifest_sha256))

            def failed_write(con, key, status):
                write(con, key, status)
                raise IOError("crash before local commit")

            with lost_post_stage(intent) as (endpoint, calls, state), Client(endpoint, allow_insecure=True) as client:
                stage = StageClient(client)
                with self.assertRaises(ConnectionError):
                    store.submit_stage_output(initial, stage, intent)
                self.assertEqual(calls, ["POST"])
                self.assertEqual(store.read(initial), initial)
                store = LocalCheckpointStore(database)
                self.assertEqual(store.pending_stage_output(initial), intent)
                with self.assertRaises(DatasetReadError):
                    store.acknowledge(initial, intent.candidate, lambda *_: None)
                with self.assertRaises(DatasetReadError):
                    store.submit_stage_output(initial, stage, replace(intent, transform_sha256="d"*64))
                self.assertEqual(calls, ["POST"])
                replacement = store.handoff(initial, "replacement")
                self.assertEqual(store.pending_stage_output(replacement), intent)
                with self.assertRaises(DatasetReadError):
                    store.submit_stage_output(initial, stage, intent)
                self.assertEqual(calls, ["POST"])
                state["authorized"] = False
                with self.assertRaises(RequestError):
                    store.submit_stage_output(replacement, stage, intent)
                state["authorized"] = True
                self.assertEqual(store.submit_stage_output(replacement, stage, intent).state, "PUBLISHED")
                state["bad_digest"] = True
                with self.assertRaises(DatasetReadError):
                    store.confirm_stage_output(replacement, stage, intent, write)
                state["bad_digest"] = False
                for changed in ({"manifestSha256": "e" * 64}, {"requestSha256": "d" * 64},
                                {"requestSha256": None}):
                    state["page_status"] = changed
                    with self.assertRaises((ProtocolError, DatasetReadError)):
                        store.confirm_stage_output(replacement, stage, intent, write)
                    self.assertEqual(store.read(replacement), replacement)
                    self.assertEqual(store.pending_stage_output(replacement), intent)
                    with sqlite3.connect(database) as con:
                        self.assertEqual(con.execute("SELECT count(*) FROM output_receipts").fetchone()[0], 0)
                state["page_status"] = {}
                with self.assertRaises(IOError):
                    store.confirm_stage_output(replacement, stage, intent, failed_write)
                self.assertEqual(store.read(replacement), replacement)
                self.assertEqual(store.pending_stage_output(replacement), intent)
                with sqlite3.connect(database) as con:
                    self.assertEqual(con.execute("SELECT count(*) FROM output_receipts").fetchone()[0], 0)
                # A restarted application confirms the original saved evidence, once.
                store = LocalCheckpointStore(database)
                confirmed = store.confirm_stage_output(replacement, stage, intent, write)
                self.assertEqual(confirmed.cursor, intent.candidate.cursor)
                self.assertEqual(confirmed.generation, replacement.generation)
                self.assertEqual(store.read(replacement), confirmed)
                self.assertIsNone(store.pending_stage_output(confirmed))
                with self.assertRaises(DatasetReadError):
                    store.confirm_stage_output(replacement, stage, intent, write)
                self.assertEqual(calls.count("POST"), 1)
            with sqlite3.connect(database) as con:
                self.assertEqual(con.execute("SELECT * FROM output_receipts").fetchall(),
                                 [(intent.candidate.output_key, "b"*64)])

    def test_false_first_post_license_is_never_returned_if_control_reservation_is_suppressed(self):
        fixture = test_integration_contract.IntegrationContractTest()
        fixture.setUp()
        initial = ApplicationCheckpoint.begin(fixture.select().shard(0, 1), "original")
        intent = self.intent(initial)
        with TemporaryDirectory() as directory:
            database = Path(directory) / "application.db"
            store = LocalCheckpointStore(database)
            store.enroll(initial)
            for sql in (
                "CREATE TRIGGER bad_reserve BEFORE UPDATE OF pending_stage_output ON pangrova_application_checkpoint BEGIN SELECT RAISE(IGNORE); END",
                "CREATE TRIGGER bad_reserve AFTER UPDATE OF pending_stage_output ON pangrova_application_checkpoint BEGIN UPDATE pangrova_application_checkpoint SET pending_stage_output=NULL; END",
            ):
                with sqlite3.connect(database) as con:
                    con.execute(sql)
                with self.assertRaisesRegex(DatasetReadError, "control-table triggers"):
                    store.reserve_stage_output(initial, intent)
                with lost_post_stage(intent) as (endpoint, calls, state), Client(endpoint, allow_insecure=True) as client:
                    with self.assertRaisesRegex(DatasetReadError, "control-table triggers"):
                        store.submit_stage_output(initial, StageClient(client), intent)
                    self.assertEqual(calls, [])
                with sqlite3.connect(database) as con:
                    self.assertIsNone(con.execute("SELECT pending_stage_output FROM pangrova_application_checkpoint").fetchone()[0])
                    con.execute("DROP TRIGGER bad_reserve")
                self.assertEqual(store.read(initial), initial)
            self.assertTrue(store.reserve_stage_output(initial, intent))
            self.assertEqual(store.pending_stage_output(initial), intent)
            self.assertFalse(store.reserve_stage_output(initial, intent))

    def test_crash_after_reservation_before_post_and_two_real_connections(self):
        fixture = test_integration_contract.IntegrationContractTest()
        fixture.setUp()
        initial = ApplicationCheckpoint.begin(fixture.select().shard(0, 1), "original")
        intent = self.intent(initial)
        with TemporaryDirectory() as directory:
            database = Path(directory) / "application.db"
            store = LocalCheckpointStore(database)
            store.enroll(initial)
            with ThreadPoolExecutor(2) as pool:
                outcomes = list(pool.map(lambda _: LocalCheckpointStore(database).reserve_stage_output(initial, intent),
                                         range(2)))
            self.assertEqual(sorted(outcomes), [False, True])
            # No POST was sent by either application. The durable marker still
            # forbids blind replay, even if GET truthfully says no known request.
            with lost_post_stage(intent) as (endpoint, calls, state), Client(endpoint, allow_insecure=True) as client:
                store = LocalCheckpointStore(database)
                with self.assertRaises(RequestError):
                    store.submit_stage_output(initial, StageClient(client), intent)
                self.assertEqual(calls, ["GET"])
                self.assertFalse(state["submitted"])
                self.assertEqual(store.read(initial), initial)
                self.assertEqual(store.pending_stage_output(initial), intent)

class KnownPositiveFileDriverTest(unittest.TestCase):
    payload = b"\x00actual-ordinary-output\xff"

    def build(self):
        fixture = test_integration_contract.IntegrationContractTest()
        fixture.setUp()
        initial = ApplicationCheckpoint.begin(fixture.select().shard(0, 1), "original")
        candidate = initial.next(initial.cursor.advance(0, 3))
        space = FileSpace("stages", "lake", "data", "incoming")
        intent = FileOutputIntent.for_payload(candidate, "a"*64, "11111111-1111-1111-1111-111111111111",
                                              "22222222-2222-2222-2222-222222222222", space, "dedicated-output",
                                              self.payload)
        artifact = VerifiedStageArtifact(space, StageSource(intent.location.path, "actual-single-put-v1",
                                                           len(self.payload)), intent.content_sha256,
                                         "application/octet-stream")
        stage_intent = StageOutputIntent(candidate, intent.transform_sha256, intent.stage_id,
                                         intent.destination_table_id, (artifact,))
        return initial, intent, stage_intent

    def test_actual_positive_single_put_and_original_stage_receipt_same_application_owner(self):
        initial, intent, expected = self.build()
        self.assertEqual(FileOutputIntent.from_wire(intent.wire()), intent)
        attempt = FileOutputRosterAttempt(FileOutputRosterIntent((intent,)), entered=True)
        self.assertEqual(FileOutputRosterAttempt.from_wire(attempt.wire()), attempt)
        with TemporaryDirectory() as directory:
            directory = Path(directory)
            db = directory / "app.db"
            # Reopen a pre-existing exact current checkpoint owner.
            with sqlite3.connect(db) as con:
                con.execute("""CREATE TABLE pangrova_application_checkpoint (
                            selection TEXT NOT NULL, shard TEXT NOT NULL, epoch INTEGER NOT NULL, wire TEXT NOT NULL,
                            pending_stage_output TEXT, PRIMARY KEY(selection, shard, epoch))""")
                con.execute("INSERT INTO pangrova_application_checkpoint VALUES (?,?,?,?,?)",
                            (initial.selection_digest, initial.shard_id, initial.epoch, initial.wire(), None))
            store = LocalCheckpointStore(db)
            with single_put_stage_driver_fixture(directory, intent, expected) as (endpoint, origin, cert, state, local):
                state["before_put"] = lambda: self.assertEqual(
                    LocalCheckpointStore(db).pending_file_roster_output(initial), FileOutputRosterAttempt(FileOutputRosterIntent((intent,)), entered=True))
                with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    with self.assertRaisesRegex(ValueError, "frozen application attempt"):
                        submit_one_roster(store, initial, files, stage, intent, self.payload + b"x")
                    with self.assertRaisesRegex(DatasetReadError, "Every unentered FILE"):
                        submit_one_roster(store, initial, files, stage, intent, None)
                    self.assertIsNone(store.pending_file_roster_output(initial))
                    with Client(endpoint, token="other-fixture-token", ca_file=cert) as other:
                        with self.assertRaisesRegex(ValueError, "one original authenticated client"):
                            submit_one_roster(store, initial, files, StageClient(other), intent, self.payload)
                    self.assertIsNone(store.pending_file_roster_output(initial))
                    self.assertEqual(state["grants"], {})
                    actual, status = submit_one_roster(store, initial, files, stage, intent, self.payload,
                                                               window_bytes=5)
                    self.assertEqual(actual, expected)
                    self.assertEqual(status.state, "PUBLISHED")
                    self.assertEqual(local.read_bytes(), self.payload)
                    self.assertEqual(store.pending_stage_output(initial), expected)
                    self.assertIsNone(store.pending_file_roster_output(initial))
                    self.assertEqual(store.read(initial), initial)
                    self.assertEqual(state["put"], 1)
                    self.assertEqual(state["stage"], 1)
                    self.assertGreater(state["get"], 1)
                    with self.assertRaisesRegex(DatasetReadError, "no (new )?FILE write"):
                        submit_one_roster(store, initial, files, stage, intent, self.payload)
                    with sqlite3.connect(db) as con:
                        con.execute("CREATE TABLE app_outputs (key TEXT, manifest TEXT)")
                    confirmed = store.confirm_stage_output(initial, stage, actual,
                        lambda con, key, status: con.execute("INSERT INTO app_outputs VALUES (?,?)",
                                                             (key, status.manifest_sha256)))
                    self.assertEqual(confirmed, intent.candidate)
                    self.assertIsNone(store.pending_stage_output(confirmed))
                    self.assertEqual(state["put"], 1)
                    self.assertEqual(state["stage"], 1)
            with sqlite3.connect(db) as con:
                self.assertEqual(con.execute("SELECT * FROM app_outputs").fetchall(),
                                 [(intent.candidate.output_key, "b"*64)])

    @staticmethod
    def historical_v2(db, intent, ack):
        value = {"version": 2, "kind": "single_put_stage_output", "intent": intent.wire(),
                 "acknowledged": ack.to_dict() if ack is not None else None}
        raw = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
        with sqlite3.connect(db) as con:
            con.execute("UPDATE pangrova_application_checkpoint SET pending_stage_output=?", (raw,))
        return raw

    def test_explicit_v2_known_actual_ack_migration_single_canonical_driver(self):
        initial, intent, expected = self.build()
        with TemporaryDirectory() as directory:
            directory = Path(directory)
            db = directory / "app.db"
            store = LocalCheckpointStore(db)
            store.enroll(initial)
            with single_put_stage_driver_fixture(directory, intent, expected) as (endpoint, origin, cert, state, _):
                with Client(endpoint, token="fixture-token", ca_file=cert, max_retries=0) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    # Model actual previous binary: one durable entered V2 then actual old PUT ACK.
                    self.historical_v2(db, intent, None)
                    ack = files.put_file(intent.location, io.BytesIO(self.payload), size=intent.size)
                    raw = self.historical_v2(db, intent, ack)
                    with self.assertRaisesRegex(DatasetReadError, "explicit migrate_file_output_v2"):
                        store.pending_file_roster_output(initial)
                    with self.assertRaisesRegex(DatasetReadError, "explicit migrate_file_output_v2"):
                        submit_one_roster(store, initial, files, stage, intent, self.payload)
                    with sqlite3.connect(db) as con:
                        self.assertEqual(con.execute("SELECT pending_stage_output FROM pangrova_application_checkpoint")
                                         .fetchone()[0], raw)
                        con.execute("""CREATE TRIGGER interrupt_conversion BEFORE UPDATE ON
                                       pangrova_application_checkpoint BEGIN SELECT RAISE(IGNORE); END""")
                    with self.assertRaises(DatasetReadError):
                        store.migrate_file_output_v2(initial)
                    with sqlite3.connect(db) as con:
                        self.assertEqual(con.execute("SELECT pending_stage_output FROM pangrova_application_checkpoint")
                                         .fetchone()[0], raw)
                        con.execute("DROP TRIGGER interrupt_conversion")
                    migrated = LocalCheckpointStore(db).migrate_file_output_v2(initial)
                    self.assertEqual(migrated, FileOutputRosterAttempt(FileOutputRosterIntent((intent,)), (ack,)))
                    self.assertEqual(LocalCheckpointStore(db).pending_file_roster_output(initial), migrated)
                    self.assertEqual((state["put"], state["head"], state["get"], state["stage"]), (1, 0, 0, 0))
                    with self.assertRaises(DatasetReadError):
                        store.migrate_file_output_v2(initial)
                    actual, status = submit_one_roster(store, initial, files, stage, intent, None)
                    self.assertEqual((actual, status.state), (expected, "PUBLISHED"))
                    self.assertEqual((state["put"], state["stage"]), (1, 1))
                    self.assertEqual(store.pending_stage_output(initial), expected)

    def test_v2_unknown_remains_entered_and_stale_or_malformed_cannot_migrate(self):
        initial, intent, expected = self.build()
        for mode in ("unknown", "lost_ack", "takeover", "invalid", "wrong_ack"):
            with self.subTest(mode=mode), TemporaryDirectory() as directory:
                directory = Path(directory)
                db = directory / "app.db"
                store = LocalCheckpointStore(db)
                store.enroll(initial)
                raw = self.historical_v2(db, intent, None)
                with single_put_stage_driver_fixture(directory, intent, expected) as (endpoint, origin, cert, state, _):
                    with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                        files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                        if mode == "takeover":
                            replacement = store.handoff(initial, "replacement")
                            with self.assertRaises(DatasetReadError):
                                store.migrate_file_output_v2(initial)
                            with self.assertRaisesRegex(DatasetReadError, "Drain the previous FILE owner"):
                                store.migrate_file_output_v2(replacement)
                        elif mode == "invalid":
                            with sqlite3.connect(db) as con:
                                con.execute("UPDATE pangrova_application_checkpoint SET pending_stage_output=?",
                                            (" " + raw,))
                            with self.assertRaisesRegex(DatasetReadError, "exact saved evidence"):
                                store.migrate_file_output_v2(initial)
                        elif mode == "wrong_ack":
                            ack = files.put_file(intent.location, io.BytesIO(self.payload), size=intent.size)
                            bad = self.historical_v2(db, intent, replace(ack, size=ack.size + 1))
                            with self.assertRaisesRegex(ValueError, "differs from the frozen output"):
                                store.migrate_file_output_v2(initial)
                            with sqlite3.connect(db) as con:
                                self.assertEqual(con.execute("SELECT pending_stage_output FROM pangrova_application_checkpoint")
                                                 .fetchone()[0], bad)
                        else:
                            if mode == "lost_ack":
                                # Actual old provider write entered with no durable ACK.
                                state["lost_ack"] = True
                                with self.assertRaises(ConnectionError):
                                    files.put_file(intent.location, io.BytesIO(self.payload), size=intent.size)
                                state["lost_ack"] = False
                            migrated = store.migrate_file_output_v2(initial)
                            self.assertTrue(migrated.entered)
                            self.assertFalse(migrated.complete)
                            for payload in (None, self.payload):
                                with self.assertRaises(FileOutputOutcomeUncertain):
                                    submit_one_roster(LocalCheckpointStore(db), initial, files, stage, intent, payload)
                        puts = 1 if mode in ("lost_ack", "wrong_ack") else 0
                        self.assertEqual((state["put"], state["head"], state["get"], state["stage"]), (puts, 0, 0, 0))
                        self.assertEqual(len(state["grants"]), puts)

    def test_removed_v2_external_authority_cannot_enter_provider_or_stage(self):
        initial, intent, expected = self.build()

        class ObsoleteOwner(ExternalStageAuthorityFixture):
            def reserve_file_output(self, *args, **kwargs):
                raise AssertionError("Retired V2 authority must never be called")

        with TemporaryDirectory() as directory:
            directory = Path(directory)
            owner = ObsoleteOwner(directory / "external.db")
            owner.enroll(initial)
            self.assertNotIsInstance(owner, FileRosterOutputAuthority)
            with single_put_stage_driver_fixture(directory, intent, expected) as (endpoint, origin, cert, state, _):
                with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    with self.assertRaisesRegex(TypeError, "FILE roster output authority"):
                        submit_file_roster_with_authority(owner, initial, files, stage,
                            FileOutputRosterIntent((intent,)), {intent.location.path: self.payload})
                    self.assertEqual((state["put"], state["head"], state["get"], state["stage"]), (0, 0, 0, 0))
                    self.assertEqual(state["grants"], {})

    def test_actual_lost_put_ack_remains_unknown_and_never_reuses_path(self):
        initial, intent, expected = self.build()
        with TemporaryDirectory() as directory:
            directory = Path(directory)
            db = directory / "app.db"
            store = LocalCheckpointStore(db)
            store.enroll(initial)
            with single_put_stage_driver_fixture(directory, intent, expected) as (endpoint, origin, cert, state, local):
                state["lost_ack"] = True
                with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    with self.assertRaises(FileOutputOutcomeUncertain):
                        submit_one_roster(store, initial, files, stage, intent, self.payload)
                    self.assertEqual(local.read_bytes(), self.payload)
                    self.assertEqual(store.pending_file_roster_output(initial), FileOutputRosterAttempt(FileOutputRosterIntent((intent,)), entered=True))
                    self.assertEqual(state["put"], 1)
                    self.assertEqual(state["head"], 0)
                    self.assertEqual(state["get"], 0)
                    self.assertEqual(state["stage"], 0)
                    state["lost_ack"] = False
                    with self.assertRaises(FileOutputOutcomeUncertain):
                        submit_one_roster(store, initial, files, stage, intent, None)
                    with self.assertRaises(FileOutputOutcomeUncertain):
                        submit_one_roster(store, initial, files, stage, intent, self.payload)
                    with self.assertRaisesRegex(DatasetReadError, "Changed original durable FILE"):
                        submit_one_roster(store, initial, files, stage, replace(intent, transform_sha256="f"*64),
                                                 self.payload)
                    changed_path = replace(intent.location, path="other-output/" + intent.location.path.rsplit("/", 1)[1])
                    with self.assertRaisesRegex(DatasetReadError, "Changed original durable FILE"):
                        submit_one_roster(store, initial, files, stage, replace(intent, location=changed_path),
                                                 self.payload)
                    with self.assertRaises(DatasetReadError):
                        store.submit_stage_output(initial, stage, expected)
                    replacement = store.handoff(initial, "replacement")
                    self.assertEqual(store.pending_file_roster_output(replacement), FileOutputRosterAttempt(FileOutputRosterIntent((intent,)), entered=True))
                    with self.assertRaises(FileOutputOutcomeUncertain):
                        submit_one_roster(store, replacement, files, stage, intent, self.payload)
                    self.assertEqual(store.read(initial), replacement)
                    self.assertEqual(state["put"], 1)
                    self.assertEqual(state["stage"], 0)
                    self.assertEqual(state["head"], 0)

    def test_saved_actual_ack_reopens_read_only_and_exactly_once_stage_attempt(self):
        initial, intent, expected = self.build()
        with TemporaryDirectory() as directory:
            directory = Path(directory)
            db = directory / "app.db"
            store = LocalCheckpointStore(db)
            store.enroll(initial)
            with single_put_stage_driver_fixture(directory, intent, expected) as (endpoint, origin, cert, state, local):
                state["bad_head"] = True
                with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    with self.assertRaisesRegex(DatasetReadError, "metadata differs"):
                        submit_one_roster(store, initial, files, stage, intent, self.payload)
                    saved = LocalCheckpointStore(db).pending_file_roster_output(initial)
                    self.assertEqual(saved.acknowledged[0].version, "actual-single-put-v1")
                    self.assertEqual(saved.acknowledged[0].location, intent.location)
                    self.assertEqual(store.read(initial), initial)
                    self.assertEqual(state["put"], 1)
                    self.assertEqual(state["stage"], 0)
                    state["bad_head"] = False
                    state["deny_read"] = True
                    with self.assertRaises(RequestError):
                        submit_one_roster(store, initial, files, stage, intent, self.payload)
                    self.assertEqual(state["put"], 1)
                    self.assertEqual(state["stage"], 0)
                    state["deny_read"] = False
                    state["bad_get"] = True
                    with self.assertRaisesRegex(DatasetReadError, "bytes differ"):
                        submit_one_roster(store, initial, files, stage, intent, self.payload)
                    self.assertEqual(state["put"], 1)
                    self.assertEqual(state["stage"], 0)
                    state["bad_get"] = False
                    # Restart: restore only the durable original intent and
                    # ACK, create a fresh authenticated client, no payload.
                    reopened = LocalCheckpointStore(db)
                    frozen = reopened.pending_file_roster_output(initial).intent.outputs[0]
                    with Client(endpoint, token="fixture-token", ca_file=cert) as replacement_client:
                        actual, status = submit_one_roster(reopened,
                            initial, FileClient(replacement_client, worker_origins=[origin], ca_file=cert),
                            StageClient(replacement_client), frozen, None)
                    self.assertEqual(actual, expected)
                    self.assertEqual(status.state, "PUBLISHED")
                    self.assertEqual(state["put"], 1)
                    self.assertEqual(state["stage"], 1)
                    self.assertEqual(store.pending_stage_output(initial), expected)

    def test_pre_dispatch_crash_denied_write_and_stage_unknown_do_not_invent_another_put(self):
        initial, intent, expected = self.build()
        for mode in ("before_put_crash", "denied_write", "stage_unknown", "known_ack_handoff"):
            with self.subTest(mode=mode), TemporaryDirectory() as directory:
                directory = Path(directory)
                db = directory / "app.db"
                store = LocalCheckpointStore(db)
                store.enroll(initial)
                with single_put_stage_driver_fixture(directory, intent, expected) as (endpoint, origin, cert, state, local):
                    with Client(endpoint, token="fixture-token", ca_file=cert, max_retries=0) as client:
                        files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                        if mode == "before_put_crash":
                            _, first = store.claim_file_roster_next(
                                initial, FileOutputRosterIntent((intent,)), frozenset({intent.location.path}))
                            self.assertEqual(first, intent)
                        elif mode == "denied_write":
                            state["deny_write"] = True
                        elif mode == "stage_unknown":
                            state["stage_lost"] = True
                        else:
                            state["bad_get"] = True
                        if mode in ("before_put_crash", "denied_write"):
                            with self.assertRaises(FileOutputOutcomeUncertain):
                                submit_one_roster(store, initial, files, stage, intent, self.payload)
                            self.assertEqual(store.pending_file_roster_output(initial), FileOutputRosterAttempt(FileOutputRosterIntent((intent,)), entered=True))
                            state["deny_write"] = False
                            with self.assertRaises(FileOutputOutcomeUncertain):
                                submit_one_roster(store, initial, files, stage, intent, None)
                            self.assertEqual(state["put"], 0)
                            self.assertEqual(state["stage"], 0)
                        elif mode == "stage_unknown":
                            with self.assertRaises(RequestError):
                                submit_one_roster(store, initial, files, stage, intent, self.payload)
                            self.assertEqual(store.pending_stage_output(initial), expected)
                            self.assertEqual(state["put"], 1)
                            self.assertEqual(state["stage"], 1)
                            with self.assertRaisesRegex(DatasetReadError, "no (new )?FILE write"):
                                submit_one_roster(store, initial, files, stage, intent, self.payload)
                            self.assertEqual(store.submit_stage_output(initial, stage, expected).state, "PUBLISHED")
                            self.assertEqual(state["stage_get"], 1)
                            self.assertEqual(state["put"], 1)
                            self.assertEqual(state["stage"], 1)
                        else:
                            with self.assertRaisesRegex(DatasetReadError, "bytes differ"):
                                submit_one_roster(store, initial, files, stage, intent, self.payload)
                            replacement = store.handoff(initial, "replacement")
                            self.assertEqual(store.pending_file_roster_output(replacement).acknowledged[0].version, "actual-single-put-v1")
                            state["bad_get"] = False
                            with self.assertRaisesRegex(DatasetReadError, "Drain the previous FILE owner"):
                                submit_one_roster(store, replacement, files, stage, intent, None)
                            self.assertEqual(state["put"], 1)
                            self.assertEqual(state["stage"], 0)

    def test_two_connections_one_file_dispatch_and_failed_ack_persistence_remain_closed(self):
        from threading import Event
        initial, intent, expected = self.build()
        for fail_persist in (False, True):
            with self.subTest(fail_persist=fail_persist), TemporaryDirectory() as directory:
                directory = Path(directory)
                db = directory / "app.db"
                store = LocalCheckpointStore(db)
                store.enroll(initial)
                ready, release = Event(), Event()

                def before_put():
                    ready.set()
                    if not release.wait(10):
                        raise AssertionError("Fixture second owner did not observe pending attempt")

                def before_ack():
                    if fail_persist:
                        with sqlite3.connect(db) as con:
                            con.execute("""CREATE TRIGGER bad_ack BEFORE UPDATE ON pangrova_application_checkpoint
                                           BEGIN SELECT RAISE(IGNORE); END""")

                with single_put_stage_driver_fixture(directory, intent, expected) as (endpoint, origin, cert, state, local):
                    state["before_put"] = before_put
                    state["before_ack"] = before_ack

                    def perform():
                        with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                            return submit_one_roster(LocalCheckpointStore(db),
                                initial, FileClient(client, worker_origins=[origin], ca_file=cert),
                                StageClient(client), intent, self.payload)

                    with ThreadPoolExecutor(2) as pool:
                        one = pool.submit(perform)
                        try:
                            self.assertTrue(ready.wait(10))
                            self.assertEqual(store.pending_file_roster_output(initial), FileOutputRosterAttempt(FileOutputRosterIntent((intent,)), entered=True))
                            with self.assertRaises(FileOutputOutcomeUncertain):
                                pool.submit(perform).result(timeout=5)
                        finally:
                            release.set()
                        if fail_persist:
                            with self.assertRaises(FileOutputOutcomeUncertain):
                                one.result(timeout=10)
                            with sqlite3.connect(db) as con:
                                con.execute("DROP TRIGGER bad_ack")
                            self.assertEqual(store.pending_file_roster_output(initial), FileOutputRosterAttempt(FileOutputRosterIntent((intent,)), entered=True))
                            with self.assertRaises(FileOutputOutcomeUncertain):
                                perform()
                            self.assertEqual(state["stage"], 0)
                        else:
                            self.assertEqual(one.result(timeout=10)[0], expected)
                            self.assertEqual(store.pending_stage_output(initial), expected)
                            self.assertEqual(state["stage"], 1)
                    self.assertEqual(state["put"], 1)


class ExternalSingleFileAuthorityTest(unittest.TestCase):
    payload = KnownPositiveFileDriverTest.payload

    def build(self):
        return KnownPositiveFileDriverTest().build()

    def test_actual_tls_external_single_put_stage_and_original_application_cas(self):
        initial, intent, expected = self.build()
        with TemporaryDirectory() as directory:
            directory = Path(directory)
            owner = ExternalFileRosterAuthorityFixture(directory / "external.db")
            self.assertIsInstance(owner, FileRosterOutputAuthority)
            owner.enroll(initial)
            with single_put_stage_driver_fixture(directory, intent, expected) as (endpoint, origin, cert, state, local):
                state["before_put"] = lambda: self.assertEqual(
                    ExternalFileRosterAuthorityFixture(owner.path).pending_file_roster_output(initial), FileOutputRosterAttempt(FileOutputRosterIntent((intent,)), entered=True))
                with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    actual, status = submit_one_roster(owner, initial, files, stage, intent, self.payload,
                                                                       window_bytes=5)
                    self.assertEqual(actual, expected)
                    self.assertEqual(status.state, "PUBLISHED")
                    self.assertEqual(local.read_bytes(), self.payload)
                    self.assertEqual(owner.pending_stage_output(initial), expected)
                    self.assertEqual(owner.confirm_stage_output(initial, stage, actual), intent.candidate)
                    self.assertEqual(state["put"], 1)
                    self.assertEqual(state["stage"], 1)

    def test_actual_saved_ack_reopens_without_payload_and_only_reads(self):
        initial, intent, expected = self.build()
        with TemporaryDirectory() as directory:
            directory = Path(directory)
            owner = ExternalFileRosterAuthorityFixture(directory / "external.db")
            owner.enroll(initial)
            with single_put_stage_driver_fixture(directory, intent, expected) as (endpoint, origin, cert, state, _):
                state["bad_head"] = True
                with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    with self.assertRaisesRegex(DatasetReadError, "metadata differs"):
                        submit_one_roster(owner, initial, files, stage, intent, self.payload)
                    ack = owner.pending_file_roster_output(initial).acknowledged
                    self.assertEqual(ack[0].version, "actual-single-put-v1")
                reopened = ExternalFileRosterAuthorityFixture(owner.path)
                self.assertEqual(reopened.pending_file_roster_output(initial).acknowledged, ack)
                state["bad_head"] = False
                state["bad_get"] = True
                with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    with self.assertRaisesRegex(DatasetReadError, "bytes differ"):
                        submit_one_roster(reopened, initial, files, stage, intent, None)
                    state["bad_get"] = False
                    actual, status = submit_one_roster(reopened, initial, files, stage, intent, None)
                    self.assertEqual((actual, status.state), (expected, "PUBLISHED"))
                    self.assertEqual(state["put"], 1)
                    self.assertEqual(state["stage"], 1)

    def test_lost_actual_put_ack_or_save_failure_never_repeats_or_guesses(self):
        initial, intent, expected = self.build()

        class SaveFailed(ExternalFileRosterAuthorityFixture):
            def record_file_roster_ack(self, previous, unacknowledged, ack):
                raise IOError("Application durable acknowledgement unavailable")

        for loss in ("network", "application"):
            with self.subTest(loss=loss), TemporaryDirectory() as directory:
                directory = Path(directory)
                owner = (SaveFailed if loss == "application" else ExternalFileRosterAuthorityFixture)(
                    directory / "external.db")
                owner.enroll(initial)
                with single_put_stage_driver_fixture(directory, intent, expected) as (endpoint, origin, cert, state, local):
                    state["lost_ack"] = loss == "network"
                    with Client(endpoint, token="fixture-token", ca_file=cert, max_retries=0) as client:
                        files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                        with self.assertRaises(FileOutputOutcomeUncertain):
                            submit_one_roster(owner, initial, files, stage, intent, self.payload)
                        self.assertEqual(local.read_bytes(), self.payload)
                        self.assertEqual(owner.pending_file_roster_output(initial), FileOutputRosterAttempt(FileOutputRosterIntent((intent,)), entered=True))
                        state["lost_ack"] = False
                        reopened = ExternalFileRosterAuthorityFixture(owner.path)
                        for supplied in (self.payload, None):
                            with self.assertRaises(FileOutputOutcomeUncertain):
                                submit_one_roster(reopened, initial, files, stage, intent, supplied)
                        self.assertEqual((state["put"], state["head"], state["get"], state["stage"]), (1, 0, 0, 0))

    def test_entered_before_dispatch_never_retries_or_accepts_changed_owner_result(self):
        initial, intent, expected = self.build()

        class ChangedPending(ExternalFileRosterAuthorityFixture):
            def pending_file_roster_output(self, previous):
                return None

        for mode in ("entered", "changed"):
            with self.subTest(mode=mode), TemporaryDirectory() as directory:
                directory = Path(directory)
                owner = (ChangedPending if mode == "changed" else ExternalFileRosterAuthorityFixture)(
                    directory / "external.db")
                owner.enroll(initial)
                if mode == "entered":
                    self.assertEqual(owner.claim_file_roster_next(
                        initial, FileOutputRosterIntent((intent,)), frozenset({intent.location.path}))[1], intent)
                with single_put_stage_driver_fixture(directory, intent, expected) as (endpoint, origin, cert, state, _):
                    with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                        files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                        with self.assertRaises(DatasetReadError):
                            submit_one_roster(owner, initial, files, stage, intent, self.payload)
                        self.assertEqual((state["put"], state["head"], state["get"], state["stage"]), (0, 0, 0, 0))
                        self.assertEqual(state["grants"], {})

    def test_lost_stage_response_recovers_original_get_only_after_handoff(self):
        initial, intent, expected = self.build()
        with TemporaryDirectory() as directory:
            directory = Path(directory)
            owner = ExternalFileRosterAuthorityFixture(directory / "external.db")
            owner.enroll(initial)
            with single_put_stage_driver_fixture(directory, intent, expected) as (endpoint, origin, cert, state, _):
                state["stage_lost"] = True
                with Client(endpoint, token="fixture-token", ca_file=cert, max_retries=0) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    with self.assertRaises(RequestError):
                        submit_one_roster(owner, initial, files, stage, intent, self.payload)
                    self.assertEqual(owner.pending_stage_output(initial), expected)
                    state["stage_lost"] = False
                    replacement = ExternalFileRosterAuthorityFixture(owner.path)
                    successor = replacement.handoff(initial, "replacement")
                    with self.assertRaisesRegex(DatasetReadError, "fenced"):
                        submit_stage_output_with_authority(owner, initial, stage, expected)
                    self.assertEqual(submit_stage_output_with_authority(
                        replacement, successor, stage, expected).state, "PUBLISHED")
                    self.assertEqual(replacement.confirm_stage_output(successor, stage, expected).cursor,
                                     intent.candidate.cursor)
                    self.assertEqual((state["put"], state["stage"]), (1, 1))

    def test_wrong_payload_or_different_auth_never_reserves_or_grants(self):
        initial, intent, expected = self.build()
        with TemporaryDirectory() as directory:
            directory = Path(directory)
            owner = ExternalFileRosterAuthorityFixture(directory / "external.db")
            owner.enroll(initial)
            with single_put_stage_driver_fixture(directory, intent, expected) as (endpoint, origin, cert, state, _):
                with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    with self.assertRaisesRegex(ValueError, "frozen application attempt"):
                        submit_one_roster(owner, initial, files, stage, intent, self.payload + b"x")
                    with self.assertRaisesRegex(DatasetReadError, "Every unentered FILE"):
                        submit_one_roster(owner, initial, files, stage, intent, None)
                    with Client(endpoint, token="other-fixture-token", ca_file=cert) as other:
                        with self.assertRaisesRegex(ValueError, "one original authenticated client"):
                            submit_one_roster(owner, initial, files, StageClient(other), intent, self.payload)
                    self.assertIsNone(owner.pending_file_roster_output(initial))
                    self.assertEqual(state["grants"], {})
                    self.assertEqual((state["put"], state["head"], state["get"], state["stage"]), (0, 0, 0, 0))


class BoundedFileRosterDriverTest(unittest.TestCase):
    payloads = (b"\x00first-exact-file", b"second-exact-file\xff", b"third-file")

    def build(self):
        from pangrova.integrations import FileOutputRosterIntent
        fixture = test_integration_contract.IntegrationContractTest()
        fixture.setUp()
        initial = ApplicationCheckpoint.begin(fixture.select().shard(0, 1), "original")
        candidate = initial.next(initial.cursor.advance(0, 3))
        space = FileSpace("stages", "lake", "data", "incoming")
        originals = tuple(FileOutputIntent.for_payload(candidate, "a"*64,
            "11111111-1111-1111-1111-111111111111", "22222222-2222-2222-2222-222222222222",
            space, f"dedicated-output/{index}", payload) for index, payload in enumerate(self.payloads))
        roster = FileOutputRosterIntent(tuple(reversed(originals)))
        payloads = {original.location.path: payload for original, payload in zip(originals, self.payloads)}
        artifacts = tuple(VerifiedStageArtifact(space, StageSource(original.location.path, f"actual-put-v{index+1}",
            original.size), original.content_sha256, "application/octet-stream") for index, original in enumerate(roster.outputs))
        stage_intent = StageOutputIntent(candidate, "a"*64, originals[0].stage_id,
                                        originals[0].destination_table_id, artifacts)
        return initial, roster, payloads, stage_intent

    def test_actual_tls_roster_one_stage_and_atomic_cursor(self):
        from pangrova.integrations import FileOutputRosterAttempt, FileOutputRosterIntent
        from ecosystem_file_driver_fixture import file_roster_stage_driver_fixture
        initial, roster, payloads, expected = self.build()
        self.assertEqual(FileOutputRosterIntent.from_wire(roster.wire()), roster)
        with self.assertRaises(ValueError):
            FileOutputRosterIntent((roster.outputs[0], roster.outputs[0]))
        with self.assertRaises(ValueError):
            FileOutputRosterIntent((roster.outputs[0], replace(roster.outputs[1], transform_sha256="f"*64)))
        with TemporaryDirectory() as directory:
            directory = Path(directory)
            store = LocalCheckpointStore(directory / "owner.db")
            store.enroll(initial)
            with file_roster_stage_driver_fixture(directory, roster.outputs, expected) as (endpoint, origin, cert, state, local):
                def before_put():
                    saved = store.pending_file_roster_output(initial)
                    self.assertTrue(saved.entered)
                    self.assertEqual(len(saved.acknowledged), state["put"]-1)
                    self.assertEqual(FileOutputRosterAttempt.from_wire(saved.wire()), saved)
                state["before_put"] = before_put
                with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    with self.assertRaisesRegex(DatasetReadError, "Every unentered FILE"):
                        store.submit_file_outputs(initial, files, stage, roster, {next(iter(payloads)): next(iter(payloads.values()))})
                    self.assertEqual(state["grants"], {})
                    self.assertIsNone(store.pending_file_roster_output(initial))
                    actual, status = store.submit_file_outputs(initial, files, stage, roster, payloads, window_bytes=5)
                    self.assertEqual(actual, expected)
                    self.assertEqual(status.state, "PUBLISHED")
                    self.assertEqual(store.read(initial), initial)
                    self.assertEqual(store.pending_stage_output(initial), actual)
                    self.assertEqual(state["put_records"], [item.location.path for item in roster.outputs])
                    self.assertEqual(state["head"], len(roster.outputs))
                    self.assertGreater(state["get"], len(roster.outputs))
                    self.assertEqual(state["stage"], 1)
                    self.assertEqual({path: file.read_bytes() for path, file in local.items()}, payloads)
                    committed = store.confirm_stage_output(initial, stage, actual, lambda con, key, receipt: (
                        con.execute("CREATE TABLE app_outputs (key TEXT, manifest TEXT)"),
                        con.execute("INSERT INTO app_outputs VALUES (?,?)", (key, receipt.manifest_sha256))))
                    self.assertEqual(committed, roster.candidate)
                    self.assertIsNone(store.pending_stage_output(committed))
                    with sqlite3.connect(directory / "owner.db") as con:
                        self.assertEqual(con.execute("SELECT * FROM app_outputs").fetchall(),
                                         [(committed.output_key, "b"*64)])

    def test_actual_second_lost_ack_blocks_remaining_and_replacement(self):
        from ecosystem_file_driver_fixture import file_roster_stage_driver_fixture
        initial, roster, payloads, expected = self.build()
        with TemporaryDirectory() as directory:
            directory = Path(directory)
            store = LocalCheckpointStore(directory / "owner.db")
            store.enroll(initial)
            with file_roster_stage_driver_fixture(directory, roster.outputs, expected) as (endpoint, origin, cert, state, local):
                state["lost_ack_path"] = roster.outputs[1].location.path
                with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    with self.assertRaises(FileOutputOutcomeUncertain):
                        store.submit_file_outputs(initial, files, stage, roster, payloads)
                    saved = store.pending_file_roster_output(initial)
                    self.assertTrue(saved.entered)
                    self.assertEqual(len(saved.acknowledged), 1)
                    self.assertEqual(saved.acknowledged[0].version, "actual-put-v1")
                    self.assertFalse(local[roster.outputs[2].location.path].exists())
                    self.assertEqual(state["stage"], 0)
                    self.assertEqual(state["head"], 0)
                    state["lost_ack_path"] = None
                    for attempt_payloads in (None, payloads):
                        with self.assertRaises(FileOutputOutcomeUncertain):
                            store.submit_file_outputs(initial, files, stage, roster, attempt_payloads)
                    with self.assertRaises(DatasetReadError):
                        store.submit_stage_output(initial, stage, expected)
                    replacement = store.handoff(initial, "replacement")
                    self.assertEqual(store.pending_file_roster_output(replacement), saved)
                    with self.assertRaises(FileOutputOutcomeUncertain):
                        store.submit_file_outputs(replacement, files, stage, roster, payloads)
                    self.assertEqual(state["put_records"], [item.location.path for item in roster.outputs[:2]])
                    self.assertEqual(state["stage"], 0)
                    self.assertEqual(store.read(initial), replacement)

    def test_known_actual_ack_prefix_can_continue_and_readback_retry_without_put(self):
        from ecosystem_file_driver_fixture import file_roster_stage_driver_fixture
        initial, roster, payloads, expected = self.build()
        with TemporaryDirectory() as directory:
            directory = Path(directory)
            db = directory / "owner.db"
            store = LocalCheckpointStore(db)
            store.enroll(initial)
            with file_roster_stage_driver_fixture(directory, roster.outputs, expected) as (endpoint, origin, cert, state, local):
                with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    claim, first = store.claim_file_roster_next(initial, roster, frozenset(payloads))
                    ack = files.put_file(first.location, io.BytesIO(payloads[first.location.path]), size=first.size)
                    saved = store.record_file_roster_ack(initial, claim, ack)
                    self.assertFalse(saved.entered)
                    restarted = LocalCheckpointStore(db)
                    self.assertEqual(restarted.pending_file_roster_output(initial), saved)
                    state["bad_get_path"] = roster.outputs[1].location.path
                    remaining = {path: data for path, data in payloads.items() if path != first.location.path}
                    with self.assertRaisesRegex(DatasetReadError, "bytes differ"):
                        restarted.submit_file_outputs(initial, files, stage, roster, remaining)
                    self.assertEqual(state["put"], 3)
                    self.assertEqual(state["stage"], 0)
                    self.assertTrue(restarted.pending_file_roster_output(initial).complete)
                    state["bad_get_path"] = None
                    state["stage_lost"] = True
                    with self.assertRaises(RequestError):
                        restarted.submit_file_outputs(initial, files, stage, roster, None)
                    self.assertEqual(state["put"], 3)
                    self.assertEqual(state["stage"], 1)
                    self.assertEqual(restarted.pending_stage_output(initial), expected)
                    self.assertEqual(restarted.submit_stage_output(initial, stage, expected).state, "PUBLISHED")
                    self.assertEqual(state["stage"], 1)
                    self.assertEqual(state["put"], 3)

    def test_actual_concurrent_owner_and_second_ack_commit_failure_never_repeat(self):
        from ecosystem_file_driver_fixture import file_roster_stage_driver_fixture
        from threading import Event
        initial, roster, payloads, expected = self.build()
        for fail_persist in (False, True):
            with self.subTest(fail_persist=fail_persist), TemporaryDirectory() as directory:
                directory = Path(directory)
                db = directory / "owner.db"
                store = LocalCheckpointStore(db)
                store.enroll(initial)
                entered, release = Event(), Event()
                with file_roster_stage_driver_fixture(directory, roster.outputs, expected) as (endpoint, origin, cert, state, local):
                    def before_put():
                        if state["put"] == 1:
                            entered.set()
                            if not release.wait(10):
                                raise AssertionError("Second application connection did not fence")
                    def before_ack():
                        if fail_persist and state["put"] == 2:
                            with sqlite3.connect(db) as con:
                                con.execute("""CREATE TRIGGER block_roster_ack BEFORE UPDATE ON pangrova_application_checkpoint
                                               BEGIN SELECT RAISE(IGNORE); END""")
                    state["before_put"] = before_put
                    state["before_ack"] = before_ack
                    def perform():
                        with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                            return LocalCheckpointStore(db).submit_file_outputs(initial,
                                FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client), roster, payloads)
                    with ThreadPoolExecutor(2) as pool:
                        first = pool.submit(perform)
                        try:
                            self.assertTrue(entered.wait(10))
                            self.assertTrue(store.pending_file_roster_output(initial).entered)
                            with self.assertRaises(FileOutputOutcomeUncertain):
                                pool.submit(perform).result(timeout=5)
                        finally:
                            release.set()
                        if fail_persist:
                            with self.assertRaises(FileOutputOutcomeUncertain):
                                first.result(timeout=10)
                            with sqlite3.connect(db) as con:
                                con.execute("DROP TRIGGER block_roster_ack")
                            failed = store.pending_file_roster_output(initial)
                            self.assertTrue(failed.entered)
                            self.assertEqual(len(failed.acknowledged), 1)
                            self.assertEqual(local[roster.outputs[1].location.path].read_bytes(),
                                             payloads[roster.outputs[1].location.path])
                            with self.assertRaises(FileOutputOutcomeUncertain):
                                perform()
                            self.assertEqual(state["put"], 2)
                            self.assertEqual(state["stage"], 0)
                        else:
                            self.assertEqual(first.result(timeout=10)[0], expected)
                            self.assertEqual(state["put"], 3)
                            self.assertEqual(state["stage"], 1)



class ExternalFileRosterAuthorityFixture(ExternalStageAuthorityFixture):
    """Test-owned canonical v3 roster in the same original external application row."""
    def _replace(self, con, previous, before, after):
        changed = con.execute("UPDATE original_application SET pending=? "
                              "WHERE checkpoint=? AND pending IS ?",
                              (self._wire(after), previous.wire(), before)).rowcount
        if changed != 1:
            raise DatasetReadError("External application exact FILE CAS fenced")

    @staticmethod
    def _current_candidate(previous, intent):
        original = intent.candidate
        candidate = previous.next(original.cursor, model_state_sha256=original.model_state_sha256,
                                  random_state_sha256=original.random_state_sha256)
        if candidate != original:
            raise DatasetReadError("Drain the previous FILE owner; replacement may not start publication")
        return candidate

    def pending_file_roster_output(self, previous):
        with closing(sqlite3.connect(self.path)) as con:
            pending = self._owned(con, previous)
        if pending is None:
            return None
        value = json.loads(pending)
        if value.get("version") == 1:
            StageOutputIntent.from_wire(value)
            return None
        return FileOutputRosterAttempt.from_wire(value)

    def claim_file_roster_next(self, previous, intent, available_paths):
        if type(available_paths) is not frozenset or any(type(path) is not str for path in available_paths):
            raise TypeError("Only available FILE paths may enter the external application CAS")
        with closing(sqlite3.connect(self.path)) as con, con:
            con.execute("BEGIN IMMEDIATE")
            pending = self._owned(con, previous)
            if pending is None:
                saved = FileOutputRosterAttempt(intent)
            else:
                value = json.loads(pending)
                if value.get("version") != 3:
                    raise DatasetReadError("Use exact original Stage attempt")
                saved = FileOutputRosterAttempt.from_wire(value)
                if saved.intent != intent or self._wire(saved) != pending:
                    raise DatasetReadError("Changed original durable FILE roster")
                if saved.entered:
                    raise FileOutputOutcomeUncertain(saved)
            self._current_candidate(previous, intent)
            if saved.complete:
                return saved, None
            remaining = intent.outputs[len(saved.acknowledged):]
            if any(item.location.path not in available_paths for item in remaining):
                raise DatasetReadError("Every unentered FILE requires its original bounded payload")
            claimed = replace(saved, entered=True)
            self._replace(con, previous, pending, claimed)
            return claimed, remaining[0]

    def record_file_roster_ack(self, previous, claimed, ack):
        if not claimed.entered or claimed.complete:
            raise DatasetReadError("Exact entered FILE roster member required")
        saved = replace(claimed, acknowledged=claimed.acknowledged + (ack,), entered=False)
        with closing(sqlite3.connect(self.path)) as con, con:
            con.execute("BEGIN IMMEDIATE")
            pending = self._owned(con, previous)
            self._current_candidate(previous, claimed.intent)
            if pending != self._wire(claimed):
                raise DatasetReadError("Original entered FILE roster member fenced")
            self._replace(con, previous, pending, saved)
        return saved

    def transition_file_roster_to_stage(self, previous, saved, stage_intent):
        if saved.entered or not saved.complete:
            raise DatasetReadError("Every exact original FILE requires its actual ACK")
        first = saved.intent.outputs[0]
        artifacts = []
        for original, ack in zip(saved.intent.outputs, saved.acknowledged, strict=True):
            location = original.location
            space = FileSpace(location.kind, location.catalog, location.schema, location.space)
            artifacts.append(VerifiedStageArtifact(
                space, StageSource(location.path, ack.version, original.size), original.content_sha256,
                "application/octet-stream"))
        exact = StageOutputIntent(first.candidate, first.transform_sha256, first.stage_id,
                                  first.destination_table_id, tuple(artifacts))
        if stage_intent != exact:
            raise DatasetReadError("External application Stage differs from original verified FILE roster")
        with closing(sqlite3.connect(self.path)) as con, con:
            con.execute("BEGIN IMMEDIATE")
            pending = self._owned(con, previous)
            self._current_candidate(previous, saved.intent)
            if pending != self._wire(saved):
                raise DatasetReadError("Exact original FILE roster owner fenced")
            self._replace(con, previous, pending, exact)
        return True


class ExternalFileRosterAuthorityTest(unittest.TestCase):
    def build(self):
        return BoundedFileRosterDriverTest().build()

    def test_actual_ordered_roster_durable_external_prefix_and_application_cas(self):
        from ecosystem_file_driver_fixture import file_roster_stage_driver_fixture
        initial, roster, payloads, expected = self.build()
        with TemporaryDirectory() as directory:
            directory = Path(directory)
            owner = ExternalFileRosterAuthorityFixture(directory / "external.db")
            self.assertIsInstance(owner, FileRosterOutputAuthority)
            owner.enroll(initial)
            with file_roster_stage_driver_fixture(directory, roster.outputs, expected) as (endpoint, origin, cert, state, local):
                def before_put():
                    saved = ExternalFileRosterAuthorityFixture(owner.path).pending_file_roster_output(initial)
                    self.assertTrue(saved.entered)
                    self.assertEqual(len(saved.acknowledged), state["put"] - 1)
                state["before_put"] = before_put
                with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    with self.assertRaisesRegex(DatasetReadError, "Every unentered FILE"):
                        submit_file_roster_with_authority(owner, initial, files, stage, roster,
                                                         {next(iter(payloads)): next(iter(payloads.values()))})
                    self.assertEqual(state["grants"], {})
                    self.assertIsNone(owner.pending_file_roster_output(initial))
                    actual, status = submit_file_roster_with_authority(owner, initial, files, stage, roster, payloads,
                                                                       window_bytes=5)
                    self.assertEqual((actual, status.state), (expected, "PUBLISHED"))
                    self.assertEqual({path: file.read_bytes() for path, file in local.items()}, payloads)
                    self.assertEqual(state["put_records"], [item.location.path for item in roster.outputs])
                    self.assertEqual(state["head"], len(roster.outputs))
                    self.assertEqual(state["stage"], 1)
                    self.assertEqual(owner.confirm_stage_output(initial, stage, actual), roster.candidate)

    def test_second_unknown_ack_or_failed_save_permanently_blocks_roster(self):
        from ecosystem_file_driver_fixture import file_roster_stage_driver_fixture
        initial, roster, payloads, expected = self.build()

        class SaveFailed(ExternalFileRosterAuthorityFixture):
            def record_file_roster_ack(self, previous, claimed, ack):
                if len(claimed.acknowledged) == 1:
                    raise IOError("Application durable second ACK unavailable")
                return super().record_file_roster_ack(previous, claimed, ack)

        for loss in ("network", "application"):
            with self.subTest(loss=loss), TemporaryDirectory() as directory:
                directory = Path(directory)
                owner = (SaveFailed if loss == "application" else ExternalFileRosterAuthorityFixture)(
                    directory / "external.db")
                owner.enroll(initial)
                with file_roster_stage_driver_fixture(directory, roster.outputs, expected) as (endpoint, origin, cert, state, local):
                    if loss == "network":
                        state["lost_ack_path"] = roster.outputs[1].location.path
                    with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                        files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                        with self.assertRaises(FileOutputOutcomeUncertain):
                            submit_file_roster_with_authority(owner, initial, files, stage, roster, payloads)
                        saved = owner.pending_file_roster_output(initial)
                        self.assertTrue(saved.entered)
                        self.assertEqual(len(saved.acknowledged), 1)
                        self.assertFalse(local[roster.outputs[2].location.path].exists())
                        state["lost_ack_path"] = None
                        replacement = ExternalFileRosterAuthorityFixture(owner.path)
                        for proposed in (payloads, None):
                            with self.assertRaises(FileOutputOutcomeUncertain):
                                submit_file_roster_with_authority(replacement, initial, files, stage, roster, proposed)
                        successor = replacement.handoff(initial, "replacement")
                        self.assertEqual(replacement.pending_file_roster_output(successor), saved)
                        with self.assertRaises(FileOutputOutcomeUncertain):
                            submit_file_roster_with_authority(replacement, successor, files, stage, roster, payloads)
                        self.assertEqual(state["put_records"], [item.location.path for item in roster.outputs[:2]])
                        self.assertEqual((state["head"], state["get"], state["stage"]), (0, 0, 0))

    def test_known_prefix_reopens_remaining_only_then_no_payload_stage_recovery(self):
        from ecosystem_file_driver_fixture import file_roster_stage_driver_fixture
        initial, roster, payloads, expected = self.build()
        with TemporaryDirectory() as directory:
            directory = Path(directory)
            owner = ExternalFileRosterAuthorityFixture(directory / "external.db")
            owner.enroll(initial)
            with file_roster_stage_driver_fixture(directory, roster.outputs, expected) as (endpoint, origin, cert, state, _):
                with Client(endpoint, token="fixture-token", ca_file=cert, max_retries=0) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    claim, first = owner.claim_file_roster_next(initial, roster, frozenset(payloads))
                    ack = files.put_file(first.location, io.BytesIO(payloads[first.location.path]), size=first.size)
                    saved = owner.record_file_roster_ack(initial, claim, ack)
                    replacement = ExternalFileRosterAuthorityFixture(owner.path)
                    self.assertEqual(replacement.pending_file_roster_output(initial), saved)
                    remaining = {path: data for path, data in payloads.items() if path != first.location.path}
                    state["bad_get_path"] = roster.outputs[1].location.path
                    with self.assertRaisesRegex(DatasetReadError, "bytes differ"):
                        submit_file_roster_with_authority(replacement, initial, files, stage, roster, remaining)
                    self.assertEqual((state["put"], state["stage"]), (3, 0))
                    self.assertTrue(replacement.pending_file_roster_output(initial).complete)
                    state["bad_get_path"] = None
                    state["stage_lost"] = True
                    with self.assertRaises(RequestError):
                        submit_file_roster_with_authority(replacement, initial, files, stage, roster, None)
                    self.assertEqual((state["put"], state["stage"]), (3, 1))
                    self.assertEqual(replacement.pending_stage_output(initial), expected)
                    state["stage_lost"] = False
                    self.assertEqual(submit_stage_output_with_authority(
                        replacement, initial, stage, expected).state, "PUBLISHED")
                    self.assertEqual(replacement.confirm_stage_output(initial, stage, expected), roster.candidate)
                    self.assertEqual((state["put"], state["stage"]), (3, 1))

    def test_invalid_next_claim_or_changed_pending_never_dispatches(self):
        from ecosystem_file_driver_fixture import file_roster_stage_driver_fixture
        initial, roster, payloads, expected = self.build()

        class WrongNext(ExternalFileRosterAuthorityFixture):
            def claim_file_roster_next(self, previous, intent, available_paths):
                claimed, _ = super().claim_file_roster_next(previous, intent, available_paths)
                return claimed, intent.outputs[1]

        class ChangedPending(ExternalFileRosterAuthorityFixture):
            def pending_file_roster_output(self, previous):
                return None

        for owner_type in (WrongNext, ChangedPending):
            with self.subTest(owner_type=owner_type), TemporaryDirectory() as directory:
                directory = Path(directory)
                owner = owner_type(directory / "external.db")
                owner.enroll(initial)
                with file_roster_stage_driver_fixture(directory, roster.outputs, expected) as (endpoint, origin, cert, state, _):
                    with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                        files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                        with self.assertRaises(DatasetReadError):
                            submit_file_roster_with_authority(owner, initial, files, stage, roster, payloads)
                        self.assertEqual((state["put"], state["head"], state["get"], state["stage"]), (0, 0, 0, 0))
                        self.assertEqual(state["grants"], {})

    def test_concurrent_external_connections_one_original_roster_dispatch(self):
        from ecosystem_file_driver_fixture import file_roster_stage_driver_fixture
        from threading import Event
        initial, roster, payloads, expected = self.build()
        with TemporaryDirectory() as directory:
            directory = Path(directory)
            owner = ExternalFileRosterAuthorityFixture(directory / "external.db")
            owner.enroll(initial)
            entered, release = Event(), Event()
            with file_roster_stage_driver_fixture(directory, roster.outputs, expected) as (endpoint, origin, cert, state, _):
                def before_put():
                    if state["put"] == 1:
                        entered.set()
                        if not release.wait(10):
                            raise AssertionError("External application race was not completed")
                state["before_put"] = before_put

                def run():
                    authority = ExternalFileRosterAuthorityFixture(owner.path)
                    with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                        files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                        return submit_file_roster_with_authority(authority, initial, files, stage, roster, payloads)
                with ThreadPoolExecutor(max_workers=2) as pool:
                    first = pool.submit(run)
                    try:
                        self.assertTrue(entered.wait(10))
                        later = pool.submit(run)
                        with self.assertRaises(FileOutputOutcomeUncertain):
                            later.result(timeout=10)
                    finally:
                        release.set()
                    actual, status = first.result(timeout=20)
                    self.assertEqual((actual, status.state), (expected, "PUBLISHED"))
                    self.assertEqual(state["put_records"], [item.location.path for item in roster.outputs])
                    self.assertEqual(state["stage"], 1)

    def test_wrong_payload_or_client_never_claims_external_roster(self):
        from ecosystem_file_driver_fixture import file_roster_stage_driver_fixture
        initial, roster, payloads, expected = self.build()
        with TemporaryDirectory() as directory:
            directory = Path(directory)
            owner = ExternalFileRosterAuthorityFixture(directory / "external.db")
            owner.enroll(initial)
            with file_roster_stage_driver_fixture(directory, roster.outputs, expected) as (endpoint, origin, cert, state, _):
                with Client(endpoint, token="fixture-token", ca_file=cert) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    path = roster.outputs[0].location.path
                    with self.assertRaisesRegex(ValueError, "frozen application attempt"):
                        submit_file_roster_with_authority(owner, initial, files, stage, roster,
                                                         {**payloads, path: payloads[path] + b"x"})
                    with self.assertRaisesRegex(ValueError, "outside the frozen roster"):
                        submit_file_roster_with_authority(owner, initial, files, stage, roster,
                                                         {**payloads, "other": b"x"})
                    with Client(endpoint, token="other-fixture-token", ca_file=cert) as other:
                        with self.assertRaisesRegex(ValueError, "one original authenticated client"):
                            submit_file_roster_with_authority(owner, initial, files, StageClient(other), roster, payloads)
                    self.assertIsNone(owner.pending_file_roster_output(initial))
                    self.assertEqual(state["grants"], {})
