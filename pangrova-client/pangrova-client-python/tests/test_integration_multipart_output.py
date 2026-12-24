"""Original authenticated multipart upload through the same app and Stage owners."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from threading import Event
import unittest
from unittest.mock import patch

from pangrova import Client, RequestError
from pangrova.dataset import DatasetReadError
from pangrova.files import FileClient, FileSpace, MultipartPartNotAdmitted
from pangrova.integrations import (
    ApplicationCheckpoint, FileOutputIntent, FileOutputOutcomeUncertain, LocalCheckpointStore,
    MultipartFileOutputAttempt, StageOutputIntent, VerifiedStageArtifact, MultipartFileOutputAuthority,
    require_multipart_attempt_transition, submit_multipart_file_output_with_authority,
    FileOutputRosterIntent, submit_file_roster_with_authority, submit_stage_output_with_authority,
)
from pangrova.stage import StageClient, StageSource
from ecosystem_file_driver_fixture import file_roster_stage_driver_fixture
from test_integration_output import ExternalFileRosterAuthorityFixture


class MultipartStageOutputTest(unittest.TestCase):
    def setUp(self):
        from test_integration_contract import IntegrationContractTest

        fixture = IntegrationContractTest()
        fixture.setUp()
        self.previous = ApplicationCheckpoint.begin(fixture.select().shard(0, 1), "owner")
        self.candidate = self.previous.next(self.previous.cursor.advance(0, 3))
        self.payload = b"exact multipart original fixture"
        space = FileSpace("stages", "lake", "data", "incoming")
        self.intent = FileOutputIntent.for_payload(
            self.candidate, "a" * 64, "11111111-1111-1111-1111-111111111111",
            "22222222-2222-2222-2222-222222222222", space, "dedicated-multipart", self.payload)
        artifact = VerifiedStageArtifact(space, StageSource(self.intent.location.path, "actual-multipart-v1",
                                                           len(self.payload)), sha256(self.payload).hexdigest(),
                                         "application/octet-stream")
        self.stage_intent = StageOutputIntent(self.candidate, self.intent.transform_sha256, self.intent.stage_id,
                                              self.intent.destination_table_id, (artifact,))

    def fixture(self, directory):
        return file_roster_stage_driver_fixture(directory, (self.intent,), self.stage_intent, multipart=True)

    def submit(self, store, files, stage, payload):
        return store.submit_multipart_file_output(self.previous, files, stage, self.intent, payload, window_bytes=7)

    def confirm(self, store, stage):
        def write(con, key, receipt):
            con.execute("CREATE TABLE original_app_output (key TEXT PRIMARY KEY, manifest TEXT)")
            con.execute("INSERT INTO original_app_output VALUES (?,?)", (key, receipt.manifest_sha256))
        self.assertEqual(store.confirm_stage_output(self.previous, stage, self.stage_intent, write), self.candidate)
        self.assertIsNone(store.pending_stage_output(self.candidate))
        with sqlite3.connect(store.database) as con:
            self.assertEqual(con.execute("SELECT key, manifest FROM original_app_output").fetchall(),
                             [(self.candidate.output_key, "b" * 64)])

    def test_definitive_original_admission_refusal_resumes_same_session_then_stage_cas(self):
        with TemporaryDirectory() as parent:
            directory = Path(parent)
            store = LocalCheckpointStore(directory / "app.sqlite")
            store.enroll(self.previous)
            with self.fixture(directory) as (endpoint, origin, cert, state, local):
                with Client(endpoint, token="test-only-driver", ca_file=cert) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    state["refuse_part"] = 2
                    with self.assertRaises(MultipartPartNotAdmitted):
                        self.submit(store, files, stage, self.payload)
                    saved = store.pending_multipart_file_output(self.previous)
                    self.assertIsInstance(saved, MultipartFileOutputAttempt)
                    self.assertEqual(MultipartFileOutputAttempt.from_wire(saved.wire()), saved)
                    self.assertEqual(saved.receipt.accepted_bytes, 3)
                    self.assertFalse(saved.uncertain)
                    self.assertEqual(state["multipart_parts"], [(1, self.payload[:3])])
                    # A changed upload token cannot become another request,
                    # even when every other saved local field is identical.
                    forged = replace(saved, receipt=replace(saved.receipt, upload_id="another-upload",
                                                           part_attempted=2))
                    with self.assertRaisesRegex(DatasetReadError, "original exact session"):
                        store.replace_multipart_file_attempt(self.previous, saved, forged)
                    self.assertEqual(store.pending_multipart_file_output(self.previous), saved)
                    reopened = LocalCheckpointStore(store.database)
                    with self.assertRaises(ValueError):
                        self.submit(reopened, files, stage, b"changed")
                    actual, status = self.submit(reopened, files, stage, self.payload)
                    self.assertEqual((actual, status.state), (self.stage_intent, "PUBLISHED"))
                    self.assertEqual(reopened.read(self.previous), self.previous)
                    self.assertEqual(local[self.intent.location.path].read_bytes(), self.payload)
                    self.assertEqual(b"".join(data for _, data in state["multipart_parts"]), self.payload)
                    self.assertEqual(state["multipart_begin"], 1)
                    self.assertEqual(state["multipart_complete"], 1)
                    self.assertEqual(state["put"], 0)
                    self.assertEqual(state["stage"], 1)
                    self.confirm(reopened, stage)

    def test_lost_begin_part_or_completion_never_replays_or_guesses_current_head(self):
        for lost, value in (("lost_begin", True), ("lost_part", 2), ("lost_complete", True)):
            with self.subTest(lost=lost), TemporaryDirectory() as parent:
                directory = Path(parent)
                store = LocalCheckpointStore(directory / "app.sqlite")
                store.enroll(self.previous)
                with self.fixture(directory) as (endpoint, origin, cert, state, _):
                    with Client(endpoint, token="test-only-driver", ca_file=cert) as client:
                        files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                        state[lost] = value
                        with self.assertRaises(FileOutputOutcomeUncertain):
                            self.submit(store, files, stage, self.payload)
                        saved = store.pending_multipart_file_output(self.previous)
                        self.assertTrue(saved.uncertain)
                        self.assertIsNone(saved.acknowledged)
                        if lost == "lost_begin":
                            self.assertIsNone(saved.receipt)
                        elif lost == "lost_part":
                            self.assertEqual(saved.receipt.part_attempted, 2)
                            self.assertEqual(saved.receipt.accepted_bytes, 3)
                            self.assertEqual(len(state["multipart_parts"]), 2)
                        else:
                            self.assertTrue(saved.receipt.completion_attempted)
                            self.assertEqual(state["multipart_complete"], 1)
                        before = (state["multipart_begin"], tuple(state["multipart_parts"]),
                                  state["multipart_complete"], state["put"], state["head"], state["stage"])
                        reopened = LocalCheckpointStore(store.database)
                        for payload in (self.payload, None):
                            with self.assertRaises(FileOutputOutcomeUncertain):
                                self.submit(reopened, files, stage, payload)
                        with self.assertRaises(DatasetReadError):
                            reopened.submit_file_outputs(self.previous, files, stage, FileOutputRosterIntent((self.intent,)),
                                                         {self.intent.location.path: self.payload})
                        with self.assertRaises(DatasetReadError):
                            reopened.submit_stage_output(self.previous, stage, self.stage_intent)
                        self.assertEqual(reopened.read(self.previous), self.previous)
                        replacement = reopened.handoff(self.previous, "replacement")
                        with self.assertRaises(DatasetReadError):
                            reopened.submit_multipart_file_output(replacement, files, stage, self.intent, self.payload)
                        self.assertEqual((state["multipart_begin"], tuple(state["multipart_parts"]),
                                          state["multipart_complete"], state["put"], state["head"], state["stage"]),
                                         before)
                        self.assertEqual(before[-3:], (0, 0, 0))

    def test_known_ack_recovers_readback_then_existing_stage_get_only(self):
        with TemporaryDirectory() as parent:
            directory = Path(parent)
            store = LocalCheckpointStore(directory / "app.sqlite")
            store.enroll(self.previous)
            with self.fixture(directory) as (endpoint, origin, cert, state, _):
                with Client(endpoint, token="test-only-driver", ca_file=cert) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    state["bad_get"] = True
                    with self.assertRaisesRegex(DatasetReadError, "bytes differ"):
                        self.submit(store, files, stage, self.payload)
                    saved = store.pending_multipart_file_output(self.previous)
                    self.assertFalse(saved.uncertain)
                    self.assertIsNotNone(saved.acknowledged)
                    self.assertEqual(saved.receipt.accepted_bytes, len(self.payload))
                    self.assertEqual(state["stage"], 0)
                    calls = (state["multipart_begin"], tuple(state["multipart_parts"]), state["multipart_complete"])
                    state["bad_get"] = False
                    state["stage_lost"] = True
                    reopened = LocalCheckpointStore(store.database)
                    with self.assertRaises(RequestError):
                        self.submit(reopened, files, stage, None)
                    self.assertEqual(reopened.pending_stage_output(self.previous), self.stage_intent)
                    self.assertIsNone(reopened.pending_multipart_file_output(self.previous))
                    with self.assertRaises(DatasetReadError):
                        self.submit(reopened, files, stage, None)
                    state["stage_lost"] = False
                    status = reopened.submit_stage_output(self.previous, stage, self.stage_intent)
                    self.assertEqual(status.state, "PUBLISHED")
                    self.assertEqual((state["multipart_begin"], tuple(state["multipart_parts"]),
                                      state["multipart_complete"]), calls)
                    self.assertEqual(state["stage"], 1)
                    self.assertEqual(state["stage_get"], 1)
                    self.confirm(reopened, stage)

    def test_concurrent_original_owner_cannot_begin_same_multipart_twice(self):
        with TemporaryDirectory() as parent:
            directory = Path(parent)
            store = LocalCheckpointStore(directory / "app.sqlite")
            store.enroll(self.previous)
            with self.fixture(directory) as (endpoint, origin, cert, state, _):
                entered, release = Event(), Event()

                def wait_for_competitor():
                    entered.set()
                    if not release.wait(10):
                        raise AssertionError("Expected independent same-owner competitor")

                state["before_begin_ack"] = wait_for_competitor

                def submit_first():
                    with Client(endpoint, token="test-only-driver", ca_file=cert) as client:
                        files = FileClient(client, worker_origins=[origin], ca_file=cert)
                        return self.submit(store, files, StageClient(client), self.payload)

                with ThreadPoolExecutor(max_workers=1) as pool:
                    launched = pool.submit(submit_first)
                    try:
                        self.assertTrue(entered.wait(10))
                        second = LocalCheckpointStore(store.database)
                        with Client(endpoint, token="test-only-driver", ca_file=cert) as client:
                            files = FileClient(client, worker_origins=[origin], ca_file=cert)
                            with self.assertRaises(FileOutputOutcomeUncertain):
                                self.submit(second, files, StageClient(client), self.payload)
                        self.assertEqual(state["multipart_begin"], 1)
                        self.assertTrue(second.pending_multipart_file_output(self.previous).uncertain)
                    finally:
                        release.set()
                    intent, status = launched.result(timeout=20)
                self.assertEqual((intent, status.state), (self.stage_intent, "PUBLISHED"))
                self.assertEqual((state["multipart_begin"], state["multipart_complete"], state["stage"]), (1, 1, 1))
                self.assertEqual(b"".join(data for _, data in state["multipart_parts"]), self.payload)

    def test_actual_completed_object_without_local_ack_is_permanently_unknown(self):
        with TemporaryDirectory() as parent:
            directory = Path(parent)
            store = LocalCheckpointStore(directory / "app.sqlite")
            store.enroll(self.previous)
            with self.fixture(directory) as (endpoint, origin, cert, state, local):
                with Client(endpoint, token="test-only-driver", ca_file=cert) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    original = store.replace_multipart_file_attempt

                    def persist(previous, before, after):
                        if after.acknowledged is not None:
                            raise sqlite3.OperationalError("fixture actual completion ACK persistence failure")
                        return original(previous, before, after)

                    with patch.object(store, "replace_multipart_file_attempt", side_effect=persist):
                        with self.assertRaises(FileOutputOutcomeUncertain):
                            self.submit(store, files, stage, self.payload)
                    self.assertEqual(local[self.intent.location.path].read_bytes(), self.payload)
                    saved = store.pending_multipart_file_output(self.previous)
                    self.assertTrue(saved.uncertain)
                    self.assertTrue(saved.receipt.completion_attempted)
                    self.assertIsNone(saved.acknowledged)
                    with self.assertRaises(FileOutputOutcomeUncertain):
                        self.submit(store, files, stage, None)
                    self.assertEqual((state["multipart_begin"], state["multipart_complete"], state["head"],
                                      state["stage"]), (1, 1, 0, 0))
                    self.assertEqual(store.read(self.previous), self.previous)



class ExternalMultipartAuthorityFixture(ExternalFileRosterAuthorityFixture):
    """Test-only application-owned v4 CAS in the same original owner row."""
    def pending_multipart_file_output(self, previous):
        with closing(sqlite3.connect(self.path)) as con:
            pending = self._owned(con, previous)
        if pending is None:
            return None
        value = json.loads(pending)
        if value.get("version") == 1:
            StageOutputIntent.from_wire(value)
            return None
        return MultipartFileOutputAttempt.from_wire(value)

    def reserve_multipart_file_output(self, previous, intent, *, allow_first):
        fresh = MultipartFileOutputAttempt(intent)
        self._current_candidate(previous, intent)
        with closing(sqlite3.connect(self.path)) as con, con:
            con.execute("BEGIN IMMEDIATE")
            pending = self._owned(con, previous)
            if pending is not None:
                value = json.loads(pending)
                if value.get("version") != 4:
                    raise DatasetReadError("Use exact original Stage attempt; no new multipart entered")
                saved = MultipartFileOutputAttempt.from_wire(value)
                if saved.intent != intent or self._wire(saved) != pending:
                    raise DatasetReadError("Changed original durable multipart FILE attempt")
                if saved.uncertain:
                    raise FileOutputOutcomeUncertain(saved)
                return saved, False
            if not allow_first:
                raise DatasetReadError("Read-only multipart recovery requires a durable positive completion ACK")
            self._replace(con, previous, pending, fresh)
        return fresh, True

    def replace_multipart_file_attempt(self, previous, before, after):
        require_multipart_attempt_transition(before, after)
        with closing(sqlite3.connect(self.path)) as con, con:
            con.execute("BEGIN IMMEDIATE")
            pending = self._owned(con, previous)
            self._current_candidate(previous, after.intent)
            if pending != self._wire(before):
                raise DatasetReadError("Exact original multipart FILE owner fenced")
            self._replace(con, previous, pending, after)
        return after

    def transition_file_output_to_stage(self, previous, saved, stage_intent):
        if not isinstance(saved, MultipartFileOutputAttempt) or saved.acknowledged is None:
            raise DatasetReadError("An actual durable multipart completion ACK is required")
        original, ack = saved.intent, saved.acknowledged
        location = original.location
        space = FileSpace(location.kind, location.catalog, location.schema, location.space)
        exact = StageOutputIntent(original.candidate, original.transform_sha256, original.stage_id,
                                  original.destination_table_id, (VerifiedStageArtifact(
                                      space, StageSource(location.path, ack.version, original.size),
                                      original.content_sha256, "application/octet-stream"),))
        if exact != stage_intent:
            raise DatasetReadError("External application Stage differs from exact multipart ACK")
        with closing(sqlite3.connect(self.path)) as con, con:
            con.execute("BEGIN IMMEDIATE")
            pending = self._owned(con, previous)
            self._current_candidate(previous, original)
            if pending != self._wire(saved):
                raise DatasetReadError("Exact original multipart FILE owner fenced")
            self._replace(con, previous, pending, exact)
        return True


class ExternalMultipartAuthorityTest(unittest.TestCase):
    def setUp(self):
        fixture = MultipartStageOutputTest()
        fixture.setUp()
        self.previous, self.candidate = fixture.previous, fixture.candidate
        self.intent, self.payload, self.stage_intent = fixture.intent, fixture.payload, fixture.stage_intent
        self.fixture = fixture.fixture

    def submit(self, authority, files, stage, payload):
        return submit_multipart_file_output_with_authority(
            authority, self.previous, files, stage, self.intent, payload, window_bytes=7)

    def test_actual_explicit_not_admitted_resumes_original_external_session_then_same_app_cas(self):
        with TemporaryDirectory() as parent:
            directory = Path(parent)
            owner = ExternalMultipartAuthorityFixture(directory / "external.sqlite")
            self.assertIsInstance(owner, MultipartFileOutputAuthority)
            owner.enroll(self.previous)
            with self.fixture(directory) as (endpoint, origin, cert, state, local):
                with Client(endpoint, token="test-only-driver", ca_file=cert) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    state["refuse_part"] = 2
                    with self.assertRaises(MultipartPartNotAdmitted):
                        self.submit(owner, files, stage, self.payload)
                    saved = owner.pending_multipart_file_output(self.previous)
                    self.assertFalse(saved.uncertain)
                    self.assertEqual(saved.receipt.accepted_bytes, 3)
                    self.assertEqual(state["multipart_parts"], [(1, self.payload[:3])])
                    changed = replace(saved, receipt=replace(saved.receipt, upload_id="another-upload", part_attempted=2))
                    with self.assertRaisesRegex(DatasetReadError, "original exact session"):
                        owner.replace_multipart_file_attempt(self.previous, saved, changed)
                    reopened = ExternalMultipartAuthorityFixture(owner.path)
                    self.assertEqual(reopened.pending_multipart_file_output(self.previous), saved)
                    actual, status = self.submit(reopened, files, stage, self.payload)
                    self.assertEqual((actual, status.state), (self.stage_intent, "PUBLISHED"))
                    self.assertEqual(local[self.intent.location.path].read_bytes(), self.payload)
                    self.assertEqual(b"".join(data for _, data in state["multipart_parts"]), self.payload)
                    self.assertEqual((state["multipart_begin"], state["multipart_complete"], state["stage"], state["put"]),
                                     (1, 1, 1, 0))
                    self.assertEqual(reopened.confirm_stage_output(self.previous, stage, actual), self.candidate)

    def test_lost_begin_part_or_complete_never_reuses_original_provider_or_switches_put(self):
        for lost, value in (("lost_begin", True), ("lost_part", 2), ("lost_complete", True)):
            with self.subTest(lost=lost), TemporaryDirectory() as parent:
                directory = Path(parent)
                owner = ExternalMultipartAuthorityFixture(directory / "external.sqlite")
                owner.enroll(self.previous)
                with self.fixture(directory) as (endpoint, origin, cert, state, _):
                    with Client(endpoint, token="test-only-driver", ca_file=cert) as client:
                        files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                        state[lost] = value
                        with self.assertRaises(FileOutputOutcomeUncertain):
                            self.submit(owner, files, stage, self.payload)
                        saved = owner.pending_multipart_file_output(self.previous)
                        self.assertTrue(saved.uncertain)
                        self.assertIsNone(saved.acknowledged)
                        before = (state["multipart_begin"], tuple(state["multipart_parts"]),
                                  state["multipart_complete"], state["put"], state["head"], state["stage"])
                        reopened = ExternalMultipartAuthorityFixture(owner.path)
                        for payload in (self.payload, None):
                            with self.assertRaises(FileOutputOutcomeUncertain):
                                self.submit(reopened, files, stage, payload)
                        with self.assertRaises(DatasetReadError):
                            submit_file_roster_with_authority(reopened, self.previous, files, stage,
                                FileOutputRosterIntent((self.intent,)), {self.intent.location.path: self.payload})
                        with self.assertRaises(DatasetReadError):
                            submit_stage_output_with_authority(reopened, self.previous, stage, self.stage_intent)
                        successor = reopened.handoff(self.previous, "replacement")
                        with self.assertRaisesRegex(DatasetReadError, "Drain"):
                            submit_multipart_file_output_with_authority(reopened, successor, files, stage,
                                                                        self.intent, self.payload)
                        self.assertEqual((state["multipart_begin"], tuple(state["multipart_parts"]),
                                          state["multipart_complete"], state["put"], state["head"], state["stage"]), before)
                        self.assertEqual(before[-3:], (0, 0, 0))

    def test_known_complete_ack_readback_restart_no_payload_then_stage_get_only(self):
        with TemporaryDirectory() as parent:
            directory = Path(parent)
            owner = ExternalMultipartAuthorityFixture(directory / "external.sqlite")
            owner.enroll(self.previous)
            with self.fixture(directory) as (endpoint, origin, cert, state, _):
                with Client(endpoint, token="test-only-driver", ca_file=cert, max_retries=0) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    state["bad_get"] = True
                    with self.assertRaisesRegex(DatasetReadError, "bytes differ"):
                        self.submit(owner, files, stage, self.payload)
                    saved = owner.pending_multipart_file_output(self.previous)
                    self.assertIsNotNone(saved.acknowledged)
                    self.assertFalse(saved.uncertain)
                    before = (state["multipart_begin"], tuple(state["multipart_parts"]), state["multipart_complete"])
                    state["bad_get"] = False
                    state["stage_lost"] = True
                    reopened = ExternalMultipartAuthorityFixture(owner.path)
                    with self.assertRaises(RequestError):
                        self.submit(reopened, files, stage, None)
                    self.assertEqual(reopened.pending_stage_output(self.previous), self.stage_intent)
                    state["stage_lost"] = False
                    successor = reopened.handoff(self.previous, "replacement")
                    with self.assertRaisesRegex(DatasetReadError, "fenced"):
                        submit_stage_output_with_authority(owner, self.previous, stage, self.stage_intent)
                    self.assertEqual(submit_stage_output_with_authority(
                        reopened, successor, stage, self.stage_intent).state, "PUBLISHED")
                    self.assertEqual(reopened.confirm_stage_output(successor, stage, self.stage_intent).cursor,
                                     self.candidate.cursor)
                    self.assertEqual((state["multipart_begin"], tuple(state["multipart_parts"]),
                                      state["multipart_complete"]), before)
                    self.assertEqual((state["stage"], state["put"]), (1, 0))

    def test_actual_concurrent_external_begin_is_entered_only_once(self):
        with TemporaryDirectory() as parent:
            directory = Path(parent)
            owner = ExternalMultipartAuthorityFixture(directory / "external.sqlite")
            owner.enroll(self.previous)
            with self.fixture(directory) as (endpoint, origin, cert, state, _):
                entered, release = Event(), Event()

                def await_second():
                    entered.set()
                    if not release.wait(10):
                        raise AssertionError("Second application connection did not contend")
                state["before_begin_ack"] = await_second

                def perform():
                    reopened = ExternalMultipartAuthorityFixture(owner.path)
                    with Client(endpoint, token="test-only-driver", ca_file=cert) as client:
                        files = FileClient(client, worker_origins=[origin], ca_file=cert)
                        return self.submit(reopened, files, StageClient(client), self.payload)
                with ThreadPoolExecutor(max_workers=2) as pool:
                    first = pool.submit(perform)
                    try:
                        self.assertTrue(entered.wait(10))
                        later = pool.submit(perform)
                        with self.assertRaises(FileOutputOutcomeUncertain):
                            later.result(timeout=10)
                        self.assertEqual(state["multipart_begin"], 1)
                    finally:
                        release.set()
                    actual, status = first.result(timeout=20)
                    self.assertEqual((actual, status.state), (self.stage_intent, "PUBLISHED"))
                    self.assertEqual((state["multipart_begin"], state["multipart_complete"], state["stage"]), (1, 1, 1))

    def test_actual_completed_object_without_external_ack_remains_unknown(self):
        class AckSaveFailed(ExternalMultipartAuthorityFixture):
            def replace_multipart_file_attempt(self, previous, before, after):
                if after.acknowledged is not None:
                    raise IOError("External completion ACK persistence unavailable")
                return super().replace_multipart_file_attempt(previous, before, after)
        with TemporaryDirectory() as parent:
            directory = Path(parent)
            owner = AckSaveFailed(directory / "external.sqlite")
            owner.enroll(self.previous)
            with self.fixture(directory) as (endpoint, origin, cert, state, local):
                with Client(endpoint, token="test-only-driver", ca_file=cert) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    with self.assertRaises(FileOutputOutcomeUncertain):
                        self.submit(owner, files, stage, self.payload)
                    self.assertEqual(local[self.intent.location.path].read_bytes(), self.payload)
                    saved = owner.pending_multipart_file_output(self.previous)
                    self.assertTrue(saved.uncertain)
                    self.assertTrue(saved.receipt.completion_attempted)
                    self.assertIsNone(saved.acknowledged)
                    reopened = ExternalMultipartAuthorityFixture(owner.path)
                    with self.assertRaises(FileOutputOutcomeUncertain):
                        self.submit(reopened, files, stage, None)
                    self.assertEqual((state["multipart_begin"], state["multipart_complete"], state["head"],
                                      state["stage"], state["put"]), (1, 1, 0, 0, 0))

    def test_external_wrong_callback_result_never_dispatches_entered_part(self):
        class WrongReceipt(ExternalMultipartAuthorityFixture):
            def replace_multipart_file_attempt(self, previous, before, after):
                saved = super().replace_multipart_file_attempt(previous, before, after)
                if after.receipt and after.receipt.part_attempted is not None:
                    return before
                return saved
        with TemporaryDirectory() as parent:
            directory = Path(parent)
            owner = WrongReceipt(directory / "external.sqlite")
            owner.enroll(self.previous)
            with self.fixture(directory) as (endpoint, origin, cert, state, _):
                with Client(endpoint, token="test-only-driver", ca_file=cert) as client:
                    files, stage = FileClient(client, worker_origins=[origin], ca_file=cert), StageClient(client)
                    with self.assertRaisesRegex(DatasetReadError, "did not save the exact multipart"):
                        self.submit(owner, files, stage, self.payload)
                    saved = owner.pending_multipart_file_output(self.previous)
                    self.assertTrue(saved.uncertain)
                    self.assertEqual(saved.receipt.part_attempted, 1)
                    self.assertEqual(state["multipart_parts"], [])
                    reopened = ExternalMultipartAuthorityFixture(owner.path)
                    with self.assertRaises(FileOutputOutcomeUncertain):
                        self.submit(reopened, files, stage, self.payload)
                    self.assertEqual((state["multipart_begin"], state["multipart_complete"], state["head"],
                                      state["stage"], state["put"]), (1, 0, 0, 0, 0))
