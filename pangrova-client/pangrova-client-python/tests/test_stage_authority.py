"""Original external application Stage authority contract; real HTTP fixture."""
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
import sqlite3
from contextlib import closing
import unittest

from pangrova import Client, ConnectionError, ProtocolError
from pangrova.dataset import DatasetReadError
from pangrova.integrations import (ApplicationCheckpoint, StageOutputAuthority,
                                   StageOutputConfirmationAuthority, confirm_stage_output_with_authority,
                                   submit_stage_output_with_authority)
from pangrova.stage import StageClient
from stage_output_fixture import ExternalStageAuthorityFixture, lost_post_stage, receipt_fixture_intent


class StageAuthorityTest(unittest.TestCase):
    def test_exact_external_owner_restart_after_unknown_post_then_get_only(self):
        previous, intent = receipt_fixture_intent()
        with TemporaryDirectory() as directory:
            path = Path(directory) / "external.db"
            owner = ExternalStageAuthorityFixture(path)
            self.assertIsInstance(owner, StageOutputAuthority)
            owner.enroll(previous)
            with lost_post_stage(intent) as (endpoint, calls, state), Client(endpoint, allow_insecure=True) as client:
                stage = StageClient(client)
                with self.assertRaises(ConnectionError):
                    submit_stage_output_with_authority(owner, previous, stage, intent)
                self.assertEqual(calls, ["POST"])
                replacement = ExternalStageAuthorityFixture(path)
                successor = replacement.handoff(previous, "new-owner")
                with self.assertRaisesRegex(DatasetReadError, "fenced"):
                    submit_stage_output_with_authority(owner, previous, stage, intent)
                self.assertEqual(calls, ["POST"])
                self.assertEqual(submit_stage_output_with_authority(
                    replacement, successor, stage, intent).state, "PUBLISHED")
                state["bad_digest"] = True
                with self.assertRaises(DatasetReadError):
                    replacement.confirm_stage_output(successor, stage, intent)
                self.assertEqual(replacement.pending_stage_output(successor), intent)
                state["bad_digest"] = False
                checkpoint = replacement.confirm_stage_output(successor, stage, intent)
                self.assertEqual(checkpoint.cursor, intent.candidate.cursor)
                self.assertEqual(checkpoint.owner, successor.owner)
                self.assertEqual(calls.count("POST"), 1)

    def test_incomplete_owner_result_never_dispatches(self):
        previous, intent = receipt_fixture_intent()

        class UnconfirmedReservation:
            def __init__(self, first, pending):
                self.first, self.pending = first, pending

            def reserve_stage_output(self, previous, intent):
                return self.first

            def pending_stage_output(self, previous):
                return self.pending

        with lost_post_stage(intent) as (endpoint, calls, _), Client(endpoint, allow_insecure=True) as client:
            stage = StageClient(client)
            with self.assertRaises(TypeError):
                submit_stage_output_with_authority(object(), previous, stage, intent)
            with self.assertRaisesRegex(DatasetReadError, "changed before dispatch"):
                submit_stage_output_with_authority(UnconfirmedReservation(True, None), previous, stage, intent)
            with self.assertRaisesRegex(ValueError, "explicit"):
                submit_stage_output_with_authority(UnconfirmedReservation(1, intent), previous, stage, intent)
            successor = replace(previous, owner="successor", generation=previous.generation + 1)
            with self.assertRaisesRegex(DatasetReadError, "current original owner"):
                submit_stage_output_with_authority(UnconfirmedReservation(True, intent), successor, stage, intent)
            self.assertEqual(calls, [])


    def test_original_complete_source_receipts_required_before_external_commit(self):
        previous, intent = receipt_fixture_intent()

        class CountingOwner(ExternalStageAuthorityFixture):
            calls = 0

            def commit_verified_stage_output(self, previous, candidate, intent, status):
                self.calls += 1
                return super().commit_verified_stage_output(previous, candidate, intent, status)

        with TemporaryDirectory() as directory:
            owner = CountingOwner(Path(directory) / "external.db")
            self.assertIsInstance(owner, StageOutputConfirmationAuthority)
            owner.enroll(previous)
            with lost_post_stage(intent) as (endpoint, calls, state), Client(endpoint, allow_insecure=True) as client:
                stage = StageClient(client)
                with self.assertRaises(ConnectionError):
                    submit_stage_output_with_authority(owner, previous, stage, intent)
                state["bad_digest"] = True
                with self.assertRaises((DatasetReadError, ProtocolError)):
                    confirm_stage_output_with_authority(owner, previous, stage, intent)
                self.assertEqual(owner.calls, 0)
                state["bad_digest"] = False
                state["page_status"] = {"requestSha256": "f" * 64}
                with self.assertRaises((DatasetReadError, ProtocolError)):
                    confirm_stage_output_with_authority(owner, previous, stage, intent)
                self.assertEqual(owner.calls, 0)
                self.assertEqual(owner.pending_stage_output(previous), intent)
                state["page_status"] = {}
                result = confirm_stage_output_with_authority(owner, previous, stage, intent)
                self.assertEqual(result, intent.candidate)
                self.assertEqual(owner.calls, 1)
                self.assertIsNone(owner.pending_stage_output(result))
                self.assertEqual(calls.count("POST"), 1)

    def test_owner_fenced_after_network_receipt_cannot_commit_stale_progress(self):
        previous, intent = receipt_fixture_intent()

        class LaterFence(ExternalStageAuthorityFixture):
            successor = None

            def commit_verified_stage_output(self, previous, candidate, intent, status):
                # Actual authorized complete network proof preceded this
                # handoff. The original transaction must still compare owner.
                self.successor = self.handoff(previous, "new-owner")
                return super().commit_verified_stage_output(previous, candidate, intent, status)

        with TemporaryDirectory() as directory:
            owner = LaterFence(Path(directory) / "external.db")
            owner.enroll(previous)
            with lost_post_stage(intent) as (endpoint, calls, _), Client(endpoint, allow_insecure=True) as client:
                stage = StageClient(client)
                with self.assertRaises(ConnectionError):
                    submit_stage_output_with_authority(owner, previous, stage, intent)
                with self.assertRaisesRegex(DatasetReadError, "fenced"):
                    confirm_stage_output_with_authority(owner, previous, stage, intent)
                self.assertIsNotNone(owner.successor)
                replacement = ExternalStageAuthorityFixture(owner.path)
                self.assertEqual(replacement.pending_stage_output(owner.successor), intent)
                result = confirm_stage_output_with_authority(replacement, owner.successor, stage, intent)
                self.assertEqual(result.cursor, intent.candidate.cursor)
                self.assertEqual(result.owner, "new-owner")
                self.assertEqual(result.generation, owner.successor.generation)
                with closing(sqlite3.connect(owner.path)) as con:
                    self.assertEqual(con.execute("SELECT key, manifest FROM output_receipt").fetchall(),
                                     [(result.output_key, "b"*64)])
                self.assertEqual(calls.count("POST"), 1)

    def test_actual_external_commit_lost_ack_requires_independent_original_receipt_lookup(self):
        previous, intent = receipt_fixture_intent()

        class LostCommitAcknowledgement(ExternalStageAuthorityFixture):
            calls = 0

            def commit_verified_stage_output(self, previous, candidate, intent, status):
                self.calls += 1
                super().commit_verified_stage_output(previous, candidate, intent, status)
                raise TimeoutError("Application commit acknowledgement unavailable")

        with TemporaryDirectory() as directory:
            owner = LostCommitAcknowledgement(Path(directory) / "external.db")
            owner.enroll(previous)
            with lost_post_stage(intent) as (endpoint, calls, _), Client(endpoint, allow_insecure=True) as client:
                stage = StageClient(client)
                with self.assertRaises(ConnectionError):
                    submit_stage_output_with_authority(owner, previous, stage, intent)
                with self.assertRaises(TimeoutError):
                    confirm_stage_output_with_authority(owner, previous, stage, intent)
                self.assertEqual(owner.calls, 1)
                # Reopen the application's original durable state. No SDK
                # resubmission or inference from the proposed candidate.
                with closing(sqlite3.connect(owner.path)) as con:
                    wire, pending = con.execute("SELECT checkpoint, pending FROM original_application").fetchone()
                    confirmed = ApplicationCheckpoint.from_wire(wire)
                    self.assertEqual(confirmed, intent.candidate)
                    self.assertIsNone(pending)
                    self.assertEqual(con.execute("SELECT key, manifest FROM output_receipt").fetchall(),
                                     [(confirmed.output_key, "b"*64)])
                reopened = ExternalStageAuthorityFixture(owner.path)
                self.assertIsNone(reopened.pending_stage_output(confirmed))
                self.assertEqual(owner.calls, 1)
                self.assertEqual(calls.count("POST"), 1)

    def test_unconfirmed_or_different_return_cannot_be_reported_as_success(self):
        previous, intent = receipt_fixture_intent()

        class WrongResult(ExternalStageAuthorityFixture):
            calls = 0

            def commit_verified_stage_output(self, previous, candidate, intent, status):
                self.calls += 1
                return previous

        with TemporaryDirectory() as directory:
            owner = WrongResult(Path(directory) / "external.db")
            owner.enroll(previous)
            with lost_post_stage(intent) as (endpoint, calls, _), Client(endpoint, allow_insecure=True) as client:
                stage = StageClient(client)
                with self.assertRaises(TypeError):
                    confirm_stage_output_with_authority(object(), previous, stage, intent)
                self.assertEqual(calls, [])
                with self.assertRaises(ConnectionError):
                    submit_stage_output_with_authority(owner, previous, stage, intent)
                with self.assertRaisesRegex(DatasetReadError, "exact Stage output checkpoint"):
                    confirm_stage_output_with_authority(owner, previous, stage, intent)
                self.assertEqual(owner.calls, 1)
                self.assertEqual(owner.pending_stage_output(previous), intent)
                self.assertEqual(calls.count("POST"), 1)
