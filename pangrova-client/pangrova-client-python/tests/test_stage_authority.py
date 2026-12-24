"""Original external application Stage authority contract; real HTTP fixture."""
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from pangrova import Client, ConnectionError
from pangrova.dataset import DatasetReadError
from pangrova.integrations import StageOutputAuthority, submit_stage_output_with_authority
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
