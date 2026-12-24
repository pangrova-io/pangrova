"""Exact installed Ray sink and original HTTP/local application owner."""
from pathlib import Path
import os
import pickle
from tempfile import TemporaryDirectory
import unittest

import pyarrow as pa
import ray
from pangrova import Client, ConnectionError
from pangrova.dataset import DatasetReadError
from pangrova.integrations import LocalCheckpointStore, StageReceiptRoster
from pangrova.stage import StageClient
from pangrova_ray.output import StageReceiptDatasink, submit_preverified_stage_output
from stage_output_fixture import ExternalStageAuthorityFixture, lost_post_stage, receipt_fixture_intent


class RayReceiptSinkTest(unittest.TestCase):
    def test_actual_ray_datasink_exact_roster_then_original_driver_commit(self):
        previous, intent = receipt_fixture_intent()
        roster = StageReceiptRoster.from_intent(intent)
        sink = pickle.loads(pickle.dumps(StageReceiptDatasink(roster)))
        self.assertEqual(set(vars(sink)), {"roster", "completed"})
        self.assertEqual(sink.roster, roster)
        with TemporaryDirectory() as directory:
            store = LocalCheckpointStore(Path(directory) / "driver.db")
            store.enroll(previous)
            table = roster.arrow_table()
            driver_pid = os.getpid()

            def commit(con, key, status):
                self.assertEqual(os.getpid(), driver_pid)
                self.assertEqual(status.manifest_sha256, "b"*64)
                con.execute("CREATE TABLE IF NOT EXISTS receipt (key TEXT PRIMARY KEY)")
                con.execute("INSERT INTO receipt VALUES (?)", (key,))

            with lost_post_stage(intent) as (endpoint, calls, state), Client(endpoint, allow_insecure=True) as client:
                stage = StageClient(client)
                try:
                    ray.init(num_cpus=2, include_dashboard=False, log_to_driver=False)
                    duplicate = ray.data.from_arrow(pa.concat_tables([table.slice(0, 1), table.slice(0, 1)]))
                    with self.assertRaises(Exception):
                        submit_preverified_stage_output(duplicate, store, previous, stage, intent)
                    self.assertEqual(calls, [])
                    valid = ray.data.from_arrow(table).repartition(2)
                    with self.assertRaises(ConnectionError):
                        submit_preverified_stage_output(valid, store, previous, stage, intent, concurrency=2)
                    self.assertEqual(calls, ["POST"])
                    self.assertEqual(store.pending_stage_output(previous), intent)
                    self.assertEqual(submit_preverified_stage_output(
                        valid, store, previous, stage, intent, concurrency=2).state, "PUBLISHED")
                    self.assertEqual(store.confirm_stage_output(previous, stage, intent, commit).cursor,
                                     intent.candidate.cursor)
                    self.assertEqual(calls.count("POST"), 1)
                finally:
                    ray.shutdown()


    def test_actual_ray_external_application_owner_restart_and_get_only_handoff(self):
        previous, intent = receipt_fixture_intent()
        roster = StageReceiptRoster.from_intent(intent)
        with TemporaryDirectory() as directory:
            path = Path(directory) / "external.db"
            owner = ExternalStageAuthorityFixture(path)
            owner.enroll(previous)
            with lost_post_stage(intent) as (endpoint, calls, state), Client(endpoint, allow_insecure=True) as client:
                stage = StageClient(client)
                try:
                    ray.init(num_cpus=2, include_dashboard=False, log_to_driver=False)
                    valid = ray.data.from_arrow(roster.arrow_table()).repartition(2)
                    with self.assertRaises(ConnectionError):
                        submit_preverified_stage_output(valid, owner, previous, stage, intent, concurrency=2)
                    self.assertEqual(calls, ["POST"])
                    replacement = ExternalStageAuthorityFixture(path)
                    self.assertEqual(replacement.pending_stage_output(previous), intent)
                    successor = replacement.handoff(previous, "replacement")
                    with self.assertRaisesRegex(DatasetReadError, "fenced"):
                        submit_preverified_stage_output(valid, owner, previous, stage, intent, concurrency=2)
                    self.assertEqual(calls, ["POST"])
                    self.assertEqual(submit_preverified_stage_output(
                        valid, replacement, successor, stage, intent, concurrency=2).state, "PUBLISHED")
                    self.assertEqual(replacement.confirm_stage_output(successor, stage, intent).cursor,
                                     intent.candidate.cursor)
                    self.assertEqual(calls.count("POST"), 1)
                finally:
                    ray.shutdown()
