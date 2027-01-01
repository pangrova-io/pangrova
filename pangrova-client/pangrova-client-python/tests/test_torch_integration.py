"""Actual PyTorch CPU + Arrow fixture tests; no deployed Pangrova/GPU claim."""
from dataclasses import replace
from threading import Thread
import os
import json
from pathlib import Path
import subprocess
import socket
import sys
import pickle
import unittest
from unittest.mock import patch

import numpy as np
import pyarrow as pa
import torch

from pangrova import Client
from pangrova.dataset_client import get_materialized_dataset_manifest, get_snapshot_dataset_manifest
from pangrova.dataset_tensor import DatasetTensorLayout, DatasetVariableTensorLayout
from pangrova.errors import ProtocolError
from pangrova.integrations import ApplicationCheckpoint, InputSelection, ReadBudget, WorkerClientFactory
from pangrova.integrations.torch import PangrovaIterableDataset, convert_arrow_batch, numeric_tensors
from ecosystem_arrow_oracle import canonical_ipc_digest
from test_dataset_client import FixtureFlight, FixtureRest


def fixture_client():
    # The descriptor carries only this module/function name. Credentials are
    # acquired locally in the worker rather than serialized in a closure.
    return Client(os.environ["PANGROVA_TORCH_TEST_URL"], token="fixture-token", allow_insecure=True)


class TorchConversionTest(unittest.TestCase):
    def test_owned_big_endian_fixed_and_ragged_with_nulls(self):
        from types import SimpleNamespace
        fixed = DatasetTensorLayout("fixed", "int16", (2,), ("x",), "big", "m", 4)
        ragged = DatasetVariableTensorLayout("ragged", "shape", "float32", ("x",), "little", "m")
        manifest = SimpleNamespace(columns=("id", "fixed", "ragged", "shape", "media"),
                                   tensor_columns=(fixed,), variable_tensor_columns=(ragged,))
        batch = pa.record_batch([
            pa.array([2**60 + 1, None], pa.int64()),
            pa.array([np.array([2, 4], dtype=">i2").tobytes(), None], pa.binary()),
            pa.array([None, np.array([1.5, 2.5, 3.5], dtype="<f4").tobytes()], pa.binary()),
            pa.array([None, [3]], pa.list_(pa.int32())),
            pa.array(["asset-a", None]),
        ], names=manifest.columns)
        columns = ("id", "fixed", "ragged", "media")
        out = convert_arrow_batch(batch, manifest, columns, output_max_bytes=1024, media_columns=("media",))
        self.assertEqual(out["id"]["values"].dtype, torch.int64)
        self.assertEqual(out["id"]["values"].tolist(), [2**60 + 1, 0])
        self.assertEqual(out["id"]["valid"].tolist(), [True, False])
        self.assertEqual(out["fixed"]["values"][0].dtype, torch.int16)
        self.assertEqual(out["fixed"]["values"][0].tolist(), [2, 4])
        out["fixed"]["values"][0][0] = 9
        self.assertEqual(batch.column("fixed")[0].as_py(), b"\x00\x02\x00\x04")
        self.assertIsNone(out["fixed"]["values"][1])
        self.assertEqual(out["ragged"]["values"][1].tolist(), [1.5, 2.5, 3.5])
        self.assertEqual(out["ragged"]["axes"], ("x",))
        self.assertEqual(out["media"]["values"], ("asset-a", None))
        with self.assertRaisesRegex(ValueError, "budget"):
            convert_arrow_batch(batch, manifest, columns, output_max_bytes=2, media_columns=("media",))
        with self.assertRaises(ProtocolError):
            wrong = batch.set_column(3, "shape", pa.array([None, [4]], pa.list_(pa.int32())))
            convert_arrow_batch(wrong, manifest, columns, output_max_bytes=1024, media_columns=("media",))
        with self.assertRaises(ValueError):
            convert_arrow_batch(batch, manifest, ("media",), output_max_bytes=1024)

    def test_checkpoint_rechecks_local_world_on_write_read_and_transaction(self):
        from contextlib import closing
        from tempfile import TemporaryDirectory
        import sqlite3
        from pangrova.dataset import DatasetSourceVersion, MaterializedDatasetManifest
        from pangrova.integrations._checkpoint import ApplicationCheckpoint, LocalCheckpointStore
        from pangrova.integrations.torch_checkpoint import LocalTorchCheckpoint, TorchCPUState

        manifest = MaterializedDatasetManifest(
            catalog="lake", schema="ml", name="training", version=7,
            manifest_sha256="a" * 64, schema_sha256="b" * 64, columns=("id",),
            retention_until_epoch_ms=2000000000000,
            source_versions=(DatasetSourceVersion("lake.ml.table", "ICEBERG", "7"),),
            order_version="v1", row_count=2)
        selection = InputSelection(manifest, "MATERIALIZED", ("id",), ReadBudget(100, 4096, 10, 2, 10), 0, 2)
        initial = ApplicationCheckpoint.begin(selection.shard(0, 1), "local", epoch=7)
        first = initial.cursor.advance(0, 1)
        with patch.dict(os.environ, {"WORLD_SIZE": "1"}), TemporaryDirectory() as directory:
            model = torch.nn.Linear(1, 1)
            optimizer = torch.optim.SGD(model.parameters(), lr=0.2)
            payload = TorchCPUState.capture(model, optimizer, max_bytes=65536)
            store = LocalCheckpointStore(Path(directory) / "app.sqlite")
            local = LocalTorchCheckpoint(store, max_bytes=65536)
            store.enroll(initial)

            def count():
                with closing(sqlite3.connect(store.database)) as con:
                    return con.execute("SELECT count(*) FROM application_torch_cpu_state").fetchone()[0]

            with patch.dict(os.environ, {"WORLD_SIZE": "2"}):
                with self.assertRaisesRegex(ValueError, "distributed training"):
                    local.acknowledge(initial, first, payload)
            self.assertEqual(store.read(initial), initial)
            self.assertEqual(count(), 0)

            original_acknowledge = store.acknowledge

            def world_changes_before_callback(previous, candidate, write):
                with patch.dict(os.environ, {"WORLD_SIZE": "2"}):
                    return original_acknowledge(previous, candidate, write)

            with patch.object(store, "acknowledge", side_effect=world_changes_before_callback):
                with self.assertRaisesRegex(ValueError, "distributed training"):
                    local.acknowledge(initial, first, payload)
            self.assertEqual(store.read(initial), initial)
            self.assertEqual(count(), 0)

            committed = local.acknowledge(initial, first, payload)
            self.assertEqual(count(), 1)
            self.assertEqual(local.read(committed), (committed, payload))
            with patch.dict(os.environ, {"WORLD_SIZE": "2"}):
                with self.assertRaisesRegex(ValueError, "distributed training"):
                    local.read(committed)

            original_read = store.read

            def world_changes_during_read(previous):
                result = original_read(previous)
                os.environ["WORLD_SIZE"] = "2"
                return result

            with patch.object(store, "read", side_effect=world_changes_during_read):
                with self.assertRaisesRegex(ValueError, "distributed training"):
                    local.read(committed)
            os.environ["WORLD_SIZE"] = "1"
            self.assertEqual(local.read(committed), (committed, payload))
            self.assertEqual(store.read(committed), committed)
            self.assertEqual(count(), 1)

    def test_vector_shape_mask_and_exact_dense_example(self):
        from types import SimpleNamespace
        tags = {b"ARROW:extension:name": b"pangrova.vector", b"ARROW:extension:metadata": b"2"}
        schema = pa.schema([pa.field("feature", pa.list_(pa.float32()), metadata=tags)])
        batch = pa.record_batch([pa.array([[1.25, 2.5], None], type=schema.field(0).type)], schema=schema)
        manifest = SimpleNamespace(columns=("feature",))
        out = convert_arrow_batch(batch, manifest, manifest.columns, output_max_bytes=100)
        self.assertEqual(out["feature"]["values"].tolist(), [[1.25, 2.5], [0.0, 0.0]])
        self.assertEqual(out["feature"]["valid"].tolist(), [True, False])
        self.assertEqual(numeric_tensors(batch.slice(0, 1), ("feature",))[0].tolist(), [[1.25, 2.5]])
        bad = pa.record_batch([pa.array([[1.0, None]], type=schema.field(0).type)], schema=schema)
        with self.assertRaises(ValueError):
            convert_arrow_batch(bad, manifest, manifest.columns, output_max_bytes=100)


class TorchCheckpointIntegrityTest(unittest.TestCase):
    def _enrolled(self, directory):
        from test_integration_contract import IntegrationContractTest
        from pangrova.integrations import LocalCheckpointStore
        from pangrova.integrations.torch_checkpoint import LocalTorchCheckpoint
        fixture = IntegrationContractTest()
        fixture.setUp()
        initial = ApplicationCheckpoint.begin(fixture.select().shard(0, 1), "local", epoch=7)
        store = LocalCheckpointStore(Path(directory) / "app.sqlite")
        local = LocalTorchCheckpoint(store, max_bytes=65536)
        store.enroll(initial)
        return initial, initial.cursor.advance(0, 3), store, local

    def test_torch_state_table_triggers_and_schema_are_owned_by_the_same_transaction(self):
        from contextlib import closing
        import sqlite3
        from tempfile import TemporaryDirectory
        from pangrova.dataset import DatasetReadError
        from pangrova.integrations.torch_checkpoint import TorchCPUState
        with patch.dict(os.environ, {"WORLD_SIZE": "1"}), TemporaryDirectory() as raw:
            initial, first, store, local = self._enrolled(Path(raw).resolve())
            model = torch.nn.Linear(1, 1)
            optimizer = torch.optim.SGD(model.parameters(), lr=0.2)
            payload = TorchCPUState.capture(model, optimizer, max_bytes=65536)
            with closing(sqlite3.connect(store.database)) as con, con:
                con.execute("""CREATE TRIGGER suppress_state BEFORE INSERT ON application_torch_cpu_state
                               BEGIN SELECT RAISE(IGNORE); END""")
            with self.assertRaisesRegex(DatasetReadError, "state-table triggers"):
                local.acknowledge(initial, first, payload)
            self.assertEqual(store.read(initial), initial)
            with closing(sqlite3.connect(store.database)) as con:
                self.assertEqual(con.execute("SELECT COUNT(*) FROM application_torch_cpu_state").fetchone(), (0,))
            with closing(sqlite3.connect(store.database)) as con, con:
                con.execute("DROP TRIGGER suppress_state")
            committed = local.acknowledge(initial, first, payload)
            self.assertEqual(local.read(committed), (committed, payload))

    def test_incompatible_or_tampered_state_table_is_rejected_without_mutation(self):
        from contextlib import closing
        import sqlite3
        from tempfile import TemporaryDirectory
        from pangrova.dataset import DatasetReadError
        from pangrova.integrations import LocalCheckpointStore
        from pangrova.integrations.torch_checkpoint import LocalTorchCheckpoint
        from test_integration_contract import IntegrationContractTest
        with patch.dict(os.environ, {"WORLD_SIZE": "1"}), TemporaryDirectory() as raw:
            root = Path(raw).resolve()
            fixture = IntegrationContractTest()
            fixture.setUp()
            initial = ApplicationCheckpoint.begin(fixture.select().shard(0, 1), "local", epoch=7)
            database = root / "app.sqlite"
            store = LocalCheckpointStore(database)
            store.enroll(initial)
            with closing(sqlite3.connect(database)) as con, con:
                con.execute("""CREATE TABLE application_torch_cpu_state (
                            output_key TEXT PRIMARY KEY NOT NULL, state BLOB NOT NULL)""")
                con.execute("CREATE TABLE application_records(value TEXT)")
                con.execute("INSERT INTO application_records VALUES ('preserved')")
                schema = con.execute("SELECT sql FROM sqlite_schema ORDER BY name").fetchall()
                rows = con.execute("SELECT * FROM application_torch_cpu_state").fetchall()
            with self.assertRaisesRegex(DatasetReadError, "state table schema"):
                LocalTorchCheckpoint(store, max_bytes=65536)
            with closing(sqlite3.connect(database)) as con:
                self.assertEqual(con.execute("SELECT sql FROM sqlite_schema ORDER BY name").fetchall(), schema)
                self.assertEqual(con.execute("SELECT * FROM application_torch_cpu_state").fetchall(), rows)
                self.assertEqual(con.execute("SELECT * FROM application_records").fetchall(), [("preserved",)])

    def test_failed_restore_of_incompatible_or_corrupt_state_preserves_target_objects(self):
        from hashlib import sha256
        from tempfile import TemporaryDirectory
        from pangrova.dataset import DatasetReadError
        from pangrova.integrations.torch_checkpoint import TorchCPUState
        with patch.dict(os.environ, {"WORLD_SIZE": "1"}), TemporaryDirectory() as raw:
            initial, first, _, _ = self._enrolled(Path(raw).resolve())
            torch.manual_seed(31337)
            source_model = torch.nn.Sequential(torch.nn.Linear(1, 1), torch.nn.Linear(1, 1))
            source_optimizer = torch.optim.SGD(source_model.parameters(), lr=0.3, momentum=0.9)
            source_model(torch.ones((1, 1))).sum().backward()
            source_optimizer.step()
            payload = TorchCPUState.capture(source_model, source_optimizer, max_bytes=65536)
            checkpoint = payload.candidate(initial, first)
            self.assertEqual(checkpoint.model_state_sha256, sha256(payload.model_optimizer).hexdigest())
            incompatible_model = torch.nn.Sequential(torch.nn.Linear(1, 1), torch.nn.Linear(2, 1))
            incompatible_optimizer = torch.optim.SGD(incompatible_model.parameters(), lr=0.9, momentum=0.9)
            wrong_optimizer_model = torch.nn.Sequential(torch.nn.Linear(1, 1), torch.nn.Linear(1, 1))
            wrong_optimizer = torch.optim.Adam(wrong_optimizer_model.parameters(), lr=0.123)
            torch.rand(3)
            expected_rng = torch.get_rng_state().clone()

            def assert_unchanged(model, optimizer, model_before, optimizer_before):
                for name, value in model_before.items():
                    self.assertTrue(torch.equal(model.state_dict()[name], value), name)
                actual = optimizer.state_dict()
                self.assertEqual(actual["state"], optimizer_before["state"])
                self.assertEqual(actual["param_groups"], optimizer_before["param_groups"])
                self.assertTrue(torch.equal(torch.get_rng_state(), expected_rng))

            model_before = {name: value.clone() for name, value in incompatible_model.state_dict().items()}
            optimizer_before = incompatible_optimizer.state_dict()
            with self.assertRaises(DatasetReadError):
                payload.restore(checkpoint, incompatible_model, incompatible_optimizer, max_bytes=65536)
            assert_unchanged(incompatible_model, incompatible_optimizer, model_before, optimizer_before)

            model_before = {name: value.clone() for name, value in wrong_optimizer_model.state_dict().items()}
            optimizer_before = wrong_optimizer.state_dict()
            with self.assertRaises(DatasetReadError):
                payload.restore(checkpoint, wrong_optimizer_model, wrong_optimizer, max_bytes=65536)
            assert_unchanged(wrong_optimizer_model, wrong_optimizer, model_before, optimizer_before)

            corrupt = replace(payload, model_optimizer=b"not-a-torch-state-payload")
            corrupt_checkpoint = replace(checkpoint, model_state_sha256=sha256(corrupt.model_optimizer).hexdigest())
            with self.assertRaises(DatasetReadError):
                corrupt.restore(corrupt_checkpoint, wrong_optimizer_model, wrong_optimizer, max_bytes=65536)
            assert_unchanged(wrong_optimizer_model, wrong_optimizer, model_before, optimizer_before)

            restored_model = torch.nn.Sequential(torch.nn.Linear(1, 1), torch.nn.Linear(1, 1))
            restored_optimizer = torch.optim.SGD(restored_model.parameters(), lr=1.0, momentum=0.9)
            payload.restore(checkpoint, restored_model, restored_optimizer, max_bytes=65536)
            for actual, wanted in zip(restored_model.parameters(), source_model.parameters(), strict=True):
                self.assertTrue(torch.equal(actual, wanted))
            self.assertEqual(restored_optimizer.param_groups[0]["lr"], 0.3)
            self.assertTrue(torch.equal(torch.get_rng_state(),
                                        torch.tensor(list(payload.torch_rng), dtype=torch.uint8)))


class TorchFlightTest(unittest.TestCase):
    def setUp(self):
        self.flight = FixtureFlight()
        self.flight.rows = [2**53 + i + 1 for i in range(7)]
        self.thread = Thread(target=self.flight.serve)
        self.thread.start()
        self.addCleanup(self.thread.join)
        self.addCleanup(self.flight.shutdown)
        self.rest = FixtureRest(self.flight)
        self.addCleanup(self.rest.close)
        self.rest.manifest.update(columns=["id"], splitRowCounts={"all": 7})
        self.rest.segments = [(0, 7, 1024)]
        with self.rest.client("fixture-token") as client:
            self.manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        self.factory = WorkerClientFactory(__name__, "fixture_client")
        self.env = {"PANGROVA_TORCH_TEST_URL": f"http://127.0.0.1:{self.rest.http.server_port}",
                    "RANK": "0", "WORLD_SIZE": "1"}
        self.budget = ReadBudget(100, 4096, 16, 2, 30)

    def test_worker_local_spawned_dataloader_preserves_exact_rows_and_closes(self):
        selection = InputSelection(self.manifest, "MATERIALIZED", ("id",), self.budget, 0, 7)
        with patch.dict(os.environ, self.env):
            dataset = PangrovaIterableDataset(selection, self.factory, worker_slots=2, shard_count=3)
            self.assertNotIn(b"fixture-token", pickle.dumps(dataset))
            loader = torch.utils.data.DataLoader(dataset, batch_size=None, num_workers=2,
                                                multiprocessing_context="spawn", prefetch_factor=1, timeout=45)
            observed = {}
            for draft in loader:
                for row, ordinal in zip(draft["columns"]["id"]["values"].tolist(),
                                        range(draft["start"], draft["stop"]), strict=True):
                    self.assertNotIn(ordinal, observed)
                    observed[ordinal] = row
            self.assertEqual(sorted(observed.items()), list(enumerate(self.flight.rows)))
            self.assertEqual(self.rest.opened, sum(event[0] == "DELETE" for event in self.rest.events))
            self.assertGreater(self.rest.opened, 0)

    def test_snapshot_has_no_ordinals_and_early_close(self):
        self.rest.manifest.update(readStrategy="SNAPSHOT", readCapability="SNAPSHOT_SQL",
                                  epoch=None, generation=None, jobId=None)
        self.rest.manifest.pop("splitRowCounts")
        self.rest.manifest.pop("orderVersion")
        with self.rest.client("fixture-token") as client:
            snapshot = get_snapshot_dataset_manifest(client, "lake", "training", "samples", 7)
        selection = InputSelection(snapshot, "SNAPSHOT", snapshot.columns, self.budget)
        with patch.dict(os.environ, self.env):
            with self.assertRaises(ValueError):
                PangrovaIterableDataset(selection, self.factory, shard_count=2)
            dataset = PangrovaIterableDataset(selection, self.factory)
            reader = iter(dataset)
            draft = next(reader)
            self.assertIsNone(draft["start"])
            self.assertIsNone(draft["stop"])
            reader.close()
            self.assertEqual(1, sum(event[0] == "DELETE" for event in self.rest.events))

    def test_empty_and_concurrency_reject_before_open(self):
        empty = replace(self.manifest, row_count=0)
        selection = InputSelection(empty, "MATERIALIZED", ("id",), self.budget, 0, 0)
        with patch.dict(os.environ, self.env):
            with self.assertRaisesRegex(ValueError, "concurrency"):
                PangrovaIterableDataset(selection, self.factory, worker_slots=3)
            self.assertEqual([], list(PangrovaIterableDataset(selection, self.factory)))
        self.assertEqual(0, self.flight.calls)


    def test_real_cpu_dataloader_two_rank_assignments_without_duplication(self):
        selection = InputSelection(self.manifest, "MATERIALIZED", ("id",), self.budget, 0, 7)
        observed = {}
        for rank in (0, 1):
            with patch.dict(os.environ, self.env | {"RANK": str(rank), "WORLD_SIZE": "2"}):
                dataset = PangrovaIterableDataset(selection, self.factory, shard_count=3)
                for draft in torch.utils.data.DataLoader(dataset, batch_size=None, num_workers=0):
                    for ordinal, value in zip(range(draft["start"], draft["stop"]),
                                              draft["columns"]["id"]["values"].tolist(), strict=True):
                        self.assertNotIn(ordinal, observed)
                        observed[ordinal] = value
        self.assertEqual(sorted(observed.items()), list(enumerate(self.flight.rows)))
        self.assertEqual(self.rest.opened, sum(event[0] == "DELETE" for event in self.rest.events))


    def test_confirmed_resume_after_rank_reassignment_and_real_optimizer_checkpoint(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from pangrova.integrations._checkpoint import ApplicationCheckpoint, LocalCheckpointStore
        from pangrova.integrations.torch_checkpoint import LocalTorchCheckpoint, TorchCPUState
        from pangrova.dataset import DatasetReadError
        selection = InputSelection(self.manifest, "MATERIALIZED", ("id",), self.budget, 0, 7)
        shard = selection.shard(0, 2)
        initial = ApplicationCheckpoint.begin(shard, "rank-0", epoch=7)
        with patch.dict(os.environ, self.env), TemporaryDirectory() as directory:
            model = torch.nn.Linear(1, 1)
            optimizer = torch.optim.SGD(model.parameters(), lr=0.2, momentum=0.9)
            store = LocalCheckpointStore(Path(directory) / "app.sqlite")
            local = LocalTorchCheckpoint(store, max_bytes=65536)
            store.enroll(initial)
            reader = iter(PangrovaIterableDataset(selection, self.factory, shard_count=2, epoch=7))
            draft = next(reader)
            reader.close()
            self.assertEqual(draft["previous"], initial.cursor)
            # Perform a real deterministic CPU optimizer step. Arrival alone
            # leaves the original persisted cursor unchanged.
            optimizer.zero_grad()
            model(torch.ones((2, 1))).square().mean().backward()
            optimizer.step()
            self.assertEqual(store.read(initial), initial)
            payload = TorchCPUState.capture(model, optimizer, max_bytes=65536)
            with self.assertRaises(ValueError):
                TorchCPUState.capture(model, optimizer, max_bytes=8)
            committed = local.acknowledge(initial, draft["candidate"], payload)
            expected = torch.rand(3)
            recovered = store.handoff(committed, "replacement")
            with self.assertRaisesRegex(DatasetReadError, "fenced"):
                local.acknowledge(initial, draft["candidate"], payload)
            checkpoint, restored = local.read(recovered)
            restored_model = torch.nn.Linear(1, 1)
            restored_optimizer = torch.optim.SGD(restored_model.parameters(), lr=1.0, momentum=0.9)
            restored.restore(checkpoint, restored_model, restored_optimizer, max_bytes=65536)
            self.assertTrue(torch.equal(torch.rand(3), expected))
            for actual, wanted in zip(restored_model.parameters(), model.parameters(), strict=True):
                self.assertTrue(torch.equal(actual, wanted))
            self.assertEqual(restored_optimizer.param_groups[0]["lr"], 0.2)
            self.assertTrue(torch.equal(next(iter(restored_optimizer.state.values()))["momentum_buffer"],
                                        next(iter(optimizer.state.values()))["momentum_buffer"]))
            with self.assertRaises(DatasetReadError):
                replace(restored, torch_rng=b"invalid").restore(checkpoint, restored_model,
                                                               restored_optimizer, max_bytes=65536)
            with self.assertRaises(ValueError):
                PangrovaIterableDataset(selection, self.factory, shard_count=2,
                                        epoch=8, application_checkpoints=(checkpoint,))
            with patch.dict(os.environ, {"RANK": "0", "WORLD_SIZE": "2"}):
                remaining = list(PangrovaIterableDataset(selection, self.factory, shard_count=2,
                                                         epoch=7, application_checkpoints=(checkpoint,)))
            self.assertEqual([x["start"] for x in remaining],
                             [] if checkpoint.cursor.complete else [checkpoint.cursor.next_position])
            with patch.dict(os.environ, {"RANK": "1", "WORLD_SIZE": "2"}):
                other = list(PangrovaIterableDataset(selection, self.factory, shard_count=2,
                                                     epoch=7, application_checkpoints=(checkpoint,)))
            self.assertEqual(sum(x["stop"] - x["start"] for x in other), selection.shard(1, 2).request.stop
                             - selection.shard(1, 2).request.start)


    def test_named_fault_client_mid_flight_failure_stops_without_retry_and_resumes(self):
        from pangrova.errors import ConnectionError
        selection = InputSelection(self.manifest, "MATERIALIZED", ("id",), self.budget, 0, 7)
        fault_factory = WorkerClientFactory("ecosystem_fault_worker", "fault_client")
        fault_env = {
            "PANGROVA_FAULT_ENDPOINT": self.env["PANGROVA_TORCH_TEST_URL"],
            "PANGROVA_FAULT_MODE": "mid_flight",
            "PANGROVA_FAULT_INSECURE": "1",
            "PANGROVA_FAULT_TOKEN": "fixture-token",
        }
        with patch.dict(os.environ, self.env | fault_env, clear=False):
            reader = iter(PangrovaIterableDataset(selection, fault_factory, shard_count=1))
            first = next(reader)
            self.assertEqual((first["start"], first["stop"]), (0, 2))
            self.assertEqual(first["columns"]["id"]["values"].tolist(), self.flight.rows[:2])
            with self.assertRaises(ConnectionError):
                next(reader)
            reader.close()
        self.assertEqual(self.flight.calls, 1)
        self.assertEqual(self.rest.opened, 1)
        self.assertEqual(sum(event[0] == "DELETE" for event in self.rest.events), 1)
        shard = selection.shard(0, 1)
        previous = ApplicationCheckpoint.begin(shard, "rank-0", epoch=7)
        candidate = previous.next(first["candidate"])
        with patch.dict(os.environ, self.env, clear=False):
            resumed = list(PangrovaIterableDataset(
                selection, self.factory, shard_count=1, application_checkpoints=(candidate,), epoch=7))
        self.assertEqual([(draft["start"], draft["stop"]) for draft in resumed],
                         [(2, 4), (4, 6), (6, 7)])
        self.assertEqual([value for draft in resumed
                          for value in draft["columns"]["id"]["values"].tolist()], self.flight.rows[2:])

    def test_original_committed_empty_rank_restores_real_cpu_state_without_source_progress(self):
        from hashlib import sha256
        from dataclasses import replace
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from pangrova.integrations.torch_checkpoint import TorchCPUState
        from pangrova.integrations.torch_collective import TorchCollectivePlan, TorchCollectiveStep, TorchRankReceipt
        from pangrova.dataset import DatasetReadError
        from test_torch_collective import _DurableApplicationFixture, _rank_receipt
        from pangrova.integrations import ApplicationCheckpoint

        selection = InputSelection(self.manifest, "MATERIALIZED", ("id",), self.budget, 0, 7)
        previous = ApplicationCheckpoint.begin(selection.shard(0, 1), "rank-0", epoch=7)
        plan = TorchCollectivePlan("c" * 64, "d" * 64, 7, 1, 1, ((previous,), ()))
        with TemporaryDirectory() as directory:
            # Empty rank has no input cursor, yet its own exact optimizer and
            # RNG payload remain in the original complete collective receipt.
            torch.manual_seed(781)
            model = torch.nn.Linear(2, 1)
            optimizer = torch.optim.SGD(model.parameters(), lr=0.2, momentum=0.9)
            model(torch.ones((2, 2))).square().mean().backward()
            optimizer.step()
            payload = TorchCPUState.capture(model, optimizer, max_bytes=65536)
            active_state = (b"active-model", b"active-rng")
            active = _rank_receipt(plan, 0, *active_state)
            idle = TorchRankReceipt(plan.plan_sha256, 1, sha256(payload.model_optimizer).hexdigest(),
                                    len(payload.model_optimizer), sha256(payload.torch_rng).hexdigest(),
                                    len(payload.torch_rng), ())
            step = TorchCollectiveStep(plan, (active, idle))
            authority = _DurableApplicationFixture(Path(directory) / "external.sqlite")
            authority.enroll(plan, {sha256(data).hexdigest(): data
                                    for data in (*active_state, payload.model_optimizer, payload.torch_rng)})
            from pangrova.integrations.torch_collective import commit_collective_step
            digest = commit_collective_step(step, authority)
            confirmed = authority.lookup(digest)
            self.assertEqual(confirmed.receipts[1].checkpoints, ())
            restored_model = torch.nn.Linear(2, 1)
            restored_optimizer = torch.optim.SGD(restored_model.parameters(), lr=1.0, momentum=0.9)
            payload.restore_rank(confirmed, 1, restored_model, restored_optimizer, max_bytes=65536)
            for actual, wanted in zip(restored_model.parameters(), model.parameters(), strict=True):
                self.assertTrue(torch.equal(actual, wanted))
            self.assertEqual(restored_optimizer.param_groups[0]["lr"], 0.2)
            self.assertTrue(torch.equal(next(iter(restored_optimizer.state.values()))["momentum_buffer"],
                                        next(iter(optimizer.state.values()))["momentum_buffer"]))
            self.assertEqual(bytes(torch.get_rng_state().tolist()), payload.torch_rng)
            with self.assertRaises(DatasetReadError):
                replace(payload, torch_rng=b"changed").verify_rank(confirmed, 1, max_bytes=65536)
            with self.assertRaises(DatasetReadError):
                payload.verify_rank(confirmed, 0, max_bytes=65536)
            with self.assertRaises(DatasetReadError):
                payload.verify_rank(confirmed, 1, max_bytes=1)
            with self.assertRaises(ValueError):
                payload.verify_rank(confirmed, 2, max_bytes=65536)
            wrong_size = replace(idle, model_optimizer_bytes=idle.model_optimizer_bytes + 1)
            wrong_step = TorchCollectiveStep(plan, (active, wrong_size))
            with self.assertRaises(DatasetReadError):
                payload.verify_rank(wrong_step, 1, max_bytes=65536)
            self.assertEqual(authority.lookup(digest), confirmed)

    def test_real_torchrun_ddp_exact_source_and_synchronous_optimizer(self):
        self.flight.rows = [2**53 + i + 1 for i in range(8)]
        self.rest.manifest.update(splitRowCounts={"all": 8})
        self.rest.segments = [(0, 8, 1024)]
        # Runtime workers must get credentials from their own local factory.
        # The child script is this file; fixture imports do not spawn a suite.
        env = {k: v for k, v in os.environ.items()
               if not k.startswith("PANGROVA_") and k not in {
                   "RANK", "WORLD_SIZE", "LOCAL_RANK", "LOCAL_WORLD_SIZE",
                   "MASTER_ADDR", "MASTER_PORT", "TORCHELASTIC_RUN_ID"}}
        env.update(PANGROVA_TORCH_TEST_URL=self.env["PANGROVA_TORCH_TEST_URL"],
                   GLOO_SOCKET_IFNAME="lo0" if sys.platform == "darwin" else "lo",
                   OMP_NUM_THREADS="1", MKL_NUM_THREADS="1", PYTHONNOUSERSITE="1")
        # Static single-host rendezvous explicitly stays on loopback. Dynamic
        # rendezvous may advertise a container hostname instead of loopback.
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        result = subprocess.run([sys.executable, "-B", "-m", "torch.distributed.run",
                                 "--rdzv-backend=static", "--master-addr=127.0.0.1",
                                 f"--master-port={port}", "--nproc-per-node=2",
                                 str(Path(__file__).resolve())],
                                env=env, capture_output=True, text=True, timeout=100)
        self.assertEqual(result.returncode, 0, result.stdout + "\n" + result.stderr)
        reports = [json.loads(line.removeprefix("PANGROVA_DDP_RESULT="))
                   for line in result.stdout.splitlines() if line.startswith("PANGROVA_DDP_RESULT=")]
        self.assertEqual(len(reports), 1, result.stdout)
        report = reports[0]
        self.assertEqual(report["steps_per_rank"], [2, 2])
        self.assertEqual(report["ids"], [self.flight.rows[0:2] + self.flight.rows[4:6],
                                         self.flight.rows[2:4] + self.flight.rows[6:8]])
        self.assertEqual(report["source_versions"], self.rest.manifest["sourceVersions"])
        self.assertTrue(report["model_and_momentum_match_reference"])
        self.assertEqual(4, self.flight.calls)
        opened = sorted((event[2]["start"], event[2]["stop"]) for event in self.rest.events
                        if event[:2] == ("POST", "/v1/training-datasets/open-range"))
        self.assertEqual(opened, [(0, 2), (2, 4), (4, 6), (6, 8)])
        self.assertEqual(4, sum(event[0] == "DELETE" for event in self.rest.events))
        self.assertTrue(self.rest.authorizations)
        self.assertTrue(all(value == "Bearer fixture-token" for _, value in self.rest.authorizations))


class TorchDistributedFixtureContractTest(unittest.TestCase):
    def test_fixed_independent_shard_oracle_refuses_padding_and_float_ids(self):
        from test_integration_contract import IntegrationContractTest
        acceptance = Path(__file__).resolve().parents[1] / "acceptance"
        sys.path.insert(0, str(acceptance))
        try:
            from torch_distributed_runtime import validate_fixture, rank_shards
        finally:
            sys.path.remove(str(acceptance))
        fixture = IntegrationContractTest()
        fixture.setUp()
        selection = replace(fixture.select(), stop=8)
        factory = WorkerClientFactory(__name__, "fixture_client")
        expected = tuple((1 << 53) + i + 1 for i in range(8))
        self.assertEqual(validate_fixture(selection, factory, expected, "id", 1 << 53, 4, 2), expected)
        self.assertEqual([item[3] for item in rank_shards(selection, expected, 4, 2, 1)],
                         [expected[2:4], expected[6:8]])
        for wrong in (expected[:-1], expected[:-1] + expected[:1], tuple(map(float, expected))):
            with self.assertRaises(ValueError):
                validate_fixture(selection, factory, wrong, "id", 1 << 53, 4, 2)
        for shards, world in ((3, 2), (4, 3), (8, 4), (1, 2)):
            with self.assertRaises(ValueError):
                validate_fixture(selection, factory, expected, "id", 1 << 53, shards, world)


class TorchCrossFrameworkParityTest(unittest.TestCase):
    def _frozen_tls_fixture(self, flight_class=FixtureFlight):
        from pathlib import Path
        import test_dataset_client

        # Same original FixtureRest identity, source versions, ordered range,
        # independent BIGINT values and two logical shards as the installed
        # Ray Data and Daft Ray-runner qualification tests.
        tls = Path(test_dataset_client.__file__).resolve().parents[3] / (
            "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls")
        cert, key = tls / "localhost-cert.pem", tls / "localhost-key.pem"
        expected = [(1 << 53) + 1 + i for i in range(7)]
        flight = flight_class((cert.read_bytes(), key.read_bytes()))
        flight.rows = expected
        thread = Thread(target=flight.serve)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(flight.shutdown)
        rest = FixtureRest(flight, tls=(str(cert), str(key)))
        self.addCleanup(rest.close)
        rest.manifest.update(columns=["id"], splitRowCounts={"all": 7}, sourceVersions=[
            {"sourceId": "lake.raw.events", "format": "PAIMON", "snapshot": "8"},
            {"sourceId": "media.raw.frames", "format": "LANCE", "snapshot": "7"},
        ])
        rest.segments = [(0, 4, 48 << 20), (4, 7, 48 << 20)]
        with rest.client("framework-token") as client:
            manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        selection = InputSelection(manifest, "MATERIALIZED", ("id",),
                                   ReadBudget(7, 1024 * 1024, 8, 2, 30), 1, 7)
        factory = WorkerClientFactory("ecosystem_tls_worker", "connect")
        environment = {
            "PANGROVA_ECOSYSTEM_TEST_ENDPOINT": f"https://localhost:{rest.http.server_port}",
            "PANGROVA_ECOSYSTEM_TEST_CERT": str(cert),
            "WORLD_SIZE": "2",
        }
        return flight, rest, expected, selection, factory, environment

    def test_cpu_torch_same_frozen_bigint_tls_range_as_ray_and_daft(self):
        from collections import Counter
        flight, rest, expected, selection, factory, environment = self._frozen_tls_fixture()
        acceptance = Path(__file__).resolve().parents[1] / "acceptance"
        sys.path.insert(0, str(acceptance))
        try:
            from torch_distributed_runtime import local_rank_batches, rank_shards
        finally:
            sys.path.remove(str(acceptance))
        observed = {}
        for rank in (1, 0):
            with patch.dict(os.environ, environment | {"RANK": str(rank)}):
                batches = local_rank_batches(selection, factory, tuple(expected[1:]), "id", 2, 2, rank)
                for detail, values in zip(rank_shards(selection, tuple(expected[1:]), 2, 2, rank),
                                          batches, strict=True):
                    for ordinal, value in zip(range(detail[1], detail[2]), values, strict=True):
                        self.assertNotIn(ordinal, observed)
                        observed[ordinal] = value
        self.assertEqual(sorted(observed.items()), [(i, expected[i]) for i in range(1, 7)])
        schema = pa.schema([pa.field("id", pa.int64(), nullable=True)])
        observed_table = pa.Table.from_arrays(
            [pa.array([observed[i] for i in range(1, 7)], type=pa.int64())], schema=schema)
        expected_table = pa.Table.from_arrays(
            [pa.array(list(expected[1:]), type=pa.int64())], schema=schema)
        self.assertEqual(canonical_ipc_digest(observed_table, order_by="id", unique_key="id"),
                         canonical_ipc_digest(expected_table, order_by="id", unique_key="id"))
        intervals = Counter((event[2]["start"], event[2]["stop"]) for event in rest.events
                            if event[0] == "POST" and event[1] == "/v1/training-datasets/open-range")
        self.assertEqual(intervals, Counter({(1, 4): 1, (4, 7): 1}))
        self.assertEqual(rest.opened, 2)
        self.assertEqual(rest.opened, sum(event[0] == "DELETE" and
                         event[1].startswith("/v1/training-datasets/reads/") for event in rest.events))


    def test_equal_logical_shards_may_have_unequal_streaming_dataloader_yield_counts(self):
        from collections import Counter
        import pyarrow.flight as arrow_flight

        class DifferentlyFramedFlight(FixtureFlight):
            def do_get(self, context, ticket):
                self.calls += 1
                prefix, start, stop = ticket.ticket.decode().split(":")
                if prefix != "fixture-range-ticket":
                    raise ValueError("Unexpected original fixture ticket")
                start, stop = int(start), int(stop)
                schema = pa.schema([("id", pa.int64())])
                if (start, stop) == (1, 4):
                    frames = ((start, stop),)
                elif (start, stop) == (4, 7):
                    frames = ((start, start + 1), (start + 1, stop))
                else:
                    raise ValueError("Unexpected logical shard range")
                # GeneratorStream preserves the deliberately distinct transport
                # boundaries without changing a single original sample.
                return arrow_flight.GeneratorStream(schema, (
                    pa.record_batch([pa.array(self.rows[a:b], pa.int64())], schema=schema)
                    for a, b in frames))

        flight, rest, expected, selection, factory, environment = self._frozen_tls_fixture(DifferentlyFramedFlight)
        observed = {}
        counts, frame_ranges = [], []
        for rank in (0, 1):
            shard = selection.shard(rank, 2)
            self.assertEqual(shard.request.stop - shard.request.start, 3)
            with patch.dict(os.environ, environment | {"RANK": str(rank)}):
                loader = torch.utils.data.DataLoader(
                    PangrovaIterableDataset(selection, factory, shard_count=2),
                    batch_size=None, num_workers=0)
                frames = []
                cursor = shard.request.start
                for draft in loader:
                    self.assertEqual(draft["shard_id"], shard.shard_id)
                    self.assertEqual(draft["start"], cursor)
                    self.assertEqual(draft["previous"].next_position, draft["start"])
                    self.assertEqual(draft["candidate"].next_position, draft["stop"])
                    values = draft["columns"]["id"]["values"]
                    self.assertEqual(values.dtype, torch.int64)
                    self.assertTrue(draft["columns"]["id"]["valid"].all())
                    frames.append((draft["start"], draft["stop"]))
                    for ordinal, value in zip(range(draft["start"], draft["stop"]),
                                              values.tolist(), strict=True):
                        self.assertNotIn(ordinal, observed)
                        observed[ordinal] = value
                    cursor = draft["stop"]
                self.assertEqual(cursor, shard.request.stop)
                counts.append(len(frames))
                frame_ranges.append(frames)
        self.assertEqual(counts, [1, 2])
        self.assertEqual(frame_ranges, [[(1, 4)], [(4, 5), (5, 7)]])
        self.assertEqual(sorted(observed.items()), [(i, expected[i]) for i in range(1, 7)])
        schema = pa.schema([pa.field("id", pa.int64(), nullable=True)])
        observed_table = pa.Table.from_arrays(
            [pa.array([observed[i] for i in range(1, 7)], type=pa.int64())], schema=schema)
        expected_table = pa.Table.from_arrays(
            [pa.array(list(expected[1:]), type=pa.int64())], schema=schema)
        # Unequal streaming batch boundaries must not change the canonical oracle digest.
        self.assertEqual(canonical_ipc_digest(observed_table, order_by="id", unique_key="id"),
                         canonical_ipc_digest(expected_table, order_by="id", unique_key="id"))
        intervals = Counter((event[2]["start"], event[2]["stop"]) for event in rest.events
                            if event[0] == "POST" and event[1] == "/v1/training-datasets/open-range")
        self.assertEqual(intervals, Counter({(1, 4): 1, (4, 7): 1}))
        self.assertEqual(flight.calls, 2)
        self.assertEqual(rest.opened, 2)
        self.assertEqual(rest.opened, sum(event[0] == "DELETE" and
                         event[1].startswith("/v1/training-datasets/reads/") for event in rest.events))
        self.assertTrue(rest.authorizations)
        self.assertTrue(all(token == "Bearer framework-token" for _, token in rest.authorizations))


class TorchTypedTlsParityTest(unittest.TestCase):
    def test_original_variable_tensor_tls_null_empty_and_special_float_values(self):
        import test_dataset_client
        from ecosystem_typed_fixture import configure_variable_snapshot
        tls = Path(test_dataset_client.__file__).resolve().parents[3] / (
            "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls")
        cert, key = tls / "localhost-cert.pem", tls / "localhost-key.pem"
        flight = FixtureFlight((cert.read_bytes(), key.read_bytes()))
        thread = Thread(target=flight.serve)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(flight.shutdown)
        rest = FixtureRest(flight, tls=(str(cert), str(key)))
        self.addCleanup(rest.close)
        factory = WorkerClientFactory("ecosystem_tls_worker", "connect")
        environment = {"PANGROVA_ECOSYSTEM_TEST_ENDPOINT": f"https://localhost:{rest.http.server_port}",
                       "PANGROVA_ECOSYSTEM_TEST_CERT": str(cert), "RANK": "0", "WORLD_SIZE": "1"}
        for dtype in ("int16", "float32"):
            with self.subTest(dtype=dtype), patch.dict(os.environ, environment):
                selection, _, _ = configure_variable_snapshot(flight, rest, dtype)
                [draft] = list(PangrovaIterableDataset(selection, factory, columns=("tensor",)))
                self.assertIsNone(draft["start"])
                self.assertIsNone(draft["stop"])
                tensor = draft["columns"]["tensor"]
                self.assertEqual((tensor["axes"], tensor["unit"], tensor["dtype"]),
                                 (("height", "width"), "mm", dtype))
                self.assertEqual(tensor["valid"].tolist(), [True, False, True])
                first, missing, empty = tensor["values"]
                self.assertIsNone(missing)
                self.assertEqual(tuple(empty.shape), (0, 3))
                if dtype == "int16":
                    self.assertEqual(first.dtype, torch.int16)
                    self.assertEqual(first.tolist(), [[12, -5]])
                else:
                    self.assertEqual(first.dtype, torch.float32)
                    self.assertEqual(tuple(first.shape), (1, 3))
                    self.assertTrue(torch.isnan(first[0, 0]).item())
                    self.assertTrue(torch.signbit(first[0, 1]).item())
                    self.assertTrue(torch.isposinf(first[0, 2]).item())
                    self.assertEqual([v & 0xffffffff for v in first.view(torch.int32).flatten().tolist()],
                                     [0x7FC00021, 0x80000000, 0x7F800000])
                from pangrova.dataset import DatasetReadError
                before = rest.opened
                rest.manifest["variableTensorColumns"][0]["byteOrder"] = "little"
                with self.assertRaisesRegex(DatasetReadError, "exact original publication"):
                    list(PangrovaIterableDataset(selection, factory, columns=("tensor",)))
                self.assertEqual(rest.opened, before)
        closed = sum(event[0] == "DELETE" and event[1].startswith("/v1/training-datasets/reads/")
                     for event in rest.events)
        self.assertEqual(rest.opened, 2)
        self.assertEqual(closed, rest.opened)


class TorchPhysicalFlightTest(unittest.TestCase):
    def test_physical_verified_draft_keeps_the_original_cursor_uncommitted(self):
        from test_dataset_locator import _Flight, _batch, INITIAL, SCHEMA, WIRE
        from pangrova.integrations._reader import discover_physical_shards
        server = _Flight([_batch([7])], WIRE)
        worker = Thread(target=server.serve)
        worker.start()
        self.addCleanup(worker.join)
        self.addCleanup(server.shutdown)
        rest = FixtureRest(server)
        self.addCleanup(rest.close)
        rest.manifest.update(readStrategy="SNAPSHOT", readCapability="SNAPSHOT_SQL",
                             schemaSha256="c" * 64, columns=["body"], epoch=None, generation=None, jobId=None,
                             physicalRead={"contractVersion": "source-occurrence-locator-v1",
                                           "planSha256": INITIAL.plan_sha256, "maxPageRows": 2})
        rest.manifest.pop("splitRowCounts")
        rest.manifest.pop("orderVersion")
        with rest.client() as client:
            manifest = get_snapshot_dataset_manifest(client, "lake", "training", "samples", 7)
        selection = InputSelection(manifest, "PHYSICAL", manifest.columns, ReadBudget(2, 4096, 1, 1, 5))
        factory = WorkerClientFactory(__name__, "fixture_client")
        rest.physical_member_pages = [{"manifestSha256": manifest.manifest_sha256,
                                       "planSha256": INITIAL.plan_sha256,
                                       "checkpointTokens": [INITIAL.to_token()], "nextMemberId": None}]
        endpoint = {"host": "127.0.0.1", "port": server.port, "ticket": "admitted", "protocol": "grpc"}
        rest.range_endpoints["fixture-read-1"] = endpoint
        rest.physical_pages = [{"read": {
            "manifestSha256": manifest.manifest_sha256, "readId": "fixture-read-1",
            "admissionDeadlineEpochMs": rest.read_expiry, "resultEndpoint": endpoint},
            "scope": {"catalog": manifest.catalog, "schema": manifest.schema, "name": manifest.name,
                      "version": manifest.version, "schemaSha256": manifest.schema_sha256,
                      "columns": list(manifest.columns), "checkpointToken": INITIAL.to_token(), "maxRows": 2}}]
        with patch.dict(os.environ, {"PANGROVA_TORCH_TEST_URL": f"http://127.0.0.1:{rest.http.server_port}",
                                    "RANK": "0", "WORLD_SIZE": "1"}):
            [(cursor, shards)] = list(discover_physical_shards(factory, selection))
            self.assertIsNone(cursor)
            dataset = PangrovaIterableDataset(selection, factory, physical_shards=shards,
                                               physical_schema=SCHEMA, media_columns=("body",))
            [draft] = list(dataset)
            self.assertEqual(draft["previous"], INITIAL)
            self.assertEqual(draft["candidate"].confirmed_position, 7)
            self.assertEqual(draft["batches"][0]["body"]["values"], ("row-7",))
            self.assertEqual(shards[0].start.confirmed_position, -1)
            self.assertEqual(rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-1"))

def _ddp_fixture_worker():
    """Real CPU process group and installed or source SDK; never a fallback."""
    from datetime import timedelta
    torch.set_num_threads(1)
    torch.distributed.init_process_group("gloo", timeout=timedelta(seconds=40))
    try:
        rank = torch.distributed.get_rank()
        world = torch.distributed.get_world_size()
        assert world == 2
        factory = WorkerClientFactory("test_torch_integration", "fixture_client")
        with factory() as client:
            manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        selection = InputSelection(manifest, "MATERIALIZED", ("id",), ReadBudget(8, 4096, 4, 2, 30), 0, 8)
        expected = tuple((1 << 53) + i + 1 for i in range(8))
        acceptance = Path(__file__).resolve().parents[1] / "acceptance"
        sys.path.insert(0, str(acceptance))
        from torch_distributed_runtime import qualify
        report = qualify(selection, factory, expected, "id", 1 << 53,
                         logical_shards=4, minimum_observed_hosts=1, device="cpu")
        if report is not None:
            print("PANGROVA_DDP_RESULT=" + json.dumps(report), flush=True)
    finally:
        torch.distributed.destroy_process_group()


if __name__ == "__main__":
    _ddp_fixture_worker()
