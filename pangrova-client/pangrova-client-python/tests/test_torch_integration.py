"""Actual PyTorch CPU + Arrow fixture tests; no deployed Pangrova/GPU claim."""
from dataclasses import replace
from threading import Thread
import os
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
from pangrova.integrations._input import InputSelection, ReadBudget, WorkerClientFactory
from pangrova.integrations.torch import PangrovaIterableDataset, convert_arrow_batch, numeric_tensors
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
