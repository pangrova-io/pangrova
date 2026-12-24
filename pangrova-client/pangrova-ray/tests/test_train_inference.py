"""Actual installed CPU Ray Train and map_batches on original TLS Flight fixture."""
from hashlib import sha256
import json
from pathlib import Path
from types import SimpleNamespace
from tempfile import TemporaryDirectory
from threading import Thread
import unittest

import pyarrow as pa
import pyarrow.flight as flight
import ray
from pangrova.dataset_client import get_materialized_dataset_manifest
from pangrova.integrations import InputSelection, ReadBudget, WorkerClientFactory
from pangrova_ray import RayReadPlan
from ray_train_inference import oracle_model, run, verify_terminal_receipt
from test_tls_source import FixtureFlight, FixtureRest, _fixture_dir


class NumericFlight(FixtureFlight):
    """Synthetic authorized protocol fixture; no model or storage deployment."""
    def do_get(self, context, ticket):
        self.calls += 1
        prefix, start, stop = ticket.ticket.decode().split(":")
        if prefix != "fixture-range-ticket":
            raise ValueError("Unexpected exact source ticket")
        values = list(range(int(start), int(stop)))
        # Produce the original exact Float32 Arrow representation independently.
        features = [(i - 4) * 0.5 for i in values]
        labels = [(i - 4) * 1.5 - 1.0 for i in values]
        return flight.RecordBatchStream(pa.table({"feature": pa.array(features, type=pa.float32()),
                                                  "label": pa.array(labels, type=pa.float32())}))


class RayTrainRealTest(unittest.TestCase):
    def test_two_real_cpu_ranks_and_exact_original_source_values(self):
        tls = _fixture_dir() / "tls"
        cert, key = tls / "localhost-cert.pem", tls / "localhost-key.pem"
        source = NumericFlight((cert.read_bytes(), key.read_bytes()))
        thread = Thread(target=source.serve)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(source.shutdown)
        rest = FixtureRest(source, tls=(str(cert), str(key)))
        self.addCleanup(rest.close)
        rest.manifest.update(columns=["feature", "label"], splitRowCounts={"all": 8},
                             sourceVersions=[{"sourceId": "lake.raw.samples", "format": "ICEBERG", "snapshot": "1"}])
        rest.segments = [(0, 4, 4096), (4, 8, 4096)]
        # Fixture starts before the hosted framework starts its worker actors.
        # Keep the original bounded 30s reads and never exceed retention.
        rest.read_expiry = rest.retention
        with rest.client("framework-token") as client:
            manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        schema = pa.schema([("feature", pa.float32()), ("label", pa.float32())])
        selection = InputSelection(manifest, "MATERIALIZED", tuple(schema.names),
                                   ReadBudget(8, 1024 * 1024, 8, 2, 30), 0, 8)
        plan = RayReadPlan(selection, WorkerClientFactory("ecosystem_tls_worker", "connect"), schema, 2, 1024)
        # Independent fixture oracle, explicit constants rather than a dataset read.
        expected = pa.Table.from_arrays([
            pa.array([-2, -1.5, -1, -0.5, 0, 0.5, 1, 1.5], type=pa.float32()),
            pa.array([-7, -5.5, -4, -2.5, -1, 0.5, 2, 3.5], type=pa.float32()),
            pa.array(range(8), type=pa.int64()),
        ], schema=plan.output_schema)
        with self.assertRaises(ValueError):
            run(plan, expected.slice(0, 7), gpu=False)
        self.assertEqual(rest.opened, 0)
        with TemporaryDirectory() as directory:
            try:
                ray.init(num_cpus=4, include_dashboard=False, log_to_driver=False,
                         runtime_env={"env_vars": {
                             "PYTHONPATH": str(Path(__file__).resolve().parent),
                             "PANGROVA_ECOSYSTEM_TEST_ENDPOINT": f"https://localhost:{rest.http.server_port}",
                             "PANGROVA_ECOSYSTEM_TEST_CERT": str(cert),
                             "OMP_NUM_THREADS": "1",
                         }})
                wrong_feature = expected.set_column(0, "feature", pa.array([99, -1.5, -1, -0.5, 0, 0.5, 1, 1.5],
                                                                           type=pa.float32()))
                with self.assertRaisesRegex(ValueError, "predictions differ"):
                    run(plan, wrong_feature, gpu=False, storage_path=directory)
                run(plan, expected, gpu=False, storage_path=directory)
            finally:
                ray.shutdown()
        self.assertGreaterEqual(rest.opened, 6)
        closed = sum(1 for event in rest.events if event[0] == "DELETE"
                     and event[1].startswith("/v1/training-datasets/reads/"))
        self.assertEqual(rest.opened, closed)
        self.assertGreaterEqual(source.calls, 6)

    def test_terminal_receipt_bytes_and_wrong_model_fail_closed(self):
        import torch
        from ray.train import Checkpoint
        features = [-2, -1.5, -1, -0.5, 0, 0.5, 1, 1.5]
        labels = [-7, -5.5, -4, -2.5, -1, 0.5, 2, 3.5]
        values = list(zip(range(8), features, labels))
        ids = [list(range(4)), list(range(4, 8))]
        model = oracle_model({i: (x, y) for i, x, y in values}, ids, 2)
        optimizer = torch.optim.SGD(model.parameters(), lr=0.001)
        with TemporaryDirectory() as directory:
            root = Path(directory)
            state_path = root / "model_state.pt"
            receipt_path = root / "rank_receipt.json"
            torch.save({"model": model.state_dict(), "optimizer": optimizer.state_dict()}, state_path)
            original_state = state_path.read_bytes()
            original_receipt = json.dumps({"rank_ids": ids}, separators=(",", ":")).encode()
            receipt_path.write_bytes(original_receipt)
            metrics = {"observed_rows": 8, "optimizer_steps_per_rank": 2, "model_matches_oracle": True,
                       "model_state_sha256": sha256(original_state).hexdigest(),
                       "rank_receipt_sha256": sha256(original_receipt).hexdigest()}
            # Private local fixture using the real official Checkpoint API.
            # The separate two-rank test checks the actual Trainer Result.
            result = SimpleNamespace(metrics=metrics, error=None, checkpoint=Checkpoint.from_directory(directory))
            verify_terminal_receipt(result, values, 0, 8, 2)
            state_path.write_bytes(original_state[:-1] + bytes([original_state[-1] ^ 1]))
            with self.assertRaisesRegex(ValueError, "checkpoint differs"):
                verify_terminal_receipt(result, values, 0, 8, 2)
            state_path.write_bytes(original_state)
            wrong = json.dumps({"rank_ids": [ids[0], ids[0]]}, separators=(",", ":")).encode()
            receipt_path.write_bytes(wrong)
            metrics["rank_receipt_sha256"] = sha256(wrong).hexdigest()
            with self.assertRaisesRegex(ValueError, "rank receipt differs"):
                verify_terminal_receipt(result, values, 0, 8, 2)
            receipt_path.write_bytes(original_receipt)
            metrics["rank_receipt_sha256"] = sha256(original_receipt).hexdigest()
            wrong_state = model.state_dict()
            wrong_state["weight"] = wrong_state["weight"] + 1
            torch.save({"model": wrong_state, "optimizer": optimizer.state_dict()}, state_path)
            metrics["model_state_sha256"] = sha256(state_path.read_bytes()).hexdigest()
            with self.assertRaisesRegex(ValueError, "model/optimizer differs"):
                verify_terminal_receipt(result, values, 0, 8, 2)
