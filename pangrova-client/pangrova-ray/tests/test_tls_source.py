"""Moved original TLS REST/Flight regressions, not live-server acceptance.

The installed wheel CI copies only the original core test fixture and public
test certificates, not the SDK source; discover the two Ray methods here.
"""
import importlib.util
import os
from pathlib import Path
import sys
from threading import Thread
from unittest.mock import patch
import unittest

from pangrova.dataset_client import get_materialized_dataset_manifest

for _oracle_path in (Path(__file__).resolve().parent,
                     Path(__file__).resolve().parents[2] / "pangrova-client-python" / "tests"):
    if (_oracle_path / "ecosystem_arrow_oracle.py").is_file():
        sys.path.insert(0, str(_oracle_path))
        break
from ecosystem_arrow_oracle import canonical_ipc_digest


def _fixture_dir():
    value = os.environ.get("PANGROVA_RAY_TLS_FIXTURE_DIR")
    if not value:
        raise RuntimeError("Required Ray TLS fixture directory was not provisioned")
    path = Path(value).resolve()
    # In installed mode the fixture must be outside Git checkout.
    return path


def _load_fixture():
    spec = importlib.util.spec_from_file_location(
        "_pangrova_ray_tls_protocol_fixture", _fixture_dir() / "test_dataset_client.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.FixtureFlight, module.FixtureRest


FixtureFlight, FixtureRest = _load_fixture()


def _ray_fixture_connect():
    """Importable named test-only factory; the TLS fixture supplies its Client."""
    raise AssertionError("Ray fixture factory must be bound by the current test")


class RayTlsSourceTest(unittest.TestCase):
    def setUp(self):
        tls = _fixture_dir() / "tls"
        cert, key = tls / "localhost-cert.pem", tls / "localhost-key.pem"
        self.flight = FixtureFlight((cert.read_bytes(), key.read_bytes()))
        self.flight.rows = [(1 << 53) + 1 + offset for offset in range(7)]
        thread = Thread(target=self.flight.serve)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(self.flight.shutdown)
        self.rest = FixtureRest(self.flight, tls=(str(cert), str(key)))
        self.addCleanup(self.rest.close)
        self.rest.manifest.update(columns=["id"], splitRowCounts={"all": 7},
                                  sourceVersions=[
                                      {"sourceId": "lake.raw.events", "format": "PAIMON", "snapshot": "8"},
                                      {"sourceId": "media.raw.frames", "format": "LANCE", "snapshot": "7"},
                                  ])
        self.rest.segments = [(0, 4, 48 << 20), (4, 7, 48 << 20)]
        with self.rest.client("framework-token") as client:
            self.manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)

    def exact_reads_closed(self):
        opened = self.rest.opened
        closed = sum(1 for event in self.rest.events if event[0] == "DELETE"
                     and event[1].startswith("/v1/training-datasets/reads/"))
        self.assertEqual(closed, opened)
        self.assertGreater(opened, 0)

    def test_ray_read_task_ranges_preserve_global_positions_and_replay(self):
        import pyarrow as pa
        from pangrova.integrations._input import InputSelection, ReadBudget, WorkerClientFactory
        from pangrova_ray import ORDINAL, RayReadPlan
        from pangrova_ray.source import _blocks, _task

        selected = InputSelection(self.manifest, "MATERIALIZED", ("id",),
                                  ReadBudget(7, 1024 * 1024, 8, 2, 15), 1, 7)
        schema = pa.schema([("id", pa.int64())])
        factory = WorkerClientFactory(__name__, "_ray_fixture_connect")
        plan = RayReadPlan(selected, factory, schema, 2, 1024)
        parts = plan.shards
        self.assertEqual([(p.request.start, p.request.stop) for p in parts], [(1, 4), (4, 7)])
        self.assertEqual(len(RayReadPlan(selected, factory, schema, 20, 1024).shards), 6)
        with patch(__name__ + "._ray_fixture_connect", side_effect=lambda: self.rest.client("framework-token")):
            for part in (*reversed(parts), parts[0]):
                rows = []
                blocks = []
                for block in _blocks(_task(plan, part)):
                    self.assertEqual(block.column_names, ["id", ORDINAL])
                    rows.extend(zip(block["id"].to_pylist(), block[ORDINAL].to_pylist()))
                    blocks.append(block)
                self.assertEqual(rows, [(self.flight.rows[i], i) for i in range(part.request.start, part.request.stop)])
                observed_table = pa.concat_tables(blocks)
                expected_table = pa.Table.from_arrays([
                    pa.array([self.flight.rows[i] for i in range(part.request.start, part.request.stop)],
                             type=pa.int64()),
                    pa.array(range(part.request.start, part.request.stop), type=pa.int64()),
                ], schema=plan.output_schema)
                self.assertEqual(
                    canonical_ipc_digest(observed_table, order_by=ORDINAL, unique_key=ORDINAL),
                    canonical_ipc_digest(expected_table, order_by=ORDINAL, unique_key=ORDINAL))
        self.exact_reads_closed()

    def test_ray_blocks_enforce_task_and_buffer_limits_before_returning_rows(self):
        import pyarrow as pa
        from pangrova.dataset import DatasetReadError
        from pangrova.integrations._input import InputSelection, ReadBudget, WorkerClientFactory
        from pangrova_ray import RayReadPlan
        from pangrova_ray.source import _blocks, _task

        selected = InputSelection(self.manifest, "MATERIALIZED", ("id",),
                                  ReadBudget(7, 1024 * 1024, 8, 2, 15), 0, 7)
        schema = pa.schema([("id", pa.int64())])
        factory = WorkerClientFactory(__name__, "_ray_fixture_connect")
        for count in (0, -1, 4097, True):
            with self.assertRaises(ValueError):
                RayReadPlan(selected, factory, schema, count, 1024)
        with self.assertRaises(ValueError):
            ReadBudget(7, 1024, 8, 2, float("nan"))
        with self.assertRaises(ValueError):
            RayReadPlan(selected, factory, schema, 1, 0)
        plan = RayReadPlan(selected, factory, schema, 1, 8)
        with patch(__name__ + "._ray_fixture_connect", side_effect=lambda: self.rest.client("framework-token")):
            with self.assertRaisesRegex(DatasetReadError, "byte budget"):
                next(_blocks(_task(plan, plan.shards[0])))
        self.exact_reads_closed()



    def test_installed_ray_local_workers_read_original_tls_rows(self):
        import pyarrow as pa
        import ray
        from pangrova.integrations import InputSelection, ReadBudget, WorkerClientFactory
        from pangrova_ray import ORDINAL, RayReadPlan, read_dataset

        selection = InputSelection(self.manifest, "MATERIALIZED", ("id",),
                                   ReadBudget(7, 1024 * 1024, 8, 2, 30), 1, 7)
        plan = RayReadPlan(selection, WorkerClientFactory("ecosystem_tls_worker", "connect"),
                           pa.schema([("id", pa.int64())]), 2, 1024)
        # The actual local Ray processes obtain fixture endpoint/certificate
        # from their runtime environment. Only the named factory enters tasks.
        test_dir = str(Path(__file__).resolve().parent)
        cert = str(_fixture_dir() / "tls/localhost-cert.pem")
        try:
            ray.init(num_cpus=2, include_dashboard=False, log_to_driver=False,
                     runtime_env={"env_vars": {
                         "PYTHONPATH": test_dir,
                         "PANGROVA_ECOSYSTEM_TEST_ENDPOINT": f"https://localhost:{self.rest.http.server_port}",
                         "PANGROVA_ECOSYSTEM_TEST_CERT": cert,
                     }})
            # A real remote execution observes an overlong original Flight
            # stream. No successful application result or ACK is emitted.
            failed_plan = RayReadPlan(selection, plan.client_factory, plan.schema, 1, 1024)
            self.flight.extra_rows = [0]
            try:
                with self.assertRaisesRegex(Exception, "exact requested range|extra rows after the requested range"):
                    read_dataset(failed_plan, concurrency=1).take_all()
            finally:
                self.flight.extra_rows = []
            # Explicit application rebuild of the same exact logical plan;
            # no invented cursor, retry success or committed partial output.
            reopened = read_dataset(failed_plan, concurrency=1).take_all()
            self.assertEqual(sorted((item[ORDINAL], item["id"]) for item in reopened),
                             [(i, self.flight.rows[i]) for i in range(1, 7)])
            result = read_dataset(plan, concurrency=2).take_all()
            observed = sorted((item[ORDINAL], item["id"]) for item in result)
            self.assertEqual(observed, [(i, self.flight.rows[i]) for i in range(1, 7)])
            expected_table = pa.Table.from_arrays([
                pa.array([self.flight.rows[i] for i in range(1, 7)], type=pa.int64()),
                pa.array(range(1, 7), type=pa.int64()),
            ], schema=plan.output_schema)
            observed_table = pa.Table.from_arrays([
                pa.array([value for _, value in observed], type=pa.int64()),
                pa.array([ordinal for ordinal, _ in observed], type=pa.int64()),
            ], schema=plan.output_schema)
            self.assertEqual(
                canonical_ipc_digest(observed_table, order_by=ORDINAL, unique_key=ORDINAL),
                canonical_ipc_digest(expected_table, order_by=ORDINAL, unique_key=ORDINAL))
        finally:
            ray.shutdown()
        self.exact_reads_closed()

    def test_original_variable_tensor_snapshot_exact_arrow_without_ordinals(self):
        import pyarrow as pa
        import ray
        from ecosystem_typed_fixture import configure_variable_snapshot
        from pangrova.integrations import WorkerClientFactory
        from pangrova_ray import RayReadPlan, read_dataset
        test_dir = str(Path(__file__).resolve().parent)
        cert = str(_fixture_dir() / "tls/localhost-cert.pem")
        try:
            ray.init(num_cpus=2, include_dashboard=False, log_to_driver=False,
                     runtime_env={"env_vars": {
                         "PYTHONPATH": test_dir,
                         "PANGROVA_ECOSYSTEM_TEST_ENDPOINT": f"https://localhost:{self.rest.http.server_port}",
                         "PANGROVA_ECOSYSTEM_TEST_CERT": cert,
                     }})
            for dtype in ("int16", "float32"):
                with self.subTest(dtype=dtype):
                    selection, schema, expected = configure_variable_snapshot(self.flight, self.rest, dtype)
                    plan = RayReadPlan(selection, WorkerClientFactory("ecosystem_tls_worker", "connect"),
                                       schema, 1, 1024)
                    batches = list(read_dataset(plan, concurrency=1).iter_batches(batch_format="pyarrow"))
                    actual = pa.concat_tables(batches)
                    self.assertTrue(actual.schema.equals(schema, check_metadata=True))
                    self.assertTrue(actual.equals(expected, check_metadata=True))
                    self.assertEqual(canonical_ipc_digest(actual), canonical_ipc_digest(expected))
                    # Revalidate original logical metadata before opening any
                    # new read; transport-level byte equality is insufficient.
                    from pangrova.dataset import DatasetReadError
                    from pangrova_ray.source import _blocks, _task
                    before = self.rest.opened
                    self.rest.manifest["variableTensorColumns"][0]["byteOrder"] = "little"
                    local = RayReadPlan(selection, WorkerClientFactory(__name__, "_ray_fixture_connect"),
                                        schema, 1, 1024)
                    with patch(__name__ + "._ray_fixture_connect",
                               side_effect=lambda: self.rest.client("framework-token")):
                        with self.assertRaisesRegex(DatasetReadError, "exact original publication"):
                            list(_blocks(_task(local, local.shards[0])))
                    self.assertEqual(self.rest.opened, before)
        finally:
            ray.shutdown()
        self.exact_reads_closed()

    def test_actual_ray_prediction_artifact_to_original_bounded_driver_file_stage(self):
        import struct
        from tempfile import TemporaryDirectory
        import pyarrow as pa
        import pyarrow.compute as pc
        import ray
        from ecosystem_file_driver_fixture import submit_exact_bounded_framework_payload
        from pangrova.integrations import ApplicationCheckpoint, InputSelection, ReadBudget, WorkerClientFactory
        from pangrova_ray import ORDINAL, RayReadPlan, read_dataset

        selection = InputSelection(self.manifest, "MATERIALIZED", ("id",),
                                   ReadBudget(3, 1024 * 1024, 4, 1, 30), 1, 4)
        plan = RayReadPlan(selection, WorkerClientFactory("ecosystem_tls_worker", "connect"),
                           pa.schema([("id", pa.int64())]), 1, 1024)
        request = plan.shards[0].request
        previous = ApplicationCheckpoint.begin(plan.shards[0], "actual-ray-driver")
        candidate = previous.next(previous.cursor.advance(request.start, request.stop))

        driver_pid = os.getpid()

        def predict(batch):
            if os.getpid() == driver_pid:
                raise RuntimeError("Prediction must run in the actual Ray worker")
            values = pc.subtract(batch["id"], pa.scalar(1 << 53, type=pa.int64()))
            return pa.table({ORDINAL: batch[ORDINAL], "id": batch["id"],
                             "prediction": pc.add(pc.multiply(values, 3), 7)})

        cert = str(_fixture_dir() / "tls/localhost-cert.pem")
        try:
            ray.init(num_cpus=2, include_dashboard=False, log_to_driver=False,
                     runtime_env={"env_vars": {
                         "PYTHONPATH": str(Path(__file__).resolve().parent),
                         "PANGROVA_ECOSYSTEM_TEST_ENDPOINT": f"https://localhost:{self.rest.http.server_port}",
                         "PANGROVA_ECOSYSTEM_TEST_CERT": cert,
                         "PANGROVA_ECOSYSTEM_DRIVER_PID": str(driver_pid)}})
            # The exact original selection admits three rows only. Explicit
            # bounded take(4) detects unexpected extras, never a corpus collect.
            rows = read_dataset(plan, concurrency=1).map_batches(
                predict, batch_format="pyarrow", concurrency=1).take(4)
            rows = sorted((row[ORDINAL], row["id"], row["prediction"]) for row in rows)
        finally:
            ray.shutdown()
        expected = [(i, (1 << 53)+1+i, (i+1)*3+7) for i in range(1, 4)]
        self.assertEqual(rows, expected)
        self.exact_reads_closed()
        payload = b"".join(struct.pack("<qq", value, prediction) for _, value, prediction in rows)
        independent = b"".join(struct.pack("<qq", value, prediction) for _, value, prediction in expected)
        with TemporaryDirectory() as directory:
            directory = Path(directory)
            with self.assertRaisesRegex(ValueError, "independent bounded artifact oracle"):
                submit_exact_bounded_framework_payload(previous, candidate, payload + b"x", independent,
                                                       directory, _fixture_dir() / "tls")
            self.assertFalse((directory / "driver.db").exists())
            committed, state = submit_exact_bounded_framework_payload(previous, candidate, payload, independent,
                                                                       directory, _fixture_dir() / "tls")
            self.assertEqual(committed, candidate)
            self.assertEqual(state["put"], 1)
            self.assertEqual(state["stage"], 1)
