"""Real pinned Daft task conversion on the original TLS REST/Flight fixture."""
import asyncio
from hashlib import sha256
import importlib.util
import os
from pathlib import Path
import struct
import sys
from threading import Thread
import unittest
from unittest.mock import patch

import pyarrow as pa
from daft.io.pushdowns import Pushdowns
from pangrova.dataset_client import get_materialized_dataset_manifest
from pangrova.integrations import InputSelection, ReadBudget, WorkerClientFactory
from pangrova_daft.source import DatasetSource

for _oracle_path in (Path(__file__).resolve().parent,
                     Path(__file__).resolve().parents[2] / "pangrova-client-python" / "tests"):
    if (_oracle_path / "ecosystem_arrow_oracle.py").is_file():
        sys.path.insert(0, str(_oracle_path))
        break
from ecosystem_arrow_oracle import canonical_ipc_digest


def _load_fixture():
    path = Path(os.environ["PANGROVA_DAFT_TLS_FIXTURE_DIR"]).resolve()
    spec = importlib.util.spec_from_file_location(
        "_pangrova_daft_tls_protocol_fixture", path / "test_dataset_client.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return path, module.FixtureFlight, module.FixtureRest


def _fixture_connect():
    raise AssertionError("Only the current test may bind this trusted local fixture factory")


class DaftTlsSourceTest(unittest.TestCase):
    def test_real_daft_task_replay_and_exact_projected_rows(self):
        path, flight_type, rest_type = _load_fixture()
        cert, key = path / "tls/localhost-cert.pem", path / "tls/localhost-key.pem"
        flight = flight_type((cert.read_bytes(), key.read_bytes()))
        # Same independent exact source oracle as the Ray TLS regression.
        expected = [(1 << 53) + 1 + i for i in range(7)]
        flight.rows = expected
        thread = Thread(target=flight.serve)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(flight.shutdown)
        rest = rest_type(flight, tls=(str(cert), str(key)))
        self.addCleanup(rest.close)
        rest.manifest.update(columns=["id"], splitRowCounts={"all": 7}, sourceVersions=[
            {"sourceId": "lake.raw.events", "format": "PAIMON", "snapshot": "8"},
            {"sourceId": "media.raw.frames", "format": "LANCE", "snapshot": "7"},
        ])
        rest.segments = [(0, 4, 48 << 20), (4, 7, 48 << 20)]
        with rest.client("framework-token") as client:
            manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        selection = InputSelection(manifest, "MATERIALIZED", ("id",),
                                   ReadBudget(7, 1024 * 1024, 8, 2, 15), 1, 7)
        schema = pa.schema([("id", pa.int64())])
        factory = WorkerClientFactory(__name__, "_fixture_connect")
        source = DatasetSource(selection, factory, schema, partitions=2)

        async def check_tasks():
            tasks = [task async for task in source.get_tasks(Pushdowns(columns=["id"]))]
            self.assertEqual(len(tasks), 2)
            result = {}
            for task in (*reversed(tasks), tasks[0]):
                request = task._shard.request
                rows = []
                async for micropartition in task.read():
                    arrow = micropartition.to_arrow_record_batch()
                    self.assertTrue(arrow.schema.equals(schema, check_metadata=True))
                    rows.extend(arrow.column(0).to_pylist())
                self.assertEqual(rows, expected[request.start:request.stop])
                observed_table = pa.Table.from_arrays(
                    [pa.array(rows, type=pa.int64())], schema=schema)
                expected_table = pa.Table.from_arrays(
                    [pa.array(expected[request.start:request.stop], type=pa.int64())], schema=schema)
                self.assertEqual(
                    canonical_ipc_digest(observed_table, order_by="id", unique_key="id"),
                    canonical_ipc_digest(expected_table, order_by="id", unique_key="id"))
                result[request.start] = rows
            ordered = [item for start in sorted(result) for item in result[start]]
            self.assertEqual(ordered, expected[1:])
            self.assertEqual(sha256(b"".join(struct.pack("<q", v) for v in ordered)).digest(),
                             sha256(b"".join(struct.pack("<q", v) for v in expected[1:])).digest())

        with patch(__name__ + "._fixture_connect", side_effect=lambda: rest.client("framework-token")):
            asyncio.run(check_tasks())
            # Real Daft native optimizer/action, no patched input-reader function.
            # The real original stream overruns the declared exact range;
            # Daft must not deliver the failing action as a successful result.
            single = DatasetSource(selection, factory, schema, partitions=1)
            flight.extra_rows = [0]
            try:
                with self.assertRaisesRegex(Exception, "exact requested range|extra rows after the requested range"):
                    single.read().select("id").to_pydict()
            finally:
                flight.extra_rows = []
            self.assertEqual(single.read().select("id").to_pydict(), {"id": expected[1:]})
            actual = source.read().select("id").to_pydict()
            self.assertEqual(set(actual), {"id"})
            self.assertEqual(sorted(actual["id"]), expected[1:])
        closed = sum(1 for event in rest.events if event[0] == "DELETE"
                     and event[1].startswith("/v1/training-datasets/reads/"))
        self.assertGreater(rest.opened, 0)
        self.assertEqual(closed, rest.opened)

    def test_native_residual_predicate_retains_hidden_exact_tls_column(self):
        import daft
        import pyarrow.flight as fl
        path, flight_type, rest_type = _load_fixture()
        cert, key = path / "tls/localhost-cert.pem", path / "tls/localhost-key.pem"
        base = 1 << 53
        ids = [base + i for i in (1, 2, 3, 4, 5, 6)]
        quality = [None, 0, 7, -2, None, 9]
        schema = pa.schema([("id", pa.int64()), ("quality", pa.int64())])

        class PredicateFlight(flight_type):
            def do_get(self, context, ticket):
                self.calls += 1
                prefix, start, stop = ticket.ticket.decode().split(":")
                if prefix != "fixture-range-ticket":
                    raise ValueError("unexpected fixture ticket")
                lo, hi = int(start), int(stop)
                return fl.RecordBatchStream(pa.Table.from_arrays([
                    pa.array(ids[lo:hi], type=pa.int64()),
                    pa.array(quality[lo:hi], type=pa.int64())], schema=schema))

        flight = PredicateFlight((cert.read_bytes(), key.read_bytes()))
        thread = Thread(target=flight.serve)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(flight.shutdown)
        rest = rest_type(flight, tls=(str(cert), str(key)))
        self.addCleanup(rest.close)
        rest.manifest.update(columns=["id", "quality"], splitRowCounts={"all": 6})
        rest.segments = [(0, 3, 48 << 20), (3, 6, 48 << 20)]
        with rest.client("framework-token") as client:
            manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        selection = InputSelection(manifest, "MATERIALIZED", ("id", "quality"),
                                   ReadBudget(6, 1024 * 1024, 8, 2, 30), 0, 6)
        source = DatasetSource(selection, WorkerClientFactory(__name__, "_fixture_connect"), schema, partitions=2)
        with patch(__name__ + "._fixture_connect", side_effect=lambda: rest.client("framework-token")):
            for expression, expected in ((daft.col("quality") > 0, [ids[2], ids[5]]),
                                         (daft.col("quality").is_null(), [ids[0], ids[4]]),
                                         ((daft.col("quality") >= 0) & (daft.col("id") >= ids[2]), [ids[2], ids[5]]),
                                         (daft.col("quality") > 100, [])):
                actual = source.read().where(expression).select("id").to_pydict()
                self.assertEqual(set(actual), {"id"})
                self.assertEqual(sorted(actual["id"]), expected)
            # Global LIMIT must remain global across two independent shards.
            # A local limit in each ScanTask is not an ordinal range rewrite.
            actual = source.read().where(daft.col("quality").is_null() | (daft.col("quality") >= -100)).select("id").limit(4).to_pydict()["id"]
            self.assertEqual(len(actual), 4)
            self.assertEqual(len(set(actual)), 4)
            self.assertTrue(set(actual).issubset(ids))
            actual = source.read().where(daft.col("quality") >= 0).select("id").limit(2).to_pydict()["id"]
            self.assertEqual(len(actual), 2)
            self.assertEqual(len(set(actual)), 2)
            self.assertTrue(set(actual).issubset({ids[1], ids[2], ids[5]}))
            actual = (source.read().where(daft.col("quality") >= 0)
                      .sort("id", desc=True).select("id").limit(2).to_pydict()["id"])
            self.assertEqual(actual, [ids[5], ids[2]])
            before = rest.opened
            self.assertEqual(source.read().where(daft.col("quality") >= 0).select("id").limit(0).to_pydict(), {"id": []})
            self.assertEqual(rest.opened, before)
            with self.assertRaises(Exception):
                source.read().where(daft.col("secret") == 1).select("id").to_pydict()
            self.assertEqual(rest.opened, before)
        opens = [event for event in rest.events if event[0] == "POST" and event[1].endswith("/open-range")]
        self.assertGreater(len(opens), 0)
        self.assertTrue(all(event[2]["columns"] == ["id", "quality"] for event in opens))
        # Reopen the original unordered snapshot contract without fabricating
        # ordinals or changing the immutable projected schema.
        from pangrova.dataset_client import get_snapshot_dataset_manifest
        rest.manifest.update(readStrategy="SNAPSHOT", readCapability="SNAPSHOT_SQL",
                             orderVersion=None, epoch=None, splitRowCounts=None, generation=None, jobId=None)
        with rest.client("framework-token") as client:
            snapshot = get_snapshot_dataset_manifest(client, "lake", "training", "samples", 7)
        snapshot_selection = InputSelection(snapshot, "SNAPSHOT", ("id", "quality"), selection.budget)
        snapshot_source = DatasetSource(snapshot_selection, WorkerClientFactory(__name__, "_fixture_connect"), schema)
        with patch(__name__ + "._fixture_connect", side_effect=lambda: rest.client("framework-token")):
            actual = snapshot_source.read().where(daft.col("quality") >= 0).select("id").limit(1).to_pydict()["id"]
            self.assertEqual(len(actual), 1)
            self.assertIn(actual[0], {ids[1], ids[2]})
            before = rest.opened
            self.assertEqual(snapshot_source.read().select("id").limit(0).to_pydict(), {"id": []})
            self.assertEqual(rest.opened, before)
        closes = sum(event[0] == "DELETE" and event[1].startswith("/v1/training-datasets/reads/") for event in rest.events)
        self.assertEqual(closes, rest.opened)
        self.assertTrue(any(event[:2] == ("DELETE", "/v1/training-datasets/reads/fixture-snapshot") for event in rest.events))

    def test_original_variable_tensor_schema_preserved_or_explicitly_unqualified(self):
        from ecosystem_typed_fixture import configure_variable_snapshot
        path, flight_type, rest_type = _load_fixture()
        cert, key = path / "tls/localhost-cert.pem", path / "tls/localhost-key.pem"
        flight = flight_type((cert.read_bytes(), key.read_bytes()))
        thread = Thread(target=flight.serve)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(flight.shutdown)
        rest = rest_type(flight, tls=(str(cert), str(key)))
        self.addCleanup(rest.close)
        factory = WorkerClientFactory(__name__, "_fixture_connect")
        for dtype in ("int16", "float32"):
            with self.subTest(dtype=dtype):
                selection, schema, expected = configure_variable_snapshot(flight, rest, dtype)
                before = rest.opened
                try:
                    source = DatasetSource(selection, factory, schema, partitions=1)
                except ValueError as error:
                    # Daft may normalize Arrow variable-offset/list types.
                    # Only the explicit exact-schema preflight refusal is a
                    # permissible unsupported result; never hide other errors.
                    if str(error) != "Pinned Daft conversion cannot preserve this exact Arrow schema":
                        raise
                    self.assertEqual(rest.opened, before)
                    print(f"Daft exact {dtype} binary/list snapshot: UNQUALIFIED (schema changed before open)")
                    continue

                async def read_tasks():
                    tasks = [task async for task in source.get_tasks(Pushdowns(columns=["tensor", "shape"]))]
                    self.assertEqual(len(tasks), 1)
                    rows = [part.to_arrow_record_batch() async for part in tasks[0].read()]
                    return pa.Table.from_batches(rows)

                with patch(__name__ + "._fixture_connect", side_effect=lambda: rest.client("framework-token")):
                    actual = asyncio.run(read_tasks())
                    self.assertTrue(actual.schema.equals(schema, check_metadata=True))
                    self.assertTrue(actual.equals(expected, check_metadata=True))
                    self.assertEqual(canonical_ipc_digest(actual), canonical_ipc_digest(expected))
                    self.assertEqual(source.read().to_pydict(), expected.to_pydict())
                    from pangrova.dataset import DatasetReadError
                    rest.manifest["variableTensorColumns"][0]["byteOrder"] = "little"
                    with self.assertRaisesRegex(DatasetReadError, "exact original publication"):
                        asyncio.run(read_tasks())
                self.assertEqual(rest.opened - before, 2)
                print(f"Daft exact {dtype} binary/list snapshot: QUALIFIED (actual exact values/metadata)")
        closed = sum(event[0] == "DELETE" and event[1].startswith("/v1/training-datasets/reads/")
                     for event in rest.events)
        self.assertEqual(closed, rest.opened)

    def test_actual_daft_prediction_artifact_to_original_bounded_driver_file_stage(self):
        from tempfile import TemporaryDirectory
        import daft
        from ecosystem_file_driver_fixture import submit_exact_bounded_framework_payload
        from pangrova.integrations import ApplicationCheckpoint
        path, flight_type, rest_type = _load_fixture()
        cert, key = path / "tls/localhost-cert.pem", path / "tls/localhost-key.pem"
        flight = flight_type((cert.read_bytes(), key.read_bytes()))
        flight.rows = [(1 << 53) + 1 + i for i in range(7)]
        thread = Thread(target=flight.serve)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(flight.shutdown)
        rest = rest_type(flight, tls=(str(cert), str(key)))
        self.addCleanup(rest.close)
        rest.manifest.update(columns=["id"], splitRowCounts={"all": 7})
        rest.segments = [(0, 4, 48 << 20), (4, 7, 48 << 20)]
        with rest.client("framework-token") as client:
            manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        selected = InputSelection(manifest, "MATERIALIZED", ("id",),
                                  ReadBudget(3, 1024 * 1024, 4, 1, 30), 1, 4)
        source = DatasetSource(selected, WorkerClientFactory(__name__, "_fixture_connect"),
                               pa.schema([("id", pa.int64())]), partitions=1)
        shard = selected.shard(0, 1)
        previous = ApplicationCheckpoint.begin(shard, "actual-daft-driver")
        candidate = previous.next(previous.cursor.advance(shard.request.start, shard.request.stop))
        # The original immutable source contract bounds the entire fixture
        # to three rows, not an arbitrary driver materialization or fake ordinal.
        with patch(__name__ + "._fixture_connect", side_effect=lambda: rest.client("framework-token")):
            result = source.read().with_column("prediction", (daft.col("id") - (1 << 53)) * 3 + 7).to_pydict()
        rows = sorted(zip(result["id"], result["prediction"], strict=True))
        expected = [((1 << 53)+1+i, (i+1)*3+7) for i in range(1, 4)]
        self.assertEqual(rows, expected)
        self.assertEqual(rest.opened, 1)
        self.assertEqual(sum(event[0] == "DELETE" and event[1].startswith("/v1/training-datasets/reads/")
                             for event in rest.events), 1)
        payload = b"".join(struct.pack("<qq", value, prediction) for value, prediction in rows)
        independent = b"".join(struct.pack("<qq", value, prediction) for value, prediction in expected)
        with TemporaryDirectory() as directory:
            directory = Path(directory)
            with self.assertRaisesRegex(ValueError, "independent bounded artifact oracle"):
                submit_exact_bounded_framework_payload(previous, candidate, payload + b"x", independent,
                                                       directory, path / "tls")
            self.assertFalse((directory / "driver.db").exists())
            committed, state = submit_exact_bounded_framework_payload(previous, candidate, payload, independent,
                                                                       directory, path / "tls")
            self.assertEqual(committed, candidate)
            self.assertEqual(state["put"], 1)
            self.assertEqual(state["stage"], 1)
