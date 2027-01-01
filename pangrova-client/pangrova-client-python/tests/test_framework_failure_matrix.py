"""Shared canonical Arrow-IPC oracle and named loopback fault-client matrix.

These are local SDK/Arrow fixture checks, not distributed or external-provider
qualification. Ray/Daft suites use the same oracle module when their pinned
runtimes are installed.
"""
from __future__ import annotations

import os
from pathlib import Path
import pickle
from threading import Thread
import unittest
from unittest.mock import patch

import pyarrow as pa

from pangrova import Client
from pangrova.dataset import DatasetRangeCheckpoint, DatasetReadError
from pangrova.dataset_client import get_materialized_dataset_manifest
from pangrova.errors import ConnectionError, RequestError
from pangrova.integrations import InputSelection, ReadBudget, WorkerClientFactory, open_shard_batches
from ecosystem_arrow_oracle import canonical_ipc_digest
from ecosystem_fault_worker import FaultInjectingClient
from test_dataset_client import FixtureFlight, FixtureRest


_active_rest = None


def fixture_client():
    return _active_rest.client("fixture-token")


class ArrowIpcOracleTest(unittest.TestCase):
    def setUp(self):
        self.schema = pa.schema([
            pa.field("id", pa.int64(), nullable=False),
            pa.field("value", pa.binary(), nullable=True),
        ], metadata={b"fixture.dataset": b"version-7"})
        self.table = pa.Table.from_arrays([
            pa.array([(1 << 53) + 1, (1 << 53) + 2, (1 << 53) + 3], type=pa.int64()),
            pa.array([b"a", None, b""], type=pa.binary()),
        ], schema=self.schema)

    def test_canonical_digest_is_independent_of_batching_and_preserves_exact_schema(self):
        batch_chunks = self.table.to_batches(max_chunksize=1)
        split_table = pa.Table.from_batches([batch_chunks[0], batch_chunks[1], batch_chunks[2]],
                                            schema=self.schema)
        digest = canonical_ipc_digest(self.table)
        self.assertEqual(canonical_ipc_digest(split_table), digest)
        self.assertEqual(canonical_ipc_digest(tuple(batch_chunks)), digest)
        self.assertNotEqual(canonical_ipc_digest(batch_chunks[0], schema=self.schema), digest)
        # Ordering promise is explicit: keyed digest treats differently ordered rows alike.
        reversed_table = self.table.sort_by([("id", "descending")])
        self.assertNotEqual(canonical_ipc_digest(reversed_table), digest)
        self.assertEqual(canonical_ipc_digest(reversed_table, order_by="id", unique_key="id"),
                         canonical_ipc_digest(self.table, order_by="id", unique_key="id"))
        # Schema metadata, nullability, type and value differences all change the digest.
        changed_metadata = self.table.replace_schema_metadata({b"fixture.dataset": b"version-8"})
        self.assertNotEqual(canonical_ipc_digest(changed_metadata), digest)
        nullable_schema = pa.schema([pa.field("id", pa.int64(), nullable=True),
                                     pa.field("value", pa.binary(), nullable=True)],
                                    metadata=self.schema.metadata)
        self.assertNotEqual(canonical_ipc_digest(self.table.cast(nullable_schema)), digest)
        null_value = pa.Table.from_arrays([
            pa.array([(1 << 53) + 1, (1 << 53) + 2, (1 << 53) + 3], type=pa.int64()),
            pa.array([b"a", b"", b""], type=pa.binary()),
        ], schema=self.schema)
        self.assertNotEqual(canonical_ipc_digest(null_value), digest)

    def test_oracle_module_imports_without_framework_or_arrow_dependencies(self):
        import subprocess
        import sys
        tests_dir = Path(__file__).resolve().parent
        script = (
            "import sys\n"
            "sys.path.insert(0, sys.argv[1])\n"
            "import ecosystem_arrow_oracle\n"
            "forbidden = {'pyarrow', 'torch', 'ray', 'daft'}\n"
            "assert not forbidden.intersection(sys.modules), sorted(forbidden.intersection(sys.modules))\n"
        )
        result = subprocess.run([sys.executable, "-I", "-c", script, str(tests_dir)],
                                capture_output=True, text=True, check=False)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_empty_and_malformed_oracle_inputs_fail_closed(self):
        empty = pa.Table.from_batches([], schema=self.schema)
        self.assertEqual(canonical_ipc_digest([], schema=self.schema), canonical_ipc_digest(empty))
        with self.assertRaises(ValueError):
            canonical_ipc_digest([])
        duplicate = pa.Table.from_arrays([
            pa.array([1, 1], type=pa.int64()), pa.array([b"a", b"b"], type=pa.binary())], schema=self.schema)
        with self.assertRaisesRegex(ValueError, "duplicate"):
            canonical_ipc_digest(duplicate, unique_key="id")
        with self.assertRaisesRegex(ValueError, "schema differs"):
            canonical_ipc_digest(self.table, schema=pa.schema([("id", pa.int64())]))


class FrameworkFaultMatrixTest(unittest.TestCase):
    def setUp(self):
        global _active_rest
        self.flight = FixtureFlight()
        self.rows = [(1 << 53) + 1 + index for index in range(4)]
        self.flight.rows = list(self.rows)
        self.thread = Thread(target=self.flight.serve)
        self.thread.start()
        self.addCleanup(self._close_flight)
        self.rest = FixtureRest(self.flight)
        self.addCleanup(self.rest.close)
        self.rest.manifest.update(columns=["id"], splitRowCounts={"all": 4})
        self.rest.segments = [(0, 4, 1024)]
        with self.rest.client("fixture-token") as client:
            self.manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        self.selection = InputSelection(self.manifest, "MATERIALIZED", ("id",),
                                        ReadBudget(4, 1024 * 1024, 8, 1, 20), 0, 4)
        self.shard = self.selection.shard(0, 1)
        self.factory = WorkerClientFactory("ecosystem_fault_worker", "fault_client")
        self.normal_factory = WorkerClientFactory(__name__, "fixture_client")
        _active_rest = self.rest
        self.addCleanup(self._clear_rest)

    def _close_flight(self):
        self.flight.shutdown()
        self.thread.join()

    @staticmethod
    def _clear_rest():
        global _active_rest
        _active_rest = None

    def _env(self, mode):
        return {
            "PANGROVA_FAULT_MODE": mode,
            "PANGROVA_FAULT_ENDPOINT": f"http://127.0.0.1:{self.rest.http.server_port}",
            "PANGROVA_FAULT_INSECURE": "1",
            "PANGROVA_FAULT_TOKEN": "fixture-token",
        }

    def _delete_count(self):
        return sum(event[0] == "DELETE" and event[1].startswith("/v1/training-datasets/reads/")
                   for event in self.rest.events)

    def test_named_factory_is_serializable_and_fails_closed_without_config(self):
        encoded = pickle.dumps(self.factory)
        self.assertEqual(pickle.loads(encoded), self.factory)
        self.assertNotIn(b"fixture-token", encoded)
        self.assertNotIn(b"PANGROVA_FAULT", encoded)
        with patch.dict(os.environ, {"PANGROVA_FAULT_MODE": "unknown"}, clear=False):
            with self.assertRaisesRegex(RuntimeError, "PANGROVA_FAULT_MODE"):
                self.factory()
        with patch.dict(os.environ, self._env("revoke"), clear=False):
            client = self.factory()
            try:
                self.assertIsInstance(client, FaultInjectingClient)
                self.assertIsInstance(client, Client)
            finally:
                client.close()

    def test_revocation_withholds_final_batch_and_reopens_from_confirmed_cursor(self):
        received = []
        with patch.dict(os.environ, self._env("revoke"), clear=False):
            with self.assertRaises(RequestError) as failure:
                with open_shard_batches(self.factory, self.shard) as stream:
                    for start, stop, batch in stream:
                        received.append((start, stop, batch.column("id").to_pylist()))
        self.assertEqual(failure.exception.status, 403)
        self.assertEqual(received, [(0, 2, self.rows[:2])])
        self.assertEqual(self.flight.calls, 1)
        self.assertEqual(self.rest.opened, 1)
        self.assertEqual(self._delete_count(), 1)
        confirmed = DatasetRangeCheckpoint.begin(self.shard.request).advance(0, 2)
        with open_shard_batches(self.normal_factory, self.shard, checkpoint=confirmed) as stream:
            resumed = [(start, stop, batch.column("id").to_pylist()) for start, stop, batch in stream]
        self.assertEqual(resumed, [(2, 4, self.rows[2:])])
        self.assertEqual(self.rest.opened, 2)
        self.assertEqual(self._delete_count(), 2)

    def test_mid_flight_failure_preserves_delivered_prefix_without_retry(self):
        received = []
        with patch.dict(os.environ, self._env("mid_flight"), clear=False):
            with self.assertRaises(ConnectionError) as failure:
                with open_shard_batches(self.factory, self.shard) as stream:
                    for start, stop, batch in stream:
                        received.append((start, stop, batch.column("id").to_pylist()))
        self.assertIn("mid-Flight", str(failure.exception))
        self.assertEqual(received, [(0, 2, self.rows[:2])])
        self.assertEqual(self.flight.calls, 1)
        self.assertEqual(self.rest.opened, 1)
        self.assertEqual(self._delete_count(), 1)
        confirmed = DatasetRangeCheckpoint.begin(self.shard.request).advance(0, 2)
        with open_shard_batches(self.normal_factory, self.shard, checkpoint=confirmed) as stream:
            resumed = [(start, stop, batch.column("id").to_pylist()) for start, stop, batch in stream]
        self.assertEqual(resumed, [(2, 4, self.rows[2:])])

    def test_truncated_flight_batch_fails_exact_range_without_final_success(self):
        observed = []
        with patch.dict(os.environ, self._env("truncated_batch"), clear=False):
            with self.assertRaises(DatasetReadError) as failure:
                with open_shard_batches(self.factory, self.shard) as stream:
                    for start, stop, batch in stream:
                        observed.append((start, stop, batch.column("id").to_pylist()))
        self.assertIn("ended before the exact requested range", str(failure.exception))
        self.assertEqual(observed, [(0, 1, self.rows[:1]), (1, 3, self.rows[2:])])
        self.assertEqual(self.flight.calls, 1)
        self.assertEqual(self.rest.opened, 1)
        self.assertEqual(self._delete_count(), 1)

    def test_lost_read_close_ack_withholds_final_batch_and_never_resends(self):
        selection = InputSelection(self.manifest, "MATERIALIZED", ("id",),
                                   ReadBudget(2, 1024 * 1024, 8, 1, 20), 0, 2)
        shard = selection.shard(0, 1)
        received = []
        with patch.dict(os.environ, self._env("lost_commit_ack"), clear=False):
            with self.assertRaises(ConnectionError) as failure:
                with open_shard_batches(self.factory, shard) as stream:
                    for start, stop, batch in stream:
                        received.append((start, stop, batch.column("id").to_pylist()))
        self.assertIn("read-close/commit acknowledgement", str(failure.exception))
        self.assertEqual(received, [])
        self.assertEqual(self.flight.calls, 1)
        self.assertEqual(self.rest.opened, 1)
        self.assertEqual(self.rest.events.count(("DELETE", "/v1/training-datasets/reads/fixture-read-1")), 1)
        # Explicitly reopening the exact original request is a new authorized read,
        # never an automatic retry of the lost acknowledgement.
        with open_shard_batches(self.normal_factory, shard) as stream:
            reopened = [(start, stop, batch.column("id").to_pylist()) for start, stop, batch in stream]
        self.assertEqual(reopened, [(0, 2, self.rows[:2])])
        self.assertEqual(self.rest.opened, 2)
        self.assertEqual(self._delete_count(), 2)

    def test_ordered_fixture_digest_matches_independent_oracle(self):
        schema = pa.schema([pa.field("id", pa.int64(), nullable=True)])
        expected = pa.Table.from_arrays([pa.array(self.rows, type=pa.int64())], schema=schema)
        observed = pa.Table.from_arrays([pa.array(list(reversed(self.rows)), type=pa.int64())], schema=schema)
        self.assertNotEqual(canonical_ipc_digest(observed), canonical_ipc_digest(expected))
        self.assertEqual(canonical_ipc_digest(observed, order_by="id", unique_key="id"),
                         canonical_ipc_digest(expected, order_by="id", unique_key="id"))
        # Pinned fixture rows are above 2^53 and survive exact canonical encoding.
        self.assertEqual(len(canonical_ipc_digest(expected)), 64)
        truncated = pa.Table.from_arrays([pa.array(self.rows[:-1], type=pa.int64())], schema=schema)
        self.assertNotEqual(canonical_ipc_digest(truncated, order_by="id", unique_key="id"),
                            canonical_ipc_digest(expected, order_by="id", unique_key="id"))


if __name__ == "__main__":
    unittest.main()
