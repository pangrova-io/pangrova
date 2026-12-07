"""Actual Arrow Flight transport + production terminal-confirming reader; endpoint authority is a fixture."""

from hashlib import sha256
from threading import Thread
from time import monotonic
import unittest

import pyarrow as pa
import pyarrow.flight as flight

from pangrova._dataset_locator import (
    LocatorCheckpoint, POSITION, verify_locator_page, consume_locator_page,
    discover_physical_member, discover_physical_members, read_and_confirm_physical_page,
)
from pangrova.dataset import DatasetSourceVersion, SnapshotDatasetManifest
from test_dataset_client import FixtureRest
from pathlib import Path
from tempfile import TemporaryDirectory
from pangrova._flight import FlightBatchStream
from pangrova.client import QueryBatchStream
from pangrova.dataset import DatasetReadError
from pangrova.errors import QueryError
from pangrova.models import QueryStatus, ResultEndpoint

SCHEMA = pa.schema([pa.field("body", pa.string(), nullable=False)])
WIRE = pa.schema([pa.field(POSITION, pa.int64(), nullable=False), *SCHEMA])
INITIAL = LocatorCheckpoint("a" * 64, "b" * 64)


class _Flight(flight.FlightServerBase):
    def __init__(self, batches, schema):
        super().__init__(location="grpc://127.0.0.1:0")
        self.batches = batches
        self.schema = schema

    def do_get(self, context, ticket):
        if ticket.ticket != b"admitted":
            raise ValueError("unexpected read ticket")
        return flight.RecordBatchStream(pa.Table.from_batches(self.batches, schema=self.schema))


class _Query:
    query_id = "fixture-exact-read"

    def __init__(self, state):
        self.state = state

    def _wait_deadline(self, condition, deadline):
        if condition != "TERMINAL":
            raise AssertionError("no early completion")
        return QueryStatus(self.query_id, self.state, "ROWS")


def _batch(positions):
    return pa.record_batch([pa.array(positions, type=pa.int64()),
                            pa.array([f"row-{p}" for p in positions])], schema=WIRE)


class LocatorPageTest(unittest.TestCase):
    def _read(self, batches, checkpoint=INITIAL, rows=3, size=4096, terminal="FINISHED", wire=WIRE):
        server = _Flight(batches, wire)
        thread = Thread(target=server.serve, daemon=True)
        thread.start()
        try:
            endpoint = ResultEndpoint("127.0.0.1", server.port, "admitted", "grpc")
            raw = FlightBatchStream(endpoint, timeout=5, allow_insecure=True, root_certificates=None,
                                    certificate_chain=None, private_key=None, on_close=lambda _: None)
            query = QueryBatchStream(_Query(terminal), raw, monotonic() + 5, None)
            return verify_locator_page(query, checkpoint, SCHEMA, rows, size, read_id=_Query.query_id)
        finally:
            server.shutdown()
            thread.join(5)

    def test_bounded_physical_member_discovery_and_standalone_read(self):
        server = _Flight([pa.record_batch([pa.array([7], pa.int64()), pa.array(["row"])], schema=WIRE)], WIRE)
        thread = Thread(target=server.serve)
        thread.start()
        rest = FixtureRest(server)
        try:
            manifest = SnapshotDatasetManifest("lake", "training", "samples", 7, "a" * 64,
                                               "c" * 64, ("body",), rest.retention,
                                               (DatasetSourceVersion("lake.raw.samples", "ICEBERG", "1"),))
            second = LocatorCheckpoint(INITIAL.plan_sha256, "c" * 64)
            third = LocatorCheckpoint(INITIAL.plan_sha256, "d" * 64)
            rest.qualification_member_pages = [
                {"manifestSha256": manifest.manifest_sha256, "planSha256": INITIAL.plan_sha256,
                 "checkpointTokens": [INITIAL.to_token(), second.to_token()], "nextMemberId": second.member_id},
                {"manifestSha256": manifest.manifest_sha256, "planSha256": INITIAL.plan_sha256,
                 "checkpointTokens": [third.to_token()], "nextMemberId": None},
            ]
            rest.qualification_pages = [{"read": {
                "manifestSha256": manifest.manifest_sha256, "readId": "fixture-snapshot",
                "admissionDeadlineEpochMs": rest.read_expiry,
                "resultEndpoint": {"host": "127.0.0.1", "port": server.port,
                                   "ticket": "admitted", "protocol": "grpc"}},
                "scope": {"catalog": manifest.catalog, "schema": manifest.schema, "name": manifest.name,
                          "version": manifest.version, "schemaSha256": manifest.schema_sha256,
                          "columns": list(manifest.columns), "checkpointToken": second.to_token(), "maxRows": 3}}]
            with rest.client() as client:
                page = discover_physical_members(client, manifest, limit=2)
                self.assertEqual((INITIAL, second), page.starts)
                self.assertIsNotNone(page.next)
                self.assertEqual(0, rest.opened)
                next_page = discover_physical_members(client, manifest, page.next)
                self.assertEqual((third,), next_page.starts)
                self.assertIsNone(next_page.next)
                # Allocate the second member independently; no exhaustion of
                # the first has been claimed, and later members remain unread.
                delivered = []
                candidate = read_and_confirm_physical_page(client, manifest, page.starts[1], SCHEMA,
                    3, 64 * 1024, lambda batches, next_cursor: delivered.extend(
                        value for batch in batches for value in batch.column(0).to_pylist()))
                self.assertEqual(["row"], delivered)
                self.assertEqual(LocatorCheckpoint(INITIAL.plan_sha256, second.member_id, 7, True), candidate)
                metadata_events = [event[2] for event in rest.events if event[0] == "POST"
                                   and event[1].endswith("/qualification/physical-members")]
                self.assertEqual({"planSha256": INITIAL.plan_sha256, "lastMemberId": second.member_id},
                                 metadata_events[1]["after"])
        finally:
            rest.close()
            server.shutdown()
            thread.join()

    def test_sparse_locator_pages_are_independent_of_transport_batches_and_do_not_ack(self):
        first = self._read([_batch([2]), _batch([5, 9])])
        second = self._read([_batch([2, 5]), _batch([9])])
        self.assertEqual(first.candidate, second.candidate)
        self.assertEqual(first.candidate.confirmed_position, 9)
        self.assertFalse(first.exhausted)
        self.assertEqual(INITIAL.confirmed_position, -1)
        self.assertEqual([v for b in first.batches for v in b.column(0).to_pylist()],
                         ["row-2", "row-5", "row-9"])
        self.assertEqual(first.batches[0].schema, SCHEMA)
        last = self._read([_batch([12])], first.candidate)
        self.assertTrue(last.exhausted)
        self.assertTrue(last.candidate.exhausted)
        self.assertEqual(last.candidate.confirmed_position, 12)
        restored = LocatorCheckpoint.from_token(last.candidate.to_token())
        self.assertEqual(restored, last.candidate)
        with self.assertRaisesRegex(DatasetReadError, "member is exhausted"):
            self._read([], restored)
        empty = self._read([], first.candidate)
        self.assertTrue(empty.exhausted)
        self.assertEqual(empty.candidate.confirmed_position, first.candidate.confirmed_position)
        self.assertTrue(LocatorCheckpoint.from_token(empty.candidate.to_token()).exhausted)

    def test_actual_http_flight_consumption_commits_only_after_exact_query_and_read_close(self):
        server = _Flight([_batch([2]), _batch([5])], WIRE)
        thread = Thread(target=server.serve, daemon=True)
        thread.start()
        rest = FixtureRest(server)
        try:
            manifest = SnapshotDatasetManifest("lake", "training", "samples", 7, "a" * 64,
                                               "c" * 64, ("body",), rest.retention,
                                               (DatasetSourceVersion("lake.raw.samples", "ICEBERG", "1"),))
            receipt = {"read": {
                "manifestSha256": manifest.manifest_sha256, "readId": "fixture-snapshot",
                "admissionDeadlineEpochMs": rest.read_expiry,
                "resultEndpoint": {"host": "127.0.0.1", "port": server.port,
                                   "ticket": "admitted", "protocol": "grpc"}},
                "scope": {"catalog": manifest.catalog, "schema": manifest.schema, "name": manifest.name,
                          "version": manifest.version, "schemaSha256": manifest.schema_sha256,
                          "columns": list(manifest.columns), "checkpointToken": INITIAL.to_token(),
                          "maxRows": 3}}
            rest.qualification_members = [
                {"manifestSha256": manifest.manifest_sha256, "planSha256": INITIAL.plan_sha256,
                 "checkpointToken": INITIAL.to_token(), "complete": False},
                {"manifestSha256": manifest.manifest_sha256, "planSha256": INITIAL.plan_sha256,
                 "checkpointToken": None, "complete": True},
            ]
            rest.qualification_pages = [receipt]
            with rest.client() as client, TemporaryDirectory() as directory:
                initial = discover_physical_member(client, manifest)
                self.assertEqual(initial, INITIAL)
                persisted = Path(directory) / "checkpoint"
                persisted.write_text(INITIAL.to_token())
                delivered = []
                def commit(batches, candidate):
                    self.assertTrue(any(event[0] == "GET" and event[1].startswith("/v1/query/fixture-snapshot/state")
                                        for event in rest.events))
                    self.assertIn(("DELETE", "/v1/training-datasets/reads/fixture-snapshot"), rest.events)
                    delivered.extend(value for batch in batches for value in batch.column(0).to_pylist())
                    persisted.write_text(candidate.to_token())
                confirmed = read_and_confirm_physical_page(client, manifest, initial, SCHEMA, 3, 4096, commit)
                self.assertEqual(delivered, ["row-2", "row-5"])
                self.assertEqual(confirmed.confirmed_position, 5)
                self.assertTrue(confirmed.exhausted)
                self.assertIsNone(discover_physical_member(client, manifest, confirmed))
                self.assertEqual(LocatorCheckpoint.from_token(persisted.read_text()), confirmed)
                self.assertEqual(INITIAL.confirmed_position, -1)

                # A subsequent independent fixture page with an application
                # transaction failure cannot confirm or persist its candidate.
                saved = LocatorCheckpoint.from_token(persisted.read_text())
                persisted.write_text(INITIAL.to_token())
                def rejected_commit(batches, candidate):
                    self.assertEqual(candidate, saved)
                    raise RuntimeError("application transaction was not committed")
                with self.assertRaisesRegex(RuntimeError, "not committed"):
                    consume_locator_page(client, receipt, manifest, INITIAL, SCHEMA, 3, 4096, rejected_commit)
                self.assertEqual(LocatorCheckpoint.from_token(persisted.read_text()), INITIAL)
        finally:
            rest.close()
            server.shutdown()
            thread.join(5)

    def test_large_sparse_stream_preserves_order_across_bounded_flight_pages(self):
        page_rows = 4096
        total_rows = 16 * page_rows + 7
        checkpoint = INITIAL
        expected = sha256()
        delivered = sha256()
        maximum_arrow_bytes = 0
        # Each page is independently streamed by Flight; only its payload and the
        # previous application-confirmed position are retained by the consumer.
        for start in range(0, total_rows, page_rows):
            stop = min(start + page_rows, total_rows)
            positions = range(start * 3, stop * 3, 3)
            batches = [_batch(list(positions[i:i + 251])) for i in range(0, len(positions), 251)]
            page = self._read(batches, checkpoint, rows=page_rows, size=2 * 1024 * 1024)
            self.assertEqual(page.candidate.confirmed_position, (stop - 1) * 3)
            self.assertEqual(page.exhausted, stop == total_rows)
            for pos in positions:
                expected.update(f"row-{pos}\n".encode())
            for batch in page.batches:
                for value in batch.column(0).to_pylist():
                    delivered.update((value + "\n").encode())
            maximum_arrow_bytes = max(maximum_arrow_bytes, sum(
                batch.get_total_buffer_size() for batch in page.batches))
            checkpoint = LocatorCheckpoint.from_token(page.candidate.to_token())
            # Simulate consumer commit and release, followed by a fresh connection.
            del page, batches
        self.assertEqual(delivered.digest(), expected.digest())
        self.assertTrue(checkpoint.exhausted)
        self.assertLess(maximum_arrow_bytes, 2 * 1024 * 1024)
        print(f"Flight rows={total_rows}, max retained Arrow page bytes={maximum_arrow_bytes}, "
              f"process Arrow peak bytes={pa.default_memory_pool().max_memory()}")

    def test_rejects_late_reorder_duplicate_over_budget_or_failed_terminal_before_ack(self):
        for batches in ([_batch([5]), _batch([3])], [_batch([3]), _batch([3])], [_batch([None])]):
            with self.assertRaisesRegex(DatasetReadError, "strictly advancing"):
                self._read(batches)
        with self.assertRaisesRegex(DatasetReadError, "bounded"):
            self._read([_batch([1, 2, 3, 4])])
        with self.assertRaisesRegex(DatasetReadError, "bounded"):
            self._read([_batch([1, 2])], size=1)
        with self.assertRaises(QueryError):
            self._read([_batch([1, 2])], terminal="FAILED")
        self.assertEqual(INITIAL.confirmed_position, -1)

    def test_rejects_unqualified_arrow_schema_and_replayed_checkpoint_boundary(self):
        wrong = pa.schema([pa.field(POSITION, pa.string(), nullable=False), *SCHEMA])
        wrong_batch = pa.record_batch([pa.array(["5"]), pa.array(["body"])], schema=wrong)
        with self.assertRaisesRegex(DatasetReadError, "admitted schema"):
            self._read([wrong_batch], wire=wrong)
        checkpoint = LocatorCheckpoint("a" * 64, "b" * 64, 7)
        with self.assertRaisesRegex(DatasetReadError, "strictly advancing"):
            self._read([_batch([7, 9])], checkpoint)
        self.assertEqual(checkpoint.confirmed_position, 7)



if __name__ == "__main__":
    unittest.main()
