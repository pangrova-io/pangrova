"""Actual Arrow Flight transport + production terminal-confirming reader; endpoint authority is a fixture."""

from hashlib import sha256
from threading import Thread
from time import monotonic
import unittest
from unittest.mock import patch

import pyarrow as pa
import pyarrow.flight as flight

from pangrova._dataset_locator import (
    LocatorCheckpoint, POSITION, verify_locator_page, consume_locator_page,
    discover_physical_member, discover_physical_members, read_and_confirm_physical_page,
)
from pangrova.dataset import DatasetPhysicalRead, DatasetSourceVersion, SnapshotDatasetManifest
from pangrova.dataset_physical import (
    read_physical_dataset_page, consume_physical_dataset_member, iter_physical_dataset_members,
)
from test_client import CoordinatorFixture, coordinator
from pangrova import Client
from test_dataset_client import FixtureRest
from pathlib import Path
from tempfile import TemporaryDirectory
from weakref import ref
import sqlite3
import sys
from pangrova._flight import FlightBatchStream
from pangrova.client import QueryBatchStream
from pangrova.dataset import DatasetReadError, _check_expiry, _epoch_ms
from pangrova.errors import QueryError
from pangrova.models import QueryStatus, ResultEndpoint

EXAMPLES = Path(__file__).resolve().parents[3] / "examples/python"
sys.path.insert(0, str(EXAMPLES))
try:
    from physical_dataset_dispatch import PhysicalDatasetDispatch
finally:
    sys.path.remove(str(EXAMPLES))

def _wire(schema):
    return pa.schema([
        pa.field(POSITION, pa.int64(), nullable=False, metadata={b"pangrova:result:ordinal": b"0"}),
        *(field.with_metadata({**(field.metadata or {}), b"pangrova:result:ordinal": str(i).encode()})
          for i, field in enumerate(schema, start=1))
    ], metadata=schema.metadata)


SCHEMA = pa.schema([pa.field("body", pa.string(), nullable=False)])
WIRE = _wire(SCHEMA)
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


class _LargePhysicalFlight(flight.FlightServerBase):
    def __init__(self, tls, schema, positions, size):
        super().__init__(location="grpc+tls://127.0.0.1:0", tls_certificates=[tls])
        self.schema = schema
        self.positions = positions
        self.size = size

    def do_get(self, context, ticket):
        if ticket.ticket != b"admitted":
            raise ValueError("unexpected read ticket")
        def batches():
            for position in self.positions:
                yield pa.record_batch([
                    pa.array([position], pa.int64()),
                    pa.array([bytes([position % 251]) * self.size], pa.binary()),
                ], schema=self.schema)
        return flight.GeneratorStream(self.schema, batches())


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


_integration_locator_rest = None


def integration_locator_factory():
    return _integration_locator_rest.client()


class LocatorPageTest(unittest.TestCase):
    def test_integration_qualified_physical_page_is_uncommitted_actual_flight(self):
        from pangrova.integrations._input import InputSelection, ReadBudget, WorkerClientFactory
        from pangrova.integrations._reader import (discover_physical_shards, open_physical_shard_pages,
                                                    open_complete_physical_shard_batches)
        global _integration_locator_rest
        server = _Flight([_batch([7])], WIRE)
        thread = Thread(target=server.serve)
        thread.start()
        rest = FixtureRest(server)
        _integration_locator_rest = rest
        try:
            manifest = SnapshotDatasetManifest("lake", "training", "samples", 7, "a" * 64,
                                               "c" * 64, ("body",), rest.retention,
                                               (DatasetSourceVersion("lake.raw.samples", "ICEBERG", "1"),),
                                               DatasetPhysicalRead("source-occurrence-locator-v1", INITIAL.plan_sha256, 2))
            rest.manifest.update(readStrategy="SNAPSHOT", readCapability="SNAPSHOT_SQL",
                                 manifestSha256=manifest.manifest_sha256, schemaSha256=manifest.schema_sha256,
                                 columns=list(manifest.columns), retentionUntilEpochMs=manifest.retention_until_epoch_ms,
                                 sourceVersions=[{"sourceId": "lake.raw.samples", "format": "ICEBERG", "snapshot": "1"}],
                                 physicalRead={"contractVersion": manifest.physical_read.contract_version,
                                               "planSha256": INITIAL.plan_sha256, "maxPageRows": 2})
            rest.manifest.pop("splitRowCounts", None)
            rest.manifest.pop("orderVersion", None)
            rest.manifest.update(epoch=None, generation=None, jobId=None)
            selected = InputSelection(manifest, "PHYSICAL", manifest.columns, ReadBudget(2, 4096, 1, 1, 5))
            factory = WorkerClientFactory(__name__, "integration_locator_factory")
            rest.physical_member_pages = [
                {"manifestSha256": manifest.manifest_sha256, "planSha256": INITIAL.plan_sha256,
                 "checkpointTokens": [INITIAL.to_token()], "nextMemberId": None}]
            [(cursor, (shard,))] = list(discover_physical_shards(factory, selected))
            self.assertIsNone(cursor)
            self.assertEqual(shard.start, INITIAL)
            endpoint = {"host": "127.0.0.1", "port": server.port, "ticket": "admitted", "protocol": "grpc"}
            rest.range_endpoints["fixture-read-1"] = endpoint
            rest.physical_pages = [{"read": {
                "manifestSha256": manifest.manifest_sha256, "readId": "fixture-read-1",
                "admissionDeadlineEpochMs": rest.read_expiry, "resultEndpoint": endpoint},
                "scope": {"catalog": manifest.catalog, "schema": manifest.schema, "name": manifest.name,
                          "version": manifest.version, "schemaSha256": manifest.schema_sha256,
                          "columns": list(manifest.columns), "checkpointToken": INITIAL.to_token(), "maxRows": 2}}]
            import copy
            replay = copy.deepcopy(rest.physical_pages[0])
            replay["read"]["readId"] = "fixture-read-2"
            with open_physical_shard_pages(factory, shard, INITIAL, SCHEMA) as pages:
                before, batches, candidate = next(pages)
                self.assertEqual(before, INITIAL)
                self.assertEqual([row for batch in batches for row in batch.column(0).to_pylist()], ["row-7"])
                self.assertEqual(candidate.confirmed_position, 7)
                self.assertIn(("fixture-read-1", "FINISHED"), rest.range_observations)
                self.assertEqual(rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-1"))
                self.assertEqual(shard.start.confirmed_position, -1)
                self.assertEqual(list(pages), [])
            rest.physical_pages = [replay]
            with open_complete_physical_shard_batches(factory, shard, SCHEMA) as batches:
                observed = [(start, stop, batch.column(0).to_pylist()) for start, stop, batch in batches]
            self.assertEqual(observed, [(None, None, ["row-7"])])
            self.assertEqual(shard.start, INITIAL)
            self.assertEqual(rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-2"))
        finally:
            _integration_locator_rest = None
            rest.close()
            server.shutdown()
            thread.join()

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
                checks = []
                def observe_expiry(expiry):
                    _check_expiry(expiry)
                    checks.append((expiry, tuple(rest.events)))
                with patch("pangrova._dataset_locator._check_expiry", side_effect=observe_expiry):
                    page = discover_physical_members(client, manifest, limit=2)
                self.assertEqual([expiry for expiry, _ in checks], [manifest.retention_until] * 2)
                self.assertFalse(any(event[0] == "POST" for event in checks[0][1]))
                self.assertTrue(any(event[0] == "POST" and event[1].endswith("/physical-members")
                                    for event in checks[1][1]))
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

    def test_ordered_output_projection_uses_same_manifest_and_actual_flight(self):
        selected = pa.schema([pa.field("body", pa.string(), nullable=False),
                              pa.field("id", pa.int64(), nullable=False)])
        wire = _wire(selected)
        batch = pa.record_batch([pa.array([4, 9], pa.int64()),
                                 pa.array(["four", "nine"]), pa.array([40, 90], pa.int64())], schema=wire)
        server = _Flight([batch], wire)
        thread = Thread(target=server.serve)
        thread.start()
        rest = FixtureRest(server)
        try:
            manifest = SnapshotDatasetManifest("lake", "training", "samples", 7, "a" * 64,
                                               "c" * 64, ("id", "image", "body"), rest.retention,
                                               (DatasetSourceVersion("lake.raw.samples", "ICEBERG", "1"),))
            rest.qualification_pages = [{"read": {
                "manifestSha256": manifest.manifest_sha256, "readId": "fixture-snapshot",
                "admissionDeadlineEpochMs": rest.read_expiry,
                "resultEndpoint": {"host": "127.0.0.1", "port": server.port,
                                   "ticket": "admitted", "protocol": "grpc"}},
                "scope": {"catalog": manifest.catalog, "schema": manifest.schema, "name": manifest.name,
                          "version": manifest.version, "schemaSha256": manifest.schema_sha256,
                          "columns": list(selected.names), "checkpointToken": INITIAL.to_token(), "maxRows": 3}}]
            with rest.client() as client:
                received = []
                confirmed = read_and_confirm_physical_page(client, manifest, INITIAL, selected, 3, 4096,
                    lambda batches, candidate: received.extend(batch.to_pylist() for batch in batches))
                self.assertEqual([[{"body": "four", "id": 40}, {"body": "nine", "id": 90}]], received)
                self.assertEqual(LocatorCheckpoint(INITIAL.plan_sha256, INITIAL.member_id, 9, True), confirmed)
                submitted = [entry[2] for entry in rest.events if entry[0] == "POST"
                             and entry[1].endswith("/qualification/physical-page")]
                self.assertEqual([{"manifestSha256": manifest.manifest_sha256,
                                   "checkpointToken": INITIAL.to_token(), "maxRows": 3,
                                   "columns": ["body", "id"]}], submitted)
        finally:
            rest.close()
            server.shutdown()
            thread.join()

    def test_external_dispatcher_and_consumer_resume_with_bounded_real_flight_pages(self):
        class AssignedFlight(flight.FlightServerBase):
            def __init__(self):
                super().__init__(location="grpc://127.0.0.1:0")
                self.pages = {
                    b"first-1": [2, 8], b"first-2": [13],
                    b"second-1": [4, 19], b"second-2": [],
                }
                self.calls = []

            def do_get(self, context, ticket):
                self.calls.append(ticket.ticket)
                return flight.RecordBatchStream(pa.Table.from_batches(
                    [_batch(self.pages[ticket.ticket])] if self.pages[ticket.ticket] else [], schema=WIRE))

        server = AssignedFlight()
        thread = Thread(target=server.serve)
        thread.start()
        rest = FixtureRest(server)
        try:
            manifest = SnapshotDatasetManifest("lake", "training", "samples", 7, "a" * 64,
                                               "c" * 64, ("body",), rest.retention,
                                               (DatasetSourceVersion("lake.raw.events", "ICEBERG", "9"),
                                                DatasetSourceVersion("lake.raw.samples", "LANCE", "1")),
                                               DatasetPhysicalRead("source-occurrence-locator-v1", INITIAL.plan_sha256, 2))
            # External assignment: two independent member owners, not an SDK
            # training scheduler. Their positions need not be dense or equal.
            second = LocatorCheckpoint(INITIAL.plan_sha256, "c" * 64)
            rest.physical_member_pages = [
                {"manifestSha256": manifest.manifest_sha256, "planSha256": INITIAL.plan_sha256,
                 "checkpointTokens": [INITIAL.to_token()], "nextMemberId": INITIAL.member_id},
                {"manifestSha256": manifest.manifest_sha256, "planSha256": INITIAL.plan_sha256,
                 "checkpointTokens": [second.to_token()], "nextMemberId": None},
            ]
            factories = []

            def connect():
                token = f"assigned-page-{len(factories) + 1}"
                factories.append(token)
                return rest.client(token=token)

            # Dispatcher persists metadata progress independently of consumer
            # positions. Restart enumeration from the actual page continuation.
            with TemporaryDirectory() as directory:
                database = Path(directory) / "consumer.db"
                with sqlite3.connect(database) as connection:
                    connection.execute("""CREATE TABLE outputs (member TEXT NOT NULL, body TEXT NOT NULL,
                                           PRIMARY KEY (member, body))""")
                connection.close()
                dispatcher = PhysicalDatasetDispatch(database, manifest, SCHEMA, 2)
                self.assertTrue(dispatcher.discover_page(connect, limit=1))
                self.assertFalse(dispatcher.complete())
                self.assertEqual(server.calls, [])
                self.assertEqual(len(factories), 1)
                # A fresh client process resumes the durable metadata cursor.
                dispatcher = PhysicalDatasetDispatch(database, manifest, SCHEMA, 2)
                self.assertTrue(dispatcher.discover_page(connect, limit=1))
                self.assertFalse(dispatcher.discover_page(connect, limit=1))
                self.assertFalse(dispatcher.complete())
                self.assertEqual([event[2]["after"] for event in rest.events
                                  if event[0] == "POST" and event[1].endswith("/physical-members")],
                                 [None, {"planSha256": INITIAL.plan_sha256, "lastMemberId": INITIAL.member_id}])

                after_first = LocatorCheckpoint(INITIAL.plan_sha256, INITIAL.member_id, 8)
                after_second = LocatorCheckpoint(second.plan_sha256, second.member_id, 19)
                requests = [(INITIAL, "first-1"), (INITIAL, "first-1"), (after_first, "first-2"),
                            (second, "second-1"), (after_second, "second-2")]
                for index, (before, ticket) in enumerate(requests):
                    read_id = f"fixture-read-{index + 1}"
                    endpoint = {"host": "127.0.0.1", "port": server.port, "ticket": ticket, "protocol": "grpc"}
                    rest.range_endpoints[read_id] = endpoint
                    rest.physical_pages.append({"read": {
                        "manifestSha256": manifest.manifest_sha256, "readId": read_id,
                        "admissionDeadlineEpochMs": rest.read_expiry, "resultEndpoint": endpoint},
                        "scope": {"catalog": manifest.catalog, "schema": manifest.schema, "name": manifest.name,
                                  "version": manifest.version, "schemaSha256": manifest.schema_sha256,
                                  "columns": list(manifest.columns), "checkpointToken": before.to_token(),
                                  "maxRows": 2}})

                previous_page = []
                commits = []

                def persist(connection, before, batches, end):
                    self.assertTrue(all(batch() is None for batch in previous_page))
                    previous_page[:] = [ref(batch) for batch in batches]
                    read_id = f"fixture-read-{len(commits) + 2}"
                    self.assertIn((read_id, "FINISHED"), rest.range_observations)
                    self.assertEqual(rest.events[-1], ("DELETE", "/v1/training-datasets/reads/" + read_id))
                    for batch in batches:
                        connection.executemany("INSERT INTO outputs VALUES (?, ?)",
                                               [(before.member_id, row) for row in batch.column(0).to_pylist()])
                    commits.append(end)

                def consume(worker, budget):
                    # Separate application process state, not an open stream
                    # or in-memory traversal index.
                    consumer = PhysicalDatasetDispatch(database, manifest, SCHEMA, 2)
                    return consumer.consume_member(connect, worker, persist,
                                                   max_rows=2, max_bytes=4096, max_pages=budget)

                def failed_output(connection, before, batches, end):
                    connection.execute("INSERT INTO outputs VALUES (?, ?)",
                                       (before.member_id, batches[0].column(0)[0].as_py()))
                    raise IOError("application output unavailable")

                # An ordinary application sink failure rolls back its output
                # and position together, even after the verified read closed.
                with self.assertRaisesRegex(IOError, "application output unavailable"):
                    dispatcher.consume_member(connect, 0, failed_output,
                                              max_rows=2, max_bytes=4096, max_pages=1)
                with sqlite3.connect(database) as connection:
                    self.assertEqual(connection.execute("SELECT count(*) FROM outputs").fetchone(), (0,))
                    self.assertEqual(connection.execute(
                        "SELECT token, complete FROM dispatch_members WHERE worker = 0").fetchone(),
                        (INITIAL.to_token(), 0))
                connection.close()

                self.assertEqual(consume(0, 1), after_first)
                self.assertTrue(consume(0, 4).exhausted)
                self.assertFalse(dispatcher.complete())
                self.assertTrue(consume(1, 4).exhausted)
                self.assertTrue(dispatcher.complete())
                self.assertTrue(all(batch() is None for batch in previous_page))
                with sqlite3.connect(database) as connection:
                    rows = connection.execute("SELECT member, body FROM outputs ORDER BY member, body").fetchall()
                    self.assertEqual(connection.execute("SELECT complete FROM dispatch_metadata").fetchone()[0], 1)
                    assignments = connection.execute("SELECT worker, complete FROM dispatch_members ORDER BY ordinal").fetchall()
                    self.assertEqual(assignments, [(0, 1), (1, 1)])
                connection.close()
                self.assertEqual(rows, [(INITIAL.member_id, "row-13"), (INITIAL.member_id, "row-2"),
                                        (INITIAL.member_id, "row-8"), (second.member_id, "row-19"),
                                        (second.member_id, "row-4")])
                self.assertEqual(server.calls, [b"first-1", b"first-1", b"first-2", b"second-1", b"second-2"])
                self.assertEqual(len(factories), 7)  # two metadata calls, five fresh read Clients
                self.assertEqual([event[1] for event in rest.range_observations], ["FINISHED"] * 5)
                self.assertIsNone(consume(1, 4))
                self.assertFalse(any("/qualification/" in event[1] for event in rest.events))
                self.assertEqual(len(factories), 7)  # exhausted means no additional network work
        finally:
            rest.close()
            server.shutdown()
            thread.join()

    def test_external_dispatcher_empty_inventory_finishes_metadata_only(self):
        server = _Flight([], WIRE)
        thread = Thread(target=server.serve)
        thread.start()
        rest = FixtureRest(server)
        try:
            manifest = SnapshotDatasetManifest("lake", "training", "samples", 7, "a" * 64,
                                               "c" * 64, ("body",), rest.retention,
                                               (DatasetSourceVersion("lake.raw.events", "ICEBERG", "9"),
                                                DatasetSourceVersion("lake.raw.samples", "LANCE", "1")),
                                               DatasetPhysicalRead("source-occurrence-locator-v1", INITIAL.plan_sha256, 2))
            rest.physical_member_pages = [
                {"manifestSha256": manifest.manifest_sha256, "planSha256": INITIAL.plan_sha256,
                 "checkpointTokens": [], "nextMemberId": None},
            ]
            with TemporaryDirectory() as directory:
                database = Path(directory) / "empty.db"
                dispatcher = PhysicalDatasetDispatch(database, manifest, SCHEMA, 2)
                self.assertTrue(dispatcher.discover_page(rest.client, limit=1))
                reopened = PhysicalDatasetDispatch(database, manifest, SCHEMA, 2)
                self.assertFalse(reopened.discover_page(rest.client, limit=1))
                self.assertTrue(reopened.complete())
                self.assertIsNone(reopened.consume_member(rest.client, 0,
                    lambda *_: self.fail("Empty inventory cannot produce an output"),
                    max_rows=2, max_bytes=4096, max_pages=1))
                with sqlite3.connect(database) as connection:
                    self.assertEqual(connection.execute(
                        "SELECT plan, cursor, ordinal, complete FROM dispatch_metadata").fetchone(),
                        (INITIAL.plan_sha256, None, 0, 1))
                    self.assertEqual(connection.execute("SELECT count(*) FROM dispatch_members").fetchone(), (0,))
                connection.close()
                self.assertEqual(len(rest.events), 1)
                self.assertEqual(rest.opened, 0)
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
                checks = []
                def observe_expiry(expiry):
                    _check_expiry(expiry)
                    checks.append((expiry, tuple(rest.events)))
                with patch("pangrova._dataset_locator._check_expiry", side_effect=observe_expiry):
                    confirmed = read_and_confirm_physical_page(client, manifest, initial, SCHEMA, 3, 4096, commit)
                self.assertEqual(len(checks), 3)
                self.assertEqual(checks[-1][0], _epoch_ms(rest.read_expiry, "read expiry"))
                self.assertIn(("DELETE", "/v1/training-datasets/reads/fixture-snapshot"), checks[-1][1])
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

    def test_public_metadata_and_multi_page_callback_each_use_one_actual_tls_deadline(self):
        tls = Path(__file__).resolve().parents[3] / (
            "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls")
        cert, key = tls / "localhost-cert.pem", tls / "localhost-key.pem"

        class PageFlight(flight.FlightServerBase):
            def __init__(self):
                super().__init__("grpc+tls://127.0.0.1:0",
                                 tls_certificates=[(cert.read_bytes(), key.read_bytes())])
                self.pages = {b"page-1": [2, 5], b"page-2": [9]}
                self.calls = []

            def do_get(self, context, ticket):
                self.calls.append(ticket.ticket)
                return flight.RecordBatchStream(pa.Table.from_batches(
                    [_batch(self.pages[ticket.ticket])], schema=WIRE))

        server = PageFlight()
        thread = Thread(target=server.serve)
        thread.start()
        rest = FixtureRest(server, tls=(str(cert), str(key)))
        try:
            manifest = SnapshotDatasetManifest(
                "lake", "training", "samples", 7, "a" * 64, "c" * 64, ("body",), rest.retention,
                (DatasetSourceVersion("lake.raw.samples", "ICEBERG", "1"),
                 DatasetSourceVersion("media.raw.frames", "LANCE", "7")),
                DatasetPhysicalRead("source-occurrence-locator-v1", INITIAL.plan_sha256, 64))
            other = LocatorCheckpoint(INITIAL.plan_sha256, "c" * 64)
            fixture = CoordinatorFixture()
            replies = [
                {"manifestSha256": manifest.manifest_sha256, "planSha256": INITIAL.plan_sha256,
                 "checkpointTokens": [INITIAL.to_token()], "nextMemberId": INITIAL.member_id},
                {"manifestSha256": manifest.manifest_sha256, "planSha256": INITIAL.plan_sha256,
                 "checkpointTokens": [other.to_token()], "nextMemberId": None},
            ]
            fixture.override = lambda method, path, body: (200, replies.pop(0))
            deadlines = []
            cleanup = []

            def observe_client(client):
                request = client._request_json_at
                open_result = client.open_result

                def observed_request(transport, method, path, **kwargs):
                    if method == "POST" or (method == "GET" and path.startswith("/v1/query/")):
                        self.assertIsNotNone(kwargs.get("timeout"))
                        deadlines.append(monotonic() + kwargs["timeout"])
                    if method == "DELETE":
                        cleanup.append(kwargs.get("timeout"))
                    return request(transport, method, path, **kwargs)

                def observed_result(endpoint, *, timeout=None):
                    self.assertIsNotNone(timeout)
                    deadlines.append(monotonic() + timeout)
                    return open_result(endpoint, timeout=timeout)

                client._request_json_at = observed_request
                client.open_result = observed_result
                return client

            with coordinator(fixture, (str(cert), str(key))) as url:
                def metadata_client():
                    return observe_client(Client(url, ca_file=str(cert), token="ordinary-token"))

                figures = list(iter_physical_dataset_members(metadata_client, manifest, limit=1, timeout=15))
                self.assertEqual([member for page in figures for member in page.starts], [INITIAL, other])
                self.assertEqual(len(deadlines), 2)
                self.assertLess(max(deadlines) - min(deadlines), .2)
            deadlines.clear()

            second = LocatorCheckpoint(INITIAL.plan_sha256, INITIAL.member_id, 5)
            for index, (before, ticket) in enumerate(((INITIAL, "page-1"), (second, "page-2")), start=1):
                read_id = f"fixture-read-{index}"
                endpoint = {"host": "localhost", "port": server.port, "ticket": ticket, "protocol": "grpc+tls"}
                rest.range_endpoints[read_id] = endpoint
                rest.physical_pages.append({"read": {
                    "manifestSha256": manifest.manifest_sha256, "readId": read_id,
                    "admissionDeadlineEpochMs": rest.read_expiry, "resultEndpoint": endpoint},
                    "scope": {"catalog": manifest.catalog, "schema": manifest.schema, "name": manifest.name,
                              "version": manifest.version, "schemaSha256": manifest.schema_sha256,
                              "columns": list(manifest.columns), "checkpointToken": before.to_token(),
                              "maxRows": 2}})
            observed = []
            confirmed = []

            def commit(before, batches, candidate):
                # The ordinary application owner advances only after exact read close.
                expected_read = "/v1/training-datasets/reads/fixture-read-" + str(len(confirmed) + 1)
                self.assertIn(("DELETE", expected_read), rest.events)
                self.assertEqual(before, confirmed[-1] if confirmed else INITIAL)
                observed.extend(value for batch in batches for value in batch.column(0).to_pylist())
                confirmed.append(candidate)

            end = consume_physical_dataset_member(
                lambda: observe_client(rest.client("ordinary-token")), manifest, INITIAL, SCHEMA,
                max_rows=2, max_bytes=4096, max_pages=3, commit=commit, timeout=15)
            self.assertEqual(observed, ["row-2", "row-5", "row-9"])
            self.assertEqual(confirmed, [second, end])
            self.assertEqual(end, LocatorCheckpoint(INITIAL.plan_sha256, INITIAL.member_id, 9, True))
            self.assertEqual(server.calls, [b"page-1", b"page-2"])
            self.assertEqual(len(deadlines), 6)
            self.assertLess(max(deadlines) - min(deadlines), .2)
            self.assertEqual(cleanup, [None, None])
        finally:
            rest.close()
            server.shutdown()
            thread.join()

    def test_public_physical_page_streams_large_draft_before_confirmed_eof_and_close(self):
        for stop_early in (False, True):
            with self.subTest(stop_early=stop_early), TemporaryDirectory() as directory:
                self._verify_public_draft(Path(directory), stop_early)

    def _verify_public_draft(self, directory, stop_early):
        tls = Path(__file__).resolve().parents[3] / (
            "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls")
        cert, key = tls / "localhost-cert.pem", tls / "localhost-key.pem"
        schema = pa.schema([pa.field("payload", pa.binary(), metadata={b"unit": b"bytes"})],
                           metadata={b"dataset": b"multimodal"})
        wire = _wire(schema)
        positions, size = [2, 5, 9, 12, 16], 8 * 1024 * 1024
        server = _LargePhysicalFlight((cert.read_bytes(), key.read_bytes()), wire, positions, size)
        thread = Thread(target=server.serve, daemon=True)
        thread.start()
        rest = FixtureRest(server, tls=(str(cert), str(key)))
        try:
            manifest = SnapshotDatasetManifest("lake", "training", "samples", 7, "a" * 64,
                                               "c" * 64, ("payload",), rest.retention,
                                               (DatasetSourceVersion("lake.raw.samples", "ICEBERG", "1"),
                                                DatasetSourceVersion("media.raw.frames", "LANCE", "7")),
                                               DatasetPhysicalRead("source-occurrence-locator-v1",
                                                                   INITIAL.plan_sha256, 64))
            rest.physical_pages = [{"read": {
                "manifestSha256": manifest.manifest_sha256, "readId": "fixture-snapshot",
                "admissionDeadlineEpochMs": rest.read_expiry,
                "resultEndpoint": {"host": "localhost", "port": server.port,
                                   "ticket": "admitted", "protocol": "grpc+tls"}},
                "scope": {"catalog": manifest.catalog, "schema": manifest.schema, "name": manifest.name,
                          "version": manifest.version, "schemaSha256": manifest.schema_sha256,
                          "columns": list(schema.names), "checkpointToken": INITIAL.to_token(),
                          "maxRows": 8}}]
            test = self
            checkpoint = directory / "checkpoint"
            checkpoint.write_text(INITIAL.to_token())
            path = directory / "uncommitted.arrow"
            batch_refs = []
            observed = []
            with open(path, "wb") as output, pa.ipc.new_stream(output, schema) as writer:
                class Draft:
                    def schema(self, observed_schema):
                        test.assertTrue(observed_schema.equals(schema, check_metadata=True))

                    def append(self, batch):
                        # The SDK must not keep the previous page batches alive.
                        test.assertTrue(all(reference() is None for reference in batch_refs))
                        batch_refs.append(ref(batch))
                        test.assertFalse(any(event[0] == "GET" and
                                            event[1].startswith("/v1/query/fixture-snapshot/state")
                                            for event in rest.events))
                        test.assertNotIn(("DELETE", "/v1/training-datasets/reads/fixture-snapshot"), rest.events)
                        observed.append(batch.num_rows)
                        writer.write_batch(batch)
                        if stop_early and len(observed) == 2:
                            raise RuntimeError("caller abandoned draft")

                with rest.client("ordinary-token") as client:
                    if stop_early:
                        with self.assertRaisesRegex(RuntimeError, "caller abandoned"):
                            read_physical_dataset_page(client, manifest, INITIAL, schema, Draft(),
                                                       max_rows=8, max_bytes=64 * 1024 * 1024, timeout=30)
                    else:
                        result = read_physical_dataset_page(client, manifest, INITIAL, schema, Draft(),
                                                            max_rows=8, max_bytes=64 * 1024 * 1024, timeout=30)
                        self.assertEqual(result.row_count, len(positions))
                        self.assertEqual(result.checkpoint,
                                         LocatorCheckpoint(INITIAL.plan_sha256, INITIAL.member_id, positions[-1], True))
                        self.assertTrue(any(event[0] == "GET" and
                                            event[1].startswith("/v1/query/fixture-snapshot/state")
                                            for event in rest.events))
                        self.assertFalse(output.closed)
                        self.assertEqual(checkpoint.read_text(), INITIAL.to_token())
                self.assertEqual(rest.events.count(("DELETE", "/v1/training-datasets/reads/fixture-snapshot")), 1)
                self.assertEqual(checkpoint.read_text(), INITIAL.to_token())
            if not stop_early:
                self.assertGreater(path.stat().st_size, 40 * 1024 * 1024)
                with pa.ipc.open_stream(path) as reader:
                    self.assertTrue(reader.schema.equals(schema, check_metadata=True))
                    for position, batch in zip(positions, reader):
                        self.assertEqual(sha256(batch.column(0)[0].as_py()).hexdigest(),
                                         sha256(bytes([position % 251]) * size).hexdigest())
                self.assertEqual(observed, [1] * len(positions))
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

    def test_requires_exact_transport_ordinals_even_on_empty_pages(self):
        for index, metadata in [(0, None), (1, None), (1, {b"pangrova:result:ordinal": b"0"}),
                                (0, {b"pangrova:result:ordinal": b"00"}),
                                (1, {b"pangrova:result:ordinal": b"1", b"unknown": b"value"})]:
            wrong = WIRE.set(index, WIRE[index].with_metadata(metadata))
            with self.assertRaisesRegex(DatasetReadError, "admitted schema"):
                self._read([], wire=wrong)
        result = self._read([_batch([4])])
        self.assertTrue(result.batches[0].schema.equals(SCHEMA, check_metadata=True))

    def test_rejects_unqualified_arrow_schema_and_replayed_checkpoint_boundary(self):
        wrong = WIRE.set(0, WIRE[0].with_type(pa.string()))
        wrong_batch = pa.record_batch([pa.array(["5"]), pa.array(["body"])], schema=wrong)
        with self.assertRaisesRegex(DatasetReadError, "admitted schema"):
            self._read([wrong_batch], wire=wrong)
        checkpoint = LocatorCheckpoint("a" * 64, "b" * 64, 7)
        with self.assertRaisesRegex(DatasetReadError, "strictly advancing"):
            self._read([_batch([7, 9])], checkpoint)
        self.assertEqual(checkpoint.confirmed_position, 7)



if __name__ == "__main__":
    unittest.main()
