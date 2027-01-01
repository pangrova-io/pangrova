"""Local wire-level HTTP + actual PyArrow Flight transport checks."""

from contextlib import contextmanager
from decimal import Decimal
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from pathlib import Path
import threading
from time import sleep
import unittest

import pyarrow as pa
import pyarrow.flight as flight

from pangrova import (CatalogCollectionLimits, Client, ExtendedColumnDescription, PangrovaError,
                      ProtocolError, QueryError, ResultEndpoint)
from pangrova.catalog import ExtendedColumnDescription as CatalogExtendedColumnDescription
from test_client import CoordinatorFixture, coordinator


class FlightFixture(flight.FlightServerBase):
    def __init__(self, tls: tuple[bytes, bytes] | None = None):
        if tls is None:
            super().__init__("grpc://127.0.0.1:0")
        else:
            super().__init__("grpc+tls://127.0.0.1:0", tls_certificates=[tls])
        self.eof = threading.Event()
        self.tickets = []
        self.schema = pa.schema([("id", pa.int64())])
        self.batches = [pa.record_batch([pa.array([1, 2])], schema=self.schema),
                        pa.record_batch([pa.array([3])], schema=self.schema)]

    def do_get(self, context, ticket):
        self.tickets.append(ticket.ticket)
        def batches():
            yield from self.batches
            self.eof.set()
        return flight.GeneratorStream(self.schema, batches())


class DelayedAdmissionFlightFixture(FlightFixture):
    def __init__(self):
        super().__init__()
        self.entered = threading.Event()
        self.admit = threading.Event()

    def do_get(self, context, ticket):
        self.entered.set()
        if not self.admit.wait(5):
            raise flight.FlightTimedOutError("fixture admission not released")
        return super().do_get(context, ticket)


class PausedProducerFlightFixture(FlightFixture):
    def __init__(self):
        super().__init__()
        self.waiting = threading.Event()
        self.cancelled = threading.Event()
        self.release = threading.Event()

    def do_get(self, context, ticket):
        self.tickets.append(ticket.ticket)

        def batches():
            yield self.batches[0]
            self.waiting.set()
            # A bounded fixture wait, so failed tests cannot hang server
            # shutdown. Observe actual Flight RPC cancellation separately
            # from the fact that the client stopped returning batches.
            try:
                while not self.release.wait(0.01):
                    if context.is_cancelled():
                        self.cancelled.set()
                        return
                if not context.is_cancelled():
                    yield self.batches[1]
            finally:
                if context.is_cancelled():
                    self.cancelled.set()

        return flight.GeneratorStream(self.schema, batches())


@contextmanager
def result_server(tls=None):
    server = FlightFixture(tls)
    try:
        yield server
    finally:
        server.shutdown()


def streaming_status(fixture, server, failed=False):
    status = fixture.status()
    status.update({"state": ("FAILED" if failed else "FINISHED") if server.eof.is_set() else "RUNNING",
                   "result_disposition": "STREAM",
                   "version": 2 if server.eof.is_set() else 1,
                   "drained": server.eof.is_set(),
                   "result_endpoint": {"host": "127.0.0.1", "port": server.port,
                                       "ticket": "opaque-ticket", "protocol": "grpc"}})
    if failed and server.eof.is_set():
        status["error"] = {"error_code": "QUERY_FAILED", "message": "fixture terminal failure"}
    return status


class FlightTest(unittest.TestCase):
    def test_retained_exhausted_stream_releases_rpc_and_preserves_arrow_batches(self):
        with result_server() as server, Client("http://127.0.0.1:1", allow_insecure=True) as client:
            endpoint = ResultEndpoint("127.0.0.1", server.port, "opaque-ticket", "grpc")
            stream = client.open_result(endpoint, timeout=5.0)
            batches = list(stream)
            self.assertTrue(stream.eof)
            self.assertIsNone(stream._reader)
            self.assertIsNone(stream._client)
            self.assertIsNone(stream._on_close)
            self.assertEqual(client._streams, set())
            stream.close()
            self.assertEqual(list(stream), [])
        self.assertEqual(pa.Table.from_batches(batches, schema=stream.schema).column(0).to_pylist(), [1, 2, 3])

    def test_close_during_pending_flight_admission_cannot_resurrect_reader(self):
        server = DelayedAdmissionFlightFixture()
        client = Client("http://127.0.0.1:1", allow_insecure=True)
        endpoint = ResultEndpoint("127.0.0.1", server.port, "delayed-admission", "grpc")
        try:
            with ThreadPoolExecutor(max_workers=1) as opener:
                pending = opener.submit(client.open_result, endpoint, timeout=4.0)
                try:
                    self.assertTrue(server.entered.wait(2))
                    # PyArrow 20 does not expose the FlightStreamReader until
                    # DoGet has received its schema. Closing the owner must
                    # prevent later successful adoption, not assume this
                    # pending native RPC was already cancelled.
                    client.close()
                    self.assertEqual(client._streams, set())
                finally:
                    server.admit.set()
                try:
                    leaked = pending.result(timeout=5)
                except PangrovaError as error:
                    self.assertIn("closed", str(error).lower())
                else:
                    leaked.close()
                    self.fail("A pending Flight reader escaped its closed Client")
                self.assertEqual(client._streams, set())
                client.close()
                self.assertEqual(client._streams, set())
        finally:
            server.admit.set()
            client.close()
            server.shutdown()

    def test_client_close_interrupts_real_blocked_flight_reader_without_eof(self):
        server = PausedProducerFlightFixture()
        client = Client("http://127.0.0.1:1", allow_insecure=True)
        endpoint = ResultEndpoint("127.0.0.1", server.port, "abandoned-producer", "grpc")
        try:
            stream = client.open_result(endpoint, timeout=5.0)
            self.assertEqual(next(stream).column(0).to_pylist(), [1, 2])
            self.assertTrue(server.waiting.wait(2))
            with ThreadPoolExecutor(max_workers=1) as consumer:
                pending = consumer.submit(next, stream)
                with self.assertRaises(FutureTimeout):
                    pending.result(timeout=0.1)
                client.close()
                with self.assertRaises((PangrovaError, flight.FlightCancelledError)):
                    pending.result(timeout=2)
                self.assertTrue(server.cancelled.wait(2))
            self.assertFalse(stream.eof)
            self.assertIsNone(stream._reader)
            self.assertIsNone(stream._client)
            self.assertEqual(client._streams, set())
            with self.assertRaises(PangrovaError):
                next(stream)
        finally:
            server.release.set()
            client.close()
            server.shutdown()

    def test_full_precision_decimal_parameters_round_trip_real_arrow_without_integer_demotion(self):
        fixture = CoordinatorFixture()
        whole = Decimal("99999999999999999999999999999999999999")
        fractional = Decimal("1E-38")
        with result_server() as server:
            server.schema = pa.schema([("wide", pa.decimal128(38, 0)),
                                       ("fractional", pa.decimal128(38, 38))])
            server.batches = [pa.record_batch([
                pa.array([whole], type=server.schema.field("wide").type),
                pa.array([fractional], type=server.schema.field("fractional").type),
            ], schema=server.schema)]

            def response(method, path, body):
                if path == "/v1/query/submit":
                    # The Java planner test separately compiles these genuine
                    # canonical lexemes into the corresponding Substrait type.
                    return 200, fixture.receipt(body)
                return 200, streaming_status(fixture, server)

            fixture.override = response
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                for invalid in [Decimal("1E-39"), 10 ** 38]:
                    with self.assertRaises(ValueError):
                        client.submit("SELECT ?", [invalid])
                self.assertEqual(fixture.requests, [])
                with client.submit("SELECT ? AS wide, ? AS fractional",
                                   [whole, fractional]) as query, query.batches() as batches:
                    self.assertEqual(batches.schema, server.schema)
                    batch = next(batches)
                    self.assertEqual(batch.column(0).to_pylist(), [whole])
                    self.assertEqual(batch.column(1).to_pylist(), [fractional])
                    with self.assertRaises(StopIteration):
                        next(batches)
                    self.assertEqual(batches.terminal_status.state, "FINISHED")
                self.assertEqual(fixture.requests[0][3]["query"],
                                 "SELECT  " + str(whole) + "E+0  AS wide,  1E-38  AS fractional")
                self.assertEqual(client._streams, set())

    def test_query_stream_consumes_batches_then_confirms_terminal(self):
        fixture = CoordinatorFixture()
        with result_server() as server:
            def response(method, path, body):
                if path == "/v1/query/submit":
                    return 200, fixture.receipt(body)
                return 200, streaming_status(fixture, server)
            fixture.override = response
            with coordinator(fixture) as url, Client(url, token="token", allow_insecure=True) as client:
                query = client.submit("SELECT id FROM table")
                with query.batches() as batches:
                    self.assertEqual(batches.schema, server.schema)
                    self.assertEqual([b.column(0).to_pylist() for b in batches], [[1, 2], [3]])
                    self.assertEqual(batches.terminal_status.state, "FINISHED")
                self.assertEqual(server.tickets, [b"opaque-ticket"])
                self.assertEqual(client._streams, set())
                with self.assertRaises(PangrovaError):
                    query.batches()
        self.assertTrue(any("until=RESULT_OR_TERMINAL" in p for _, p, _, _ in fixture.requests))
        self.assertTrue(any("until=TERMINAL" in p for _, p, _, _ in fixture.requests))

    def test_terminal_failure_after_flight_eof_is_not_success(self):
        fixture = CoordinatorFixture()
        with result_server() as server:
            # Flight production can complete before the Coordinator sees the
            # completion. Publish terminal failure only when the client asks
            # for terminal status after reading the actual transport EOF.
            def response(method, path, body):
                if path == "/v1/query/submit":
                    return 200, fixture.receipt(body)
                if "until=TERMINAL" in path:
                    return 200, streaming_status(fixture, server, failed=True)
                status = streaming_status(fixture, server)
                status["state"] = "RUNNING"
                status["version"] = 1
                status["drained"] = False
                return 200, status
            fixture.override = response
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                query = client.submit("SELECT id FROM table")
                with query.batches() as stream:
                    self.assertEqual(next(stream).column(0).to_pylist(), [1, 2])
                    self.assertEqual(next(stream).column(0).to_pylist(), [3])
                    with self.assertRaises(QueryError) as ctx:
                        next(stream)
                    self.assertEqual(ctx.exception.state, "FAILED")
                    self.assertIsNone(stream.terminal_status)

    def test_early_close_never_claims_query_success(self):
        fixture = CoordinatorFixture()
        with result_server() as server:
            fixture.override = lambda method, path, body: (
                (200, fixture.receipt(body)) if path == "/v1/query/submit"
                else (200, streaming_status(fixture, server)))
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                query = client.submit("SELECT id FROM table")
                with query.batches() as stream:
                    self.assertEqual(next(stream).num_rows, 2)
                self.assertIsNone(stream.terminal_status)
                self.assertEqual(client._streams, set())
        self.assertFalse(any("until=TERMINAL" in p for _, p, _, _ in fixture.requests))

    def test_recovered_acceptance_stream_cannot_reopen_stale_ticket(self):
        fixture = CoordinatorFixture()
        with result_server() as server:
            receipt = fixture.receipt(None) | {"state": "RUNNING", "result_disposition": "STREAM",
                "result_endpoint": {"host": "127.0.0.1", "port": server.port,
                                    "ticket": "old-ticket", "protocol": "grpc"}}
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                query = client.resume_query(receipt)
                self.assertEqual(query.recover().disposition, "UNAVAILABLE")
                with self.assertRaisesRegex(PangrovaError, "unavailable"):
                    query.batches()
            self.assertEqual(server.tickets, [])

    def test_application_pause_obeys_query_deadline_and_closes(self):
        fixture = CoordinatorFixture()
        with result_server() as server:
            fixture.override = lambda method, path, body: (
                (200, fixture.receipt(body)) if path == "/v1/query/submit"
                else (200, streaming_status(fixture, server)))
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                with client.submit("SELECT id").batches(timeout=0.4) as stream:
                    next(stream)
                    sleep(0.45)
                    with self.assertRaises(TimeoutError):
                        next(stream)
                    self.assertIsNone(stream.terminal_status)
                    self.assertEqual(client._streams, set())

    def test_flight_receive_frame_and_batch_bounds(self):
        with result_server() as server:
            server.schema = pa.schema([("payload", pa.binary())])
            server.batches = [pa.record_batch([pa.array([b"x" * (256 * 1024)])], schema=server.schema)]
            endpoint = ResultEndpoint("127.0.0.1", server.port, "large-ticket", "grpc")
            with Client("http://127.0.0.1:1", allow_insecure=True, max_flight_message_bytes=32 * 1024) as client:
                with self.assertRaisesRegex(Exception, "(?i)(larger|size|limit|received message)"):
                    with client.open_result(endpoint) as stream:
                        next(stream)
                self.assertEqual(client._streams, set())
            with Client("http://127.0.0.1:1", allow_insecure=True, max_batch_bytes=1024) as client:
                with self.assertRaisesRegex(ProtocolError, "row or retained-byte limit"):
                    with client.open_result(endpoint) as stream:
                        next(stream)
                self.assertEqual(client._streams, set())

    def test_managed_query_context_closes_stream_and_requests_cancel(self):
        fixture = CoordinatorFixture()
        with result_server() as server:
            def response(method, path, body):
                if path == "/v1/query/submit":
                    return 200, fixture.receipt(body)
                if path.endswith("/cancel"):
                    return 202, {"query_id": fixture.query_id, "outcome": "CANCEL_ACCEPTED", "cancelled": True}
                return 200, streaming_status(fixture, server)
            fixture.override = response
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                with client.submit("SELECT id") as query:
                    batches = query.batches()
                    self.assertEqual(next(batches).num_rows, 2)
                self.assertEqual(client._streams, set())
                self.assertIsNone(batches.terminal_status)
                self.assertEqual(fixture.requests[-1][1], "/v1/query/query-123/cancel")

    def test_sql_file_example_writes_actual_arrow_and_success_receipt(self):
        import importlib.util
        import hashlib
        import json
        import tempfile
        fixture = CoordinatorFixture()
        root = Path(__file__).resolve().parents[3]
        spec = importlib.util.spec_from_file_location("execute_sql_example", root / "examples/python/execute_sql.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        with result_server() as server, tempfile.TemporaryDirectory() as temp:
            fixture.override = lambda method, path, body: (
                (200, fixture.receipt(body)) if path == "/v1/query/submit"
                else (200, streaming_status(fixture, server)))
            source, output, receipt = (Path(temp) / name for name in ("query.sql", "result.arrow", "receipt.json"))
            source.write_text("SELECT id FROM table", encoding="utf-8")
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                actual = module.execute(client, source, output, receipt)
                with output.open("rb") as payload, pa.ipc.open_stream(payload) as batches:
                    self.assertEqual([x for batch in batches for x in batch.column("id").to_pylist()], [1, 2, 3])
                self.assertEqual(json.loads(receipt.read_text()), actual)
                self.assertEqual(actual["sqlSha256"], hashlib.sha256(source.read_bytes()).hexdigest())
                self.assertTrue(actual["resultConsumed"])
                previous = len(fixture.requests)
                with self.assertRaises(FileExistsError):
                    module.execute(client, source, output, receipt)
                self.assertEqual(len(fixture.requests), previous)

    def test_independent_range_transport_releases_client_resources(self):
        with result_server() as server:
            endpoint = ResultEndpoint("127.0.0.1", server.port, "range-ticket", "grpc")
            with Client("http://127.0.0.1:1", allow_insecure=True) as client:
                with client.open_result(endpoint) as stream:
                    self.assertEqual(sum(b.num_rows for b in stream), 3)
                    self.assertTrue(stream.eof)
            self.assertEqual(server.tickets, [b"range-ticket"])

    def test_flight_tls_uses_independent_trust_root(self):
        root = Path(__file__).resolve().parents[3]
        tls = root / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
        cert, key = tls / "localhost-cert.pem", tls / "localhost-key.pem"
        with result_server((cert.read_bytes(), key.read_bytes())) as server:
            endpoint = ResultEndpoint("localhost", server.port, "tls-ticket", "grpc+tls")
            with Client("https://localhost:1", flight_ca_file=str(cert)) as client:
                with client.open_result(endpoint) as stream:
                    self.assertEqual(sum(batch.num_rows for batch in stream), 3)
            self.assertEqual(server.tickets, [b"tls-ticket"])

    def test_public_metadata_helpers_and_patterns_use_sql_and_arrow(self):
        fixture = CoordinatorFixture()
        # SHOW INDEXES has a fixed native descriptor schema, unlike connector-defined metadata.
        index_descriptor = {
            "index_name": "index", "index_type": "VECTOR", "columns": "embedding", "state": "ACTIVE",
            "stale_reason": None, "created_at": "2026-12-01T00:00:00Z", "algorithm": "HNSW",
            "metric": "COSINE", "index_id": "id", "generation": 3, "build_snapshot_id": None,
            "last_indexed_snapshot_id": None, "updated_at": "2026-12-01T00:00:00Z",
        }
        with result_server() as server:
            expected = {
                'SHOW SCHEMAS IN "lake"': {"schema_name": ["raw", "research", "other"]},
                'SHOW TABLES IN "lake"."raw"': {"table_name": ["sample_1", "sampleX1", "other"]},
                'DESCRIBE TABLE "lake"."raw"."sample_1"': {"column_name": ["id", "feature", "label"],
                                                         "data_type": ["BIGINT", "DOUBLE", "VARCHAR"]},
                'SHOW STAGES IN "lake"."raw"': {"name": ["landing"]},
                'SHOW VOLUMES FROM "lake"."raw"': {"name": ["managed"]},
                'SHOW VIEWS FROM "lake"."raw"': {"name": ["view"]},
                'DESCRIBE CATALOG "lake"': {"name": ["lake"]},
                'DESCRIBE STAGE "lake"."raw"."landing"': {"name": ["landing"]},
                'DESCRIBE VOLUME "lake"."raw"."managed"': {"name": ["managed"]},
                'SHOW SNAPSHOTS FROM "lake"."raw"."sample_1"': {"snapshot_id": [7]},
                'SHOW FILES FROM "lake"."raw"."sample_1"': {"path": ["file"]},
                'SHOW MANIFESTS FROM "lake"."raw"."sample_1"': {"path": ["manifest"]},
                'SHOW INDEXES FROM "lake"."raw"."sample_1"': {
                    name: pa.array([value], type=pa.int32() if name == "generation" else pa.string())
                    for name, value in index_descriptor.items()},
                'SHOW PARTITIONS FROM "lake"."raw"."sample_1"': {"partition": ["part"]},
                'SHOW TABLE CONTROLS FROM "lake"."raw"': {"table_name": ["sample_1"]},
                'SHOW STREAMS': {"name": ["stream"]},
                'DESCRIBE STREAM "stream"': {"stream_name": ["stream"], "target_kind": ["EVENT_TABLE"],
                                             "event_worker_capacity": ["BACKPRESSURED"]},
                'SHOW BRANCHES ON "lake"."raw"."sample_1"': {"name": ["main"]},
                'SHOW TAGS ON "lake"."raw"."sample_1"': {"name": ["stable"]},
            }
            def response(method, path, body):
                if path == "/v1/query/submit":
                    batch = pa.record_batch(expected[body["query"]])
                    server.schema, server.batches = batch.schema, [batch]
                    server.eof.clear()
                    return 200, fixture.receipt(body)
                return 200, streaming_status(fixture, server)
            fixture.override = response
            ns = ("lake", "raw")
            table = (*ns, "sample_1")
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                self.assertEqual(client.list_schemas("lake", pattern="r%"), ["raw", "research"])
                self.assertEqual(client.list_tables(ns, table_pattern=r"sample\_1"), [(ns, "sample_1")])
                self.assertEqual(client.list_columns(ns, "sample_1", pattern="f%"), [{"column_name": "feature", "data_type": "DOUBLE"}])
                self.assertEqual(client.list_stages(ns), [{"name": "landing"}])
                self.assertEqual(client.list_volumes(ns), [{"name": "managed"}])
                self.assertEqual(client.list_views(ns), [{"name": "view"}])
                self.assertEqual(client.describe_catalog("lake"), [{"name": "lake"}])
                self.assertEqual(client.describe_stage((*ns, "landing")), [{"name": "landing"}])
                self.assertEqual(client.describe_volume((*ns, "managed")), [{"name": "managed"}])
                self.assertEqual(client.list_snapshots(table), [{"snapshot_id": 7}])
                self.assertEqual(client.list_data_files(table), [{"path": "file"}])
                self.assertEqual(client.list_manifests(table), [{"path": "manifest"}])
                self.assertEqual(client.list_indexes(table), [index_descriptor])
                self.assertEqual(client.list_partitions(table), [{"partition": "part"}])
                self.assertEqual(client.list_table_controls(ns), [{"table_name": "sample_1"}])
                self.assertEqual(client.list_streams(), [{"name": "stream"}])
                self.assertEqual(client.describe_stream("stream"), [
                    {"stream_name": "stream", "target_kind": "EVENT_TABLE", "event_worker_capacity": "BACKPRESSURED"}
                ])
                self.assertEqual(client.list_branches(table), [{"name": "main"}])
                self.assertEqual(client.list_tags(table), [{"name": "stable"}])
        self.assertEqual(len(server.tickets), len(expected))

    def test_extended_description_preserves_legacy_and_requires_exact_result_schema(self):
        fixture = CoordinatorFixture()
        with result_server() as server:
            legacy = pa.record_batch({"column_name": ["id", "media"], "data_type": ["BIGINT", "STRUCT"]})
            extended = pa.record_batch({"column_name": ["id", "media", "reference", "plain", "label"],
                "data_type": ["BIGINT", "STRUCT", "STRUCT", "STRUCT", "VARCHAR"],
                "file_storage": pa.array([None, "MANAGED", "EXTERNAL", None, None], type=pa.string()),
                "write_default": pa.array(["42", None, None, None, ""], type=pa.string())})
            all_null = pa.record_batch({"column_name": ["id"], "data_type": ["BIGINT"],
                "file_storage": pa.array([None], type=pa.string()),
                "write_default": pa.array([None], type=pa.string())})
            invalid_mode = pa.record_batch({"column_name": ["id"], "data_type": ["BIGINT"],
                "file_storage": pa.array(["UNKNOWN"], type=pa.string()),
                "write_default": pa.array([None], type=pa.string())})
            invalid_shape = pa.record_batch({"column_name": ["id"], "data_type": ["BIGINT"],
                "file_storage": pa.array(["MANAGED"], type=pa.string()),
                "write_default": pa.array([None], type=pa.string())})
            invalid_type = pa.record_batch({"column_name": ["id"], "data_type": ["BIGINT"],
                "file_storage": pa.array([None], type=pa.int64()),
                "write_default": pa.array([None], type=pa.string())})
            empty_wrong_schema = pa.record_batch({"column_name": pa.array([], type=pa.string()),
                "data_type": pa.array([], type=pa.string())})
            replies = iter([legacy, extended, all_null, invalid_mode, invalid_shape, invalid_type, empty_wrong_schema])
            requests = []
            cancelled = []
            def response(method, path, body):
                if path == "/v1/query/submit":
                    requests.append(body["query"])
                    batch = next(replies)
                    server.schema, server.batches = batch.schema, [batch]
                    server.eof.clear()
                    return 200, fixture.receipt(body)
                if path.endswith("/cancel"):
                    cancelled.append(path)
                    status, accepted, outcome = fixture.cancel_outcome
                    return status, {"query_id": fixture.query_id, "cancelled": accepted, "outcome": outcome}
                return 200, streaming_status(fixture, server)
            fixture.override = response
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                ns = ("lake", "raw")
                self.assertEqual(client.describe_table(ns, "sample"), legacy.to_pylist())
                self.assertEqual(client.describe_table_extended(ns, "sample"), extended.to_pylist())
                self.assertEqual(client.describe_table_extended(ns, "sample"), all_null.to_pylist())
                for _ in range(4):
                    with self.assertRaises(ProtocolError):
                        client.describe_table_extended(ns, "sample")
            self.assertEqual(requests, ['DESCRIBE TABLE "lake"."raw"."sample"'] +
                ['DESCRIBE TABLE "lake"."raw"."sample" EXTENDED'] * 6)
            # Both invalid schemas and invalid rows fail during streaming,
            # deliberately abandoning their current managed query before EOF.
            self.assertEqual(len(cancelled), 4)

    def test_extended_catalog_description_has_one_public_schema_owner(self):
        self.assertIs(ExtendedColumnDescription, CatalogExtendedColumnDescription)
        fixture = CoordinatorFixture()
        with result_server() as server:
            batch = pa.record_batch({
                "column_name": ["id", "photo", "source_ref"],
                "data_type": ["BIGINT", "STRUCT", "STRUCT"],
                "file_storage": pa.array([None, "MANAGED", "EXTERNAL"], type=pa.string()),
                "write_default": pa.array(["7", None, None], type=pa.string()),
            })
            server.schema, server.batches = batch.schema, [batch]
            fixture.override = lambda method, path, body: (
                (200, fixture.receipt(body)) if path == "/v1/query/submit"
                else (200, streaming_status(fixture, server)))
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                rows = client.describe_table_extended(("lake", "raw"), "images")
                self.assertEqual(rows, [
                    {"column_name": "id", "data_type": "BIGINT", "file_storage": None, "write_default": "7"},
                    {"column_name": "photo", "data_type": "STRUCT", "file_storage": "MANAGED", "write_default": None},
                    {"column_name": "source_ref", "data_type": "STRUCT", "file_storage": "EXTERNAL",
                     "write_default": None},
                ])
        self.assertEqual(fixture.requests[0][3]["query"], 'DESCRIBE TABLE "lake"."raw"."images" EXTENDED')

    def test_catalog_metadata_uses_sql_and_real_flight(self):
        fixture = CoordinatorFixture()
        with result_server() as server:
            server.schema = pa.schema([("table_name", pa.string())])
            server.batches = [pa.record_batch([pa.array(["first", "second"])], schema=server.schema)]
            fixture.override = lambda method, path, body: (
                (200, fixture.receipt(body)) if path == "/v1/query/submit"
                else (200, streaming_status(fixture, server)))
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                self.assertEqual(client.list_tables(("warehouse", "analytics")),
                                 [(("warehouse", "analytics"), "first"), (("warehouse", "analytics"), "second")])
        self.assertEqual(fixture.requests[0][3]["query"], 'SHOW TABLES IN "warehouse"."analytics"')


class CatalogCursorTest(unittest.TestCase):
    def test_native_catalog_rejects_missing_column_names_without_losing_valid_empty_results(self):
        fixture = CoordinatorFixture()
        with result_server() as server:
            replies = iter([
                (pa.schema([]), []),
                (pa.schema([("", pa.int64())]), [
                    pa.record_batch([pa.array([7], type=pa.int64())], names=[""])]),
                (pa.schema([("snapshot_id", pa.int64())]), []),
            ])
            submitted = []
            cancelled = []

            def response(method, path, body):
                if path == "/v1/query/submit":
                    submitted.append(body["query"])
                    server.schema, server.batches = next(replies)
                    server.eof.clear()
                    return 200, fixture.receipt(body)
                if path.endswith("/cancel"):
                    cancelled.append(path)
                    return 202, {"query_id": fixture.query_id, "cancelled": True, "outcome": "CANCEL_ACCEPTED"}
                return 200, streaming_status(fixture, server)

            fixture.override = response
            table = ("lake", "raw", "items")
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                for invalid_schema in ("zero columns", "unnamed column"):
                    with self.subTest(schema=invalid_schema):
                        with self.assertRaisesRegex(ProtocolError, "missing column names"):
                            client.list_snapshots(table)
                self.assertEqual(client.list_snapshots(table), [])
            self.assertEqual(submitted, ['SHOW SNAPSHOTS FROM "lake"."raw"."items"'] * 3)
            self.assertEqual(len(server.tickets), 3)
            self.assertEqual(len(cancelled), 2)

    def test_large_sparse_metadata_stream_and_bounded_list(self):
        fixture = CoordinatorFixture()
        with result_server() as server:
            schema = pa.schema([("table_name", pa.string())])
            batches = [pa.record_batch([pa.array(
                [f"wanted-{page}"] + [f"ordinary-{page}-{i}" for i in range(1023)])], schema=schema)
                for page in range(16)]
            cancels = []

            def response(method, path, body):
                if path == "/v1/query/submit":
                    server.schema, server.batches = schema, batches
                    server.eof.clear()
                    return 200, fixture.receipt(body)
                if path.endswith("/cancel"):
                    cancels.append(path)
                    return 202, {"query_id": fixture.query_id, "cancelled": True, "outcome": "CANCEL_ACCEPTED"}
                return 200, streaming_status(fixture, server)

            fixture.override = response
            ns = ("lake", "raw")
            with coordinator(fixture) as url, Client(url, allow_insecure=True, max_batch_rows=1024) as client:
                with client.iter_tables(ns, table_pattern="wanted-%") as rows:
                    self.assertEqual(list(rows), [(ns, f"wanted-{page}") for page in range(16)])
                with self.assertRaisesRegex(PangrovaError, "collection limit exceeded"):
                    client.list_tables(ns, limits=CatalogCollectionLimits(max_rows=3))
                with self.assertRaisesRegex(PangrovaError, "collection limit exceeded"):
                    client.list_tables(ns, limits=CatalogCollectionLimits(max_bytes=1))
                self.assertEqual(client._streams, set())
            self.assertEqual(len(server.tickets), 3)
            self.assertEqual(len(cancels), 2)

    def test_catalog_wide_scan_waits_for_physical_drain_before_next_query(self):
        fixture = CoordinatorFixture()
        with result_server() as server:
            events = []
            active = {"query": None, "drained": True}
            expected = {
                'SHOW SCHEMAS IN "lake"': {"schema_name": ["z", "a", "a"]},
                'SHOW TABLES IN "lake"."z"': {"table_name": ["z1"]},
                'SHOW TABLES IN "lake"."a"': {"table_name": ["a1"]},
            }

            def response(method, path, body):
                if path == "/v1/query/submit":
                    if not active["drained"]:
                        return 409, {"message": "fixture has one execution slot"}
                    sql = body["query"]
                    events.append(("submit", sql))
                    active.update(query=sql, drained=False)
                    batch = pa.record_batch(expected[sql])
                    server.schema, server.batches = batch.schema, [batch]
                    server.eof.clear()
                    return 200, fixture.receipt(body)
                status = streaming_status(fixture, server)
                if server.eof.is_set() and "until=DRAINED" in path:
                    active["drained"] = True
                    events.append(("drain", active["query"]))
                    status["version"] = 3
                status["drained"] = active["drained"]
                return 200, status

            fixture.override = response
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                with client.iter_tables(("lake",)) as rows:
                    self.assertEqual(list(rows), [(("lake", "z"), "z1"), (("lake", "a"), "a1")])
                self.assertEqual(client._streams, set())
            self.assertEqual(events, [(kind, sql) for sql in expected for kind in ("submit", "drain")])

    def test_schema_manifest_limits_do_not_submit_table_queries(self):
        fixture = CoordinatorFixture()
        with result_server() as server:
            submissions = []
            cancels = []
            def response(method, path, body):
                if path == "/v1/query/submit":
                    submissions.append(body["query"])
                    batch = pa.record_batch({"schema_name": ["first", "第二"]})
                    server.schema, server.batches = batch.schema, [batch]
                    server.eof.clear()
                    return 200, fixture.receipt(body)
                if path.endswith("/cancel"):
                    cancels.append(path)
                    return 202, {"query_id": fixture.query_id, "cancelled": True, "outcome": "CANCEL_ACCEPTED"}
                return 200, streaming_status(fixture, server)

            fixture.override = response
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                for bounds in ({"max_schemas": 1}, {"max_schema_bytes": 5}):
                    with self.assertRaisesRegex(PangrovaError, "schema manifest limit exceeded"):
                        with client.iter_tables(("lake",), **bounds) as rows:
                            next(rows)
                self.assertEqual(client._streams, set())
            self.assertEqual(submissions, ['SHOW SCHEMAS IN "lake"'] * 2)
            self.assertEqual(len(cancels), 2)

    def test_early_catalog_close_cancels_once_and_uncertain_cancel_is_visible(self):
        for cancel in ((202, True, "CANCEL_ACCEPTED"), (404, False, "NOT_FOUND")):
            with self.subTest(cancel=cancel):
                fixture = CoordinatorFixture()
                server = PausedProducerFlightFixture()
                try:
                    schema = pa.schema([("table_name", pa.string())])
                    server.schema = schema
                    server.batches = [pa.record_batch([pa.array(["first"])], schema=schema),
                                      pa.record_batch([pa.array(["second"])], schema=schema)]
                    attempts = []

                    def response(method, path, body):
                        if path == "/v1/query/submit":
                            return 200, fixture.receipt(body)
                        if path.endswith("/cancel"):
                            attempts.append(path)
                            status, accepted, outcome = cancel
                            return status, {"query_id": fixture.query_id, "cancelled": accepted, "outcome": outcome}
                        if path.endswith("/receipt-recovery"):
                            return 404, {"error_code": "NOT_FOUND", "message": "No retained fixture receipt"}
                        return 200, streaming_status(fixture, server)

                    fixture.override = response
                    with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                        rows = client.iter_tables(("lake", "raw"))
                        self.assertEqual(next(rows), (("lake", "raw"), "first"))
                        self.assertTrue(server.waiting.wait(2))
                        if cancel[0] == 202:
                            rows.close()
                        else:
                            with self.assertRaisesRegex(PangrovaError, "cancellation was not confirmed"):
                                rows.close()
                        rows.close()
                        self.assertEqual(client._streams, set())
                        self.assertTrue(server.cancelled.wait(2))
                    self.assertEqual(len(attempts), 1)
                    self.assertFalse(server.eof.is_set())
                finally:
                    server.release.set()
                    server.shutdown()

    def test_abandoned_unopened_or_expired_catalog_cursor_issues_no_request(self):
        fixture = CoordinatorFixture()
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            with client.iter_catalogs():
                pass
            with client.iter_tables(("lake", "raw"), schema_pattern="another") as rows:
                self.assertEqual(list(rows), [])
            with client.iter_catalogs(timeout=0.01) as rows:
                sleep(0.03)
                with self.assertRaises(TimeoutError):
                    next(rows)
            with self.assertRaises(ValueError):
                client.iter_tables(("lake",), max_schemas=4097)
        self.assertEqual(fixture.requests, [])


class CloseFailure(RuntimeError):
    pass


class FailingClose:
    """Fault injection after the real Flight connection has been released."""

    def __init__(self, delegate):
        self.delegate = delegate

    def close(self):
        self.delegate.close()
        raise CloseFailure("injected close failure")


class CleanupOwnershipTest(unittest.TestCase):
    def test_transport_read_failure_outranks_close_failure(self):
        with result_server() as server:
            original = server.batches[0]

            def failing_batches():
                yield original
                raise flight.FlightInternalError("server read failed")

            server.batches = failing_batches()
            endpoint = ResultEndpoint("127.0.0.1", server.port, "read-failure", "grpc")
            with Client("http://127.0.0.1:1", allow_insecure=True) as client:
                with client.open_result(endpoint) as stream:
                    stream._client = FailingClose(stream._client)
                    self.assertEqual(next(stream).num_rows, 2)
                    with self.assertRaises(flight.FlightInternalError) as error:
                        next(stream)
                    self.assertIsInstance(error.exception.__cause__, CloseFailure)
                    self.assertEqual(client._streams, set())

    def test_flight_context_preserves_application_error(self):
        with result_server() as server:
            endpoint = ResultEndpoint("127.0.0.1", server.port, "context-failure", "grpc")
            primary = ValueError("caller failed")
            with Client("http://127.0.0.1:1", allow_insecure=True) as client:
                with self.assertRaises(ValueError) as error:
                    with client.open_result(endpoint) as stream:
                        stream._client = FailingClose(stream._client)
                        raise primary
                self.assertIs(error.exception, primary)
                self.assertIsInstance(primary.__cause__, CloseFailure)
                self.assertEqual(client._streams, set())

    def test_query_context_preserves_application_error(self):
        fixture = CoordinatorFixture()
        with result_server() as server:
            fixture.override = lambda method, path, body: (
                (200, fixture.receipt(body)) if path == "/v1/query/submit"
                else (200, streaming_status(fixture, server)))
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                primary = ValueError("caller failed")
                with self.assertRaises(ValueError) as error:
                    with client.submit("SELECT id FROM table").batches() as stream:
                        stream._stream._client = FailingClose(stream._stream._client)
                        raise primary
                self.assertIs(error.exception, primary)
                self.assertIsInstance(primary.__cause__, CloseFailure)
                self.assertIsNone(stream.terminal_status)
                self.assertEqual(client._streams, set())

    def test_client_context_preserves_application_error_and_releases_all_streams(self):
        with result_server() as server:
            endpoint = ResultEndpoint("127.0.0.1", server.port, "client-failure", "grpc")
            primary = ValueError("caller failed")
            with self.assertRaises(ValueError) as error:
                with Client("http://127.0.0.1:1", allow_insecure=True) as client:
                    first = client.open_result(endpoint)
                    second = client.open_result(endpoint)
                    first._client = FailingClose(first._client)
                    raise primary
            self.assertIs(error.exception, primary)
            self.assertIsInstance(primary.__cause__, PangrovaError)
            self.assertIsInstance(primary.__cause__.__cause__, CloseFailure)
            self.assertEqual(client._streams, set())
            with self.assertRaises(PangrovaError):
                next(second)

    def test_no_primary_failure_cleanup_error_propagates(self):
        with result_server() as server:
            endpoint = ResultEndpoint("127.0.0.1", server.port, "close-failure", "grpc")
            with Client("http://127.0.0.1:1", allow_insecure=True) as client:
                with self.assertRaises(CloseFailure):
                    with client.open_result(endpoint) as stream:
                        stream._client = FailingClose(stream._client)
                self.assertEqual(client._streams, set())
