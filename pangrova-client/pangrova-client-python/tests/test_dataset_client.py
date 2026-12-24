"""Real local HTTP/Flight protocol fixture; not a Pangrova server acceptance test."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import RawIOBase
import json
from pathlib import Path
import ssl
from threading import Thread
from tempfile import TemporaryFile
from time import monotonic, sleep
import unittest
from unittest.mock import patch
from weakref import ref

import pyarrow as pa
import pyarrow.flight as flight

from pangrova.client import Client, QueryBatchStream
from pangrova.errors import ProtocolError, RequestError, QueryError
from pangrova.dataset import (DatasetRangeCheckpoint, DatasetRangeExpired, DatasetReadError, DatasetRangeRequest,
                              DatasetSourceVersion, MaterializedDatasetManifest, SnapshotDatasetManifest)
from pangrova.dataset_tensor import DatasetVariableTensorLayout
from pangrova.dataset_client import (get_materialized_dataset_manifest, open_dataset_range, iter_dataset_range,
                                     get_snapshot_dataset_manifest, open_snapshot_dataset, get_dataset_version_status,
                                     get_dataset_manifest, iter_dataset_batches, next_dataset_page, iter_dataset_pages,
                                     iter_dataset_tensor_batches, iter_dataset_variable_tensor_batches,
                                     export_dataset_range_arrow_ipc, export_snapshot_dataset_arrow_ipc,
                                     export_logical_dataset_range_arrow_ipc)


class FixtureFlight(flight.FlightServerBase):
    def __init__(self, tls=None):
        self.endpoint_protocol = "grpc" if tls is None else "grpc+tls"
        self.endpoint_host = "127.0.0.1" if tls is None else "localhost"
        if tls is None:
            super().__init__(location="grpc://127.0.0.1:0")
        else:
            super().__init__(location="grpc+tls://127.0.0.1:0", tls_certificates=[tls])
        self.calls = 0
        self.rows = [0, 1, 2]
        self.extra_rows = []
        self.label_bytes = 0
        self.tensor_values = None
        self.variable_tensors = None
        self.label_metadata = None
        self.schema_metadata = None

    def do_get(self, context, ticket):
        self.calls += 1
        prefix, start, stop = ticket.ticket.decode().split(":")
        if prefix != "fixture-range-ticket":
            raise ValueError("unexpected fixture ticket")
        values = self.rows[int(start):int(stop)] + self.extra_rows
        if self.variable_tensors is not None:
            data = [self.variable_tensors[index] for index in values]
            batch = pa.table({"tensor": pa.array([row[0] for row in data], type=pa.binary()),
                              "shape": pa.array([row[1] for row in data], type=pa.list_(pa.int32()))})
            return flight.RecordBatchStream(batch)
        if self.tensor_values is not None:
            schema = pa.schema([("id", pa.int64()), ("tensor", pa.binary()), ("empty", pa.binary())])
            data = [pa.array(values, pa.int64()),
                    pa.array([self.tensor_values[index] for index in values], pa.binary()),
                    pa.array([b"" if index != 1 else None for index in values], pa.binary())]
            return flight.RecordBatchStream(pa.Table.from_arrays(data, schema=schema))
        if self.label_bytes:
            # Generate one genuinely large variable-width Arrow batch at a time.
            schema = pa.schema([pa.field("id", pa.int64()),
                                pa.field("label", pa.binary(), metadata=self.label_metadata)],
                               metadata=self.schema_metadata)
            def batches():
                for i in range(0, len(values), 2):
                    ids = values[i:i + 2]
                    yield pa.record_batch([pa.array(ids, pa.int64()), pa.array([
                        bytes([value % 251]) * self.label_bytes for value in ids], pa.binary())], schema=schema)
            return flight.GeneratorStream(schema, batches())
        batches = [pa.record_batch({"id": values[index:index + 2]}) for index in range(0, len(values), 2)]
        return flight.RecordBatchStream(pa.Table.from_batches(batches, schema=pa.schema([("id", pa.int64())])))


class FixtureRest:
    def __init__(self, flight_server, tls=None):
        self.flight_server = flight_server
        self.tls = tls
        self.events = []
        self.authorizations = []
        self.opened = 0
        self.segments = [(0, 3, 1024)]
        self.plan_changes = {}
        self.qualification_members = []
        self.qualification_member_pages = []
        self.qualification_pages = []
        self.physical_pages = []
        self.physical_member_pages = []
        self.plan_echo_changes = {}
        now = datetime.now(timezone.utc)
        self.retention = int((now + timedelta(minutes=10)).timestamp() * 1000)
        self.read_expiry = int((now + timedelta(minutes=2)).timestamp() * 1000)
        self.read_expiry_overrides = {}
        self.manifest = {
            "catalog": "lake", "schema": "training", "name": "samples", "version": 7,
            "state": "PUBLISHED", "readStrategy": "MATERIALIZED", "readCapability": "MATERIALIZED_RANGE", "manifestSha256": "a" * 64, "schemaSha256": "b" * 64,
            "columns": ["id", "label"], "splitRowCounts": {"all": 3},
            "orderVersion": "artifact-manifest-order-v1", "epoch": 0,
            "generation": "fixture-generation", "jobId": "fixture-job",
            "retentionUntilEpochMs": self.retention,
            "sourceVersions": [{"sourceId": "lake.raw.samples", "format": "ICEBERG", "snapshot": "1"}],
        }
        self.echo_changes = {}
        self.close_status = 204
        self.snapshot_state = "FINISHED"
        self.snapshot_terminal_stream_mode = "exact"
        self.snapshot_endpoint = None
        self.range_state = "FINISHED"
        self.range_states = []
        self.range_observations = []
        self.range_endpoints = {}
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass

            def _send(self, code, value=None):
                data = b"" if value is None else json.dumps(value).encode()
                self.send_response(code)
                self.send_header("Content-Length", str(len(data)))
                if data:
                    self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self):
                owner.events.append(("GET", self.path))
                if self.path.startswith("/v1/query/fixture-snapshot/state"):
                    endpoint = owner.snapshot_endpoint
                    if owner.snapshot_terminal_stream_mode == "different-stream":
                        endpoint = endpoint | {"ticket": "fixture-other-attempt"}
                    stream = owner.snapshot_state == "FINISHED" and owner.snapshot_terminal_stream_mode != "resultless"
                    self._send(200, {"query_id": "fixture-snapshot", "state": owner.snapshot_state,
                                     "result_disposition": "STREAM" if stream else "NONE",
                                     "version": 2, "drained": True,
                                     **({"result_endpoint": endpoint} if stream else {}),
                                     **({"error": {"code": "FIXTURE_FAILURE"}} if owner.snapshot_state == "FAILED" else {})})
                    return
                if self.path.startswith("/v1/query/fixture-read-"):
                    read_id = self.path.split("/", 4)[3]
                    if read_id not in owner.range_endpoints:
                        self._send(404, {"error_code": "NOT_FOUND"})
                        return
                    state = owner.range_states.pop(0) if owner.range_states else owner.range_state
                    owner.range_observations.append((read_id, state))
                    owner.authorizations.append((self.path, self.headers.get("Authorization")))
                    if state == "OWNER_UNAVAILABLE":
                        self._send(404, {"error_code": "QUERY_OWNER_UNAVAILABLE",
                                         "message": "Exact read owner unavailable"})
                        return
                    terminal = state in ("FINISHED", "FAILED", "CANCELLED")
                    stream = state not in ("FAILED", "CANCELLED")
                    self._send(200, {"query_id": read_id, "state": state,
                                     "result_disposition": "STREAM" if stream else "NONE",
                                     "version": len(owner.range_observations), "drained": terminal,
                                     **({"result_endpoint": owner.range_endpoints[read_id]} if stream else {}),
                                     **({"error": {"code": "FIXTURE_FAILURE"}} if state == "FAILED" else {})})
                    return
                version_path = "/v1/training-datasets/lake/training/samples/versions/7"
                if self.path == version_path + "?includeArrowSchema=true":
                    owner.authorizations.append((self.path, self.headers.get("Authorization")))
                    self._send(200, owner.manifest | getattr(owner, "schema_response", {}))
                elif self.path != version_path:
                    self._send(404, {"code": "NOT_FOUND"})
                else:
                    self._send(200, owner.manifest)

            def _send_physical_page(self, response):
                opened = response.get("read", {})
                read_id = opened.get("readId")
                endpoint = opened.get("resultEndpoint")
                if read_id == "fixture-snapshot":
                    owner.snapshot_endpoint = endpoint
                elif read_id is not None and endpoint is not None:
                    owner.range_endpoints[read_id] = endpoint
                self._send(200, response)

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                owner.events.append(("POST", self.path, body))
                owner.authorizations.append((self.path, self.headers.get("Authorization")))
                if (self.path.endswith("/physical-members") and "/qualification/" not in self.path
                        and owner.physical_member_pages):
                    self._send(200, owner.physical_member_pages.pop(0))
                    return
                if self.path.endswith("/qualification/physical-members") and owner.qualification_member_pages:
                    self._send(200, owner.qualification_member_pages.pop(0))
                    return
                if self.path.endswith("/qualification/physical-member") and owner.qualification_members:
                    self._send(200, owner.qualification_members.pop(0))
                    return
                if self.path.endswith("/qualification/physical-page") and owner.qualification_pages:
                    self._send_physical_page(owner.qualification_pages.pop(0))
                    return
                if (self.path.endswith("/physical-page") and "/qualification/" not in self.path
                        and owner.physical_pages):
                    self._send_physical_page(owner.physical_pages.pop(0))
                    return
                if self.path.endswith("/open-snapshot"):
                    owner.opened += 1
                    owner.snapshot_endpoint = {
                        "host": owner.flight_server.endpoint_host, "port": owner.flight_server.port,
                        "ticket": "fixture-range-ticket:0:3", "protocol": owner.flight_server.endpoint_protocol,
                    }
                    self._send(200, {"manifestSha256": body["manifestSha256"], "readId": "fixture-snapshot",
                                     "admissionDeadlineEpochMs": owner.read_expiry,
                                     "resultEndpoint": owner.snapshot_endpoint})
                    return
                if self.path == "/v1/training-datasets/next-page":
                    start, stop = body["start"], body["stop"]
                    page_stop, full_bytes, count = start, 0, 0
                    for segment_start, segment_stop, size in owner.segments:
                        if segment_stop <= start or segment_start >= stop:
                            continue
                        if full_bytes + size > 64 * 1024 * 1024 or count >= 256:
                            break
                        full_bytes += size
                        count += 1
                        page_stop = min(stop, segment_stop)
                    self._send(200, {"range": dict(body) | owner.plan_echo_changes,
                                     "pageStop": page_stop, "fullObjectBytes": full_bytes,
                                     "objectCount": count} | owner.plan_changes)
                    return
                if self.path != "/v1/training-datasets/open-range":
                    self._send(404, {"code": "NOT_FOUND"})
                    return
                owner.opened += 1
                ticket = f'fixture-range-ticket:{body["start"]}:{body["stop"]}'
                read_id = f"fixture-read-{owner.opened}"
                endpoint = {"host": owner.flight_server.endpoint_host, "port": owner.flight_server.port,
                            "ticket": ticket, "protocol": owner.flight_server.endpoint_protocol}
                owner.range_endpoints[read_id] = endpoint
                self._send(200, {"range": dict(body) | owner.echo_changes, "readId": read_id,
                                 "expiresAtEpochMs": owner.read_expiry_overrides.get(owner.opened, owner.read_expiry),
                                 "resultEndpoint": endpoint})

            def do_DELETE(self):
                owner.events.append(("DELETE", self.path))
                owner.authorizations.append((self.path, self.headers.get("Authorization")))
                if self.path.startswith("/v1/training-datasets/reads/fixture-read-") or self.path == "/v1/training-datasets/reads/fixture-snapshot":
                    self._send(owner.close_status, None if owner.close_status == 204 else {"code": "CLOSE_FAILED"})
                else:
                    self._send(404, {"code": "NOT_FOUND"})

        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        if tls is not None:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(*tls)
            self.http.socket = context.wrap_socket(self.http.socket, server_side=True)
        self.thread = Thread(target=self.http.serve_forever)
        self.thread.start()

    def close(self):
        self.http.shutdown()
        self.http.server_close()
        self.thread.join()

    def client(self, token=None):
        if self.tls is None:
            return Client(f"http://127.0.0.1:{self.http.server_port}", token=token, allow_insecure=True)
        cert, _ = self.tls
        return Client(f"https://localhost:{self.http.server_port}", token=token,
                      ca_file=cert, flight_ca_file=cert)


_integration_rest = None


def integration_client_factory():
    return _integration_rest.client()


class DatasetClientTest(unittest.TestCase):
    def setUp(self):
        self.flight_server = FixtureFlight()
        self.flight_thread = Thread(target=self.flight_server.serve)
        self.flight_thread.start()
        self.addCleanup(self._close_flight)
        self.rest = FixtureRest(self.flight_server)
        self.addCleanup(self.rest.close)

    def _close_flight(self):
        self.flight_server.shutdown()
        self.flight_thread.join()

    def _request(self):
        with self.rest.client() as client:
            manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        return DatasetRangeRequest(manifest, 0, manifest.row_count, ("id",))

    def test_integration_bounded_original_reader_through_actual_http_flight(self):
        from pangrova.integrations._input import InputSelection, ReadBudget, WorkerClientFactory
        from pangrova.integrations._reader import open_shard_batches
        import pickle
        global _integration_rest
        _integration_rest = self.rest
        try:
            mib = 1024 * 1024
            self._configure_segments(5, [(0, 2, 40 * mib), (2, 5, 40 * mib)])
            request = self._request()
            selection = InputSelection(request.manifest, "MATERIALIZED", request.columns,
                                       ReadBudget(5, 1024, 2, 1, 10), request.start, request.stop)
            shard = selection.shard(0, 1)
            factory = pickle.loads(pickle.dumps(WorkerClientFactory(__name__, "integration_client_factory")))
            with open_shard_batches(factory, shard) as stream:
                self.assertEqual([x for _, _, b in stream for x in b.column("id").to_pylist()], list(range(5)))
            self.assertEqual(self.flight_server.calls, 2)
            self.assertEqual(len([event for event in self.rest.events if event[0] == "DELETE"]), 2)
            page_limited = replace(selection, budget=ReadBudget(5, 1024, 1, 1, 10))
            with self.assertRaisesRegex(DatasetReadError, "page budget"):
                with open_shard_batches(factory, page_limited.shard(0, 1)) as stream:
                    list(stream)
            self.assertEqual(self.flight_server.calls, 3)
            limited = replace(selection, budget=ReadBudget(5, 1, 2, 1, 10))
            with self.assertRaisesRegex(DatasetReadError, "byte budget"):
                with open_shard_batches(factory, limited.shard(0, 1)) as stream:
                    next(stream)
            self.assertEqual(self.flight_server.calls, 4)
            self.assertEqual(len([event for event in self.rest.events if event[0] == "DELETE"]), 4)
            row_limited = replace(selection, budget=ReadBudget(4, 1024, 2, 1, 10))
            with self.assertRaisesRegex(DatasetReadError, "row budget"):
                with open_shard_batches(factory, row_limited.shard(0, 1)):
                    self.fail("oversized shard opened")
            self.assertEqual(self.flight_server.calls, 4)
            forged = replace(selection, manifest=replace(selection.manifest, schema_sha256="f" * 64))
            with self.assertRaisesRegex(DatasetReadError, "exact original publication"):
                with open_shard_batches(factory, forged.shard(0, 1)):
                    self.fail("forged manifest opened")
            self.assertEqual(self.flight_server.calls, 4)
            with open_shard_batches(factory, shard) as stream:
                next(stream)
            self.assertEqual(self.flight_server.calls, 5)
            self.assertEqual(len([event for event in self.rest.events if event[0] == "DELETE"]), 5)
            confirmed = DatasetRangeCheckpoint.begin(shard.request).advance(0, 2)
            with open_shard_batches(factory, shard, checkpoint=confirmed) as stream:
                self.assertEqual([x for _, _, b in stream for x in b.column("id").to_pylist()], [2, 3, 4])
            self.assertEqual(self.flight_server.calls, 6)
            with open_shard_batches(factory, shard, checkpoint=confirmed.advance(2, 5)) as stream:
                self.assertEqual(list(stream), [])
            self.assertEqual(self.flight_server.calls, 6)
        finally:
            _integration_rest = None

    def test_exact_manifest_read_and_close_intent_via_real_http_flight(self):
        request = self._request()
        with iter_dataset_range(self.rest.client, request) as stream:
            batches = list(stream)
        self.assertEqual([x for b in batches for x in b[2].column("id").to_pylist()], [0, 1, 2])
        self.assertEqual(batches[-1][1], 3)
        self.assertEqual(self.flight_server.calls, 1)
        self.assertEqual([x[0] for x in self.rest.events], ["GET", "POST", "POST", "GET", "DELETE"])
        self.assertEqual(self.rest.range_observations, [("fixture-read-1", "FINISHED")])
        body = self.rest.events[1][2]
        self.assertEqual(body, {"catalog": "lake", "schema": "training", "name": "samples", "version": 7,
                               "manifestSha256": "a" * 64, "split": "all", "epoch": 0,
                               "orderVersion": "artifact-manifest-order-v1", "start": 0, "stop": 3,
                               "columns": ["id"]})

    def test_materialized_page_arrow_ipc_export_preserves_rows_and_caller_owned_file(self):
        request = self._request()
        with self.rest.client() as client:
            for start in (0, 1):
                with self.subTest(start=start), TemporaryFile("w+b") as output:
                    page = next_dataset_page(client, replace(request, start=start))
                    self.assertEqual(export_dataset_range_arrow_ipc(client, page.request, output), 3 - start)
                    self.assertFalse(output.closed)
                    output.seek(0)
                    with pa.ipc.open_stream(output) as reader:
                        self.assertEqual(reader.schema, pa.schema([("id", pa.int64())]))
                        self.assertEqual(reader.read_all().to_pydict(), {"id": list(range(start, 3))})
        self.assertEqual(self.flight_server.calls, 2)
        self.assertEqual([event[0] for event in self.rest.events],
                         ["GET", "POST", "POST", "GET", "DELETE", "POST", "POST", "GET", "DELETE"])
        self.assertEqual(self.rest.range_observations,
                         [("fixture-read-1", "FINISHED"), ("fixture-read-2", "FINISHED")])

    def test_arrow_ipc_exports_complete_short_writes_to_caller_owned_stream(self):
        class BoundedOutput(RawIOBase):
            # Ordinary synchronous non-seekable output may commit only a prefix.
            def __init__(self, target):
                self.target = target
                self.short_writes = 0

            def writable(self):
                return True

            def write(self, data):
                count = self.target.write(memoryview(data)[:17])
                if count < len(data):
                    self.short_writes += 1
                return count

        self.flight_server.rows = list(range(6))
        self.rest.manifest["splitRowCounts"]["all"] = 6
        self.rest.segments = [(0, 2, 40 * 1024 * 1024), (2, 4, 40 * 1024 * 1024),
                              (4, 6, 40 * 1024 * 1024)]
        request = self._request()
        with self.rest.client() as client:
            page = next_dataset_page(client, request)
            with TemporaryFile("w+b") as target:
                output = BoundedOutput(target)
                rows = export_dataset_range_arrow_ipc(client, page.request, output)
                self.assertEqual(rows, 2)
                self.assertFalse(output.closed)
                self.assertFalse(target.closed)
                self.assertGreater(output.short_writes, 0)
                target.seek(0)
                with pa.ipc.open_stream(target) as reader:
                    self.assertEqual(reader.read_all().to_pydict(), {"id": [0, 1]})

        with TemporaryFile("w+b") as target:
            output = BoundedOutput(target)
            self.assertEqual(export_logical_dataset_range_arrow_ipc(self.rest.client, request, output), 6)
            self.assertFalse(output.closed)
            self.assertFalse(target.closed)
            self.assertGreater(output.short_writes, 0)
            target.seek(0)
            with pa.ipc.open_stream(target) as reader:
                self.assertEqual(reader.read_all().to_pydict(), {"id": list(range(6))})

        with self.rest.client() as client, TemporaryFile("w+b") as target:
            snapshot = self._snapshot(client)
            self.flight_server.rows = [0, 1, 2]
            output = BoundedOutput(target)
            self.assertEqual(export_snapshot_dataset_arrow_ipc(client, snapshot, output), 3)
            self.assertFalse(output.closed)
            self.assertFalse(target.closed)
            self.assertGreater(output.short_writes, 0)
            target.seek(0)
            with pa.ipc.open_stream(target) as reader:
                self.assertEqual(reader.read_all().to_pydict(), {"id": [0, 1, 2]})
        self.assertEqual(self.flight_server.calls, 5)
        self.assertEqual(sum(e[0] == "DELETE" for e in self.rest.events), 5)

    def test_native_arrow_output_remains_caller_owned(self):
        request = self._request()
        output = pa.BufferOutputStream()
        self.assertEqual(export_logical_dataset_range_arrow_ipc(self.rest.client, request, output), 3)
        self.assertFalse(output.closed)
        with pa.ipc.open_stream(output.getvalue()) as reader:
            self.assertEqual(reader.read_all().to_pydict(), {"id": [0, 1, 2]})

    def test_framework_neutral_logical_pages_preserve_arrow_types_and_field_metadata(self):
        self.flight_server.rows = list(range(8))
        self.flight_server.label_bytes = 17
        self.flight_server.label_metadata = {b"fixture.media": b"synthetic"}
        self.flight_server.schema_metadata = {b"fixture.dataset": b"version-7"}
        self.rest.manifest["splitRowCounts"]["all"] = 8
        self.rest.segments = [(0, 3, 40 * 1024 * 1024), (3, 6, 35 * 1024 * 1024), (6, 8, 35 * 1024 * 1024)]
        with self.rest.client() as client:
            manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        request = DatasetRangeRequest(manifest, 1, 8, ("id", "label"))
        expected_schema = pa.schema([pa.field("id", pa.int64()),
                                     pa.field("label", pa.binary(), metadata=self.flight_server.label_metadata)],
                                    metadata=self.flight_server.schema_metadata)
        observed = []
        with iter_dataset_batches(self.rest.client, request) as stream:
            for start, stop, batch in stream:
                self.assertTrue(batch.schema.equals(expected_schema, check_metadata=True))
                self.assertEqual(batch.column("id").to_pylist(), list(range(start, stop)))
                self.assertEqual(batch.column("label").to_pylist(), [bytes([i]) * 17 for i in range(start, stop)])
                observed.extend(range(start, stop))
        self.assertEqual(observed, list(range(1, 8)))
        self.assertEqual(self.flight_server.calls, 3)
        self.assertEqual([event[0] for event in self.rest.events],
                         ["GET", "POST", "POST", "GET", "DELETE", "POST", "POST", "GET", "DELETE",
                          "POST", "POST", "GET", "DELETE"])

    def test_logical_range_arrow_ipc_export_uses_one_draft_across_verified_pages(self):
        self.flight_server.rows = list(range(6))
        self.flight_server.label_bytes = 13
        self.flight_server.label_metadata = {b"fixture.media": b"synthetic"}
        self.flight_server.schema_metadata = {b"fixture.dataset": b"version-7"}
        self.rest.manifest["splitRowCounts"]["all"] = 6
        self.rest.segments = [(0, 2, 40 * 1024 * 1024), (2, 5, 35 * 1024 * 1024), (5, 6, 35 * 1024 * 1024)]
        with self.rest.client() as client:
            manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        request = DatasetRangeRequest(manifest, 1, 6, ("id", "label"))
        checkpoint = DatasetRangeCheckpoint.begin(request)
        with TemporaryFile("w+b") as output:
            self.assertEqual(export_logical_dataset_range_arrow_ipc(self.rest.client, request, output), 5)
            self.assertFalse(output.closed)
            output.seek(0)
            with pa.ipc.open_stream(output) as reader:
                expected_schema = pa.schema([pa.field("id", pa.int64()),
                                             pa.field("label", pa.binary(),
                                                      metadata=self.flight_server.label_metadata)],
                                            metadata=self.flight_server.schema_metadata)
                self.assertTrue(reader.schema.equals(expected_schema, check_metadata=True))
                self.assertEqual(reader.read_all().to_pydict(),
                                 {"id": list(range(1, 6)), "label": [bytes([i]) * 13 for i in range(1, 6)]})
        self.assertEqual(checkpoint.next_position, request.start)
        self.assertEqual(self.flight_server.calls, 3)
        self.assertEqual([event[0] for event in self.rest.events],
                         ["GET", "POST", "POST", "GET", "DELETE", "POST", "POST", "GET", "DELETE",
                          "POST", "POST", "GET", "DELETE"])
        plans = [event[2] for event in self.rest.events if event[1] == "/v1/training-datasets/next-page"]
        reads = [event[2] for event in self.rest.events if event[1] == "/v1/training-datasets/open-range"]
        self.assertEqual([(1, 6), (2, 6), (5, 6)], [(body["start"], body["stop"]) for body in plans])
        self.assertEqual([(1, 2), (2, 5), (5, 6)], [(body["start"], body["stop"]) for body in reads])

    def test_snapshot_arrow_ipc_export_preserves_schema_even_when_empty(self):
        with self.rest.client() as client:
            manifest = self._snapshot(client)
            for expected in ([0, 1, 2], []):
                with self.subTest(rows=expected), TemporaryFile("w+b") as output:
                    self.flight_server.rows = expected
                    self.assertEqual(export_snapshot_dataset_arrow_ipc(client, manifest, output), len(expected))
                    self.assertFalse(output.closed)
                    output.seek(0)
                    with pa.ipc.open_stream(output) as reader:
                        self.assertEqual(reader.schema, pa.schema([("id", pa.int64())]))
                        self.assertEqual(reader.read_all().to_pydict(), {"id": expected})
                    self.assertFalse(hasattr(manifest, "row_count"))
                    self.assertEqual(self.rest.events[-1],
                                     ("DELETE", "/v1/training-datasets/reads/fixture-snapshot"))
        self.assertEqual(self.flight_server.calls, 2)
        self.assertEqual(sum(event[1].startswith("/v1/query/fixture-snapshot/state")
                             for event in self.rest.events), 2)

    def test_one_optional_deadline_spans_actual_tls_metadata_flight_and_ipc_pages(self):
        cert_root = Path(__file__).resolve().parents[3] / (
            "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls")
        cert, key = cert_root / "localhost-cert.pem", cert_root / "localhost-key.pem"
        flight_server = FixtureFlight((cert.read_bytes(), key.read_bytes()))
        flight_thread = Thread(target=flight_server.serve)
        flight_thread.start()

        def close_flight():
            flight_server.shutdown()
            flight_thread.join()

        self.addCleanup(close_flight)
        rest = FixtureRest(flight_server, (str(cert), str(key)))
        self.addCleanup(rest.close)
        flight_server.rows = list(range(6))
        rest.manifest["splitRowCounts"] = {"all": 6}
        rest.segments = [(0, 2, 40 * 1024 * 1024), (2, 4, 40 * 1024 * 1024),
                         (4, 6, 40 * 1024 * 1024)]
        with rest.client(token="ordinary-fixture") as client:
            manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        request = DatasetRangeRequest(manifest, 0, 6, ("id",))
        deadlines = []
        cleanup_timeouts = []

        def connect():
            client = rest.client(token="ordinary-fixture")
            real_request = client._request_json_at
            real_result = client.open_result

            def observe_timeout(kind, timeout):
                self.assertIsNotNone(timeout)
                self.assertGreater(timeout, 0)
                deadlines.append((kind, monotonic() + timeout))

            def observed_request(transport, method, path, **kwargs):
                if method == "POST":
                    observe_timeout(path, kwargs.get("timeout"))
                elif method == "GET" and path.startswith("/v1/query/"):
                    observe_timeout("terminal", kwargs.get("timeout"))
                elif method == "DELETE":
                    cleanup_timeouts.append(kwargs.get("timeout"))
                return real_request(transport, method, path, **kwargs)

            def observed_result(endpoint, *, timeout=None):
                observe_timeout("Flight", timeout)
                return real_result(endpoint, timeout=timeout)

            client._request_json_at = observed_request
            client.open_result = observed_result
            return client

        with TemporaryFile("w+b") as draft:
            self.assertEqual(export_logical_dataset_range_arrow_ipc(connect, request, draft, timeout=20), 6)
            self.assertFalse(draft.closed)
            draft.seek(0)
            with pa.ipc.open_stream(draft) as reader:
                self.assertEqual(reader.read_all().to_pydict(), {"id": list(range(6))})
        self.assertEqual(flight_server.calls, 3)
        self.assertEqual([kind for kind, _ in deadlines],
                         ["/v1/training-datasets/next-page", "/v1/training-datasets/open-range",
                          "Flight", "terminal"] * 3)
        absolute = [deadline for _, deadline in deadlines]
        self.assertLess(max(absolute) - min(absolute), .2)
        self.assertEqual(cleanup_timeouts, [None, None, None])
        self.assertEqual([event[0] for event in rest.events],
                         ["GET"] + ["POST", "POST", "GET", "DELETE"] * 3)

        # Metadata discovery uses the same caller-selected total budget, but
        # never opens a Flight stream or acquires a lease.
        deadlines.clear()
        pages = list(iter_dataset_pages(connect, request, timeout=20))
        self.assertEqual([(page.request.start, page.request.stop) for page in pages],
                         [(0, 2), (2, 4), (4, 6)])
        self.assertEqual(len(deadlines), 3)
        self.assertLess(max(deadline for _, deadline in deadlines) -
                        min(deadline for _, deadline in deadlines), .2)
        self.assertEqual(flight_server.calls, 3)

    def test_materialized_late_failed_or_cancelled_never_exposes_final_checkpoint(self):
        request = self._request()
        for failure_state in ("FAILED", "CANCELLED"):
            with self.subTest(state=failure_state):
                checkpoint = DatasetRangeCheckpoint.begin(request)
                self.rest.range_state = failure_state
                read_number = self.rest.opened + 1
                with self.assertRaises(QueryError) as failure:
                    with iter_dataset_range(self.rest.client, request) as stream:
                        start, stop, batch = next(stream)
                        checkpoint = checkpoint.advance(start, stop)
                        self.assertEqual(batch.column("id").to_pylist(), [0, 1])
                        self.assertEqual(checkpoint.next_position, 2)
                        # A successful Flight EOF alone is insufficient: the
                        # exact final batch must wait for live owner terminal.
                        next(stream)
                self.assertEqual(failure.exception.state, failure_state)
                self.assertFalse(checkpoint.complete)
                self.assertEqual(self.rest.events[-1], ("DELETE", f"/v1/training-datasets/reads/fixture-read-{read_number}"))
                self.assertEqual(self.rest.range_observations[-1], (f"fixture-read-{read_number}", failure_state))
                self.rest.range_state = "FINISHED"
                with iter_dataset_range(self.rest.client, checkpoint.remaining_request(request)) as resumed:
                    start, stop, batch = next(resumed)
                    self.assertEqual(batch.column("id").to_pylist(), [2])
                    checkpoint = checkpoint.advance(start, stop)
                    self.assertEqual(list(resumed), [])
                self.assertTrue(checkpoint.complete)

    def test_materialized_final_batch_waits_for_authoritative_terminal_after_eof(self):
        request = self._request()
        self.rest.range_states = ["RUNNING", "FINISHING", "FINISHED"]
        with self.rest.client() as client:
            with open_dataset_range(client, request) as session:
                stream = iter(session.batches)
                self.assertEqual(next(stream).column("id").to_pylist(), [0, 1])
                self.assertEqual(self.rest.range_observations, [])
                self.assertEqual(next(stream).column("id").to_pylist(), [2])
                self.assertEqual(self.rest.range_observations, [
                    ("fixture-read-1", "RUNNING"), ("fixture-read-1", "FINISHING"), ("fixture-read-1", "FINISHED")])
                # The final delivered batch is now the page's complete successful payload,
                # not a speculative checkpoint that still awaits read-close acceptance.
                self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-1"))
                self.assertEqual(list(stream), [])
        self.assertEqual(self.rest.events.count(("DELETE", "/v1/training-datasets/reads/fixture-read-1")), 1)

    def test_materialized_final_batch_waits_for_exact_read_close_acceptance(self):
        request = self._request()
        self.rest.close_status = 503
        checkpoint = DatasetRangeCheckpoint.begin(request)
        with self.assertRaises(RequestError) as failure:
            with iter_dataset_range(self.rest.client, request) as stream:
                start, stop, batch = next(stream)
                self.assertEqual(batch.column("id").to_pylist(), [0, 1])
                checkpoint = checkpoint.advance(start, stop)
                # Exact EOF and FINISHED alone cannot expose the final batch when
                # this original read-close confirmation is unavailable.
                next(stream)
        self.assertEqual(failure.exception.status, 503)
        self.assertFalse(checkpoint.complete)
        self.assertEqual(self.rest.range_observations, [("fixture-read-1", "FINISHED")])
        self.assertEqual(self.rest.events.count(("DELETE", "/v1/training-datasets/reads/fixture-read-1")), 1)
        self.assertEqual(self.flight_server.calls, 1)
        self.assertEqual(self.rest.opened, 1)

    def test_materialized_unsigned_owner_loss_never_replays_or_completes(self):
        request = self._request()
        self.rest.range_state = "OWNER_UNAVAILABLE"
        with self.assertRaises(RequestError) as failure:
            with iter_dataset_range(self.rest.client, request) as stream:
                checkpoint = DatasetRangeCheckpoint.begin(request)
                start, stop, batch = next(stream)
                checkpoint = checkpoint.advance(start, stop)
                self.assertEqual(batch.column("id").to_pylist(), [0, 1])
                next(stream)
        self.assertEqual(failure.exception.code, "QUERY_OWNER_UNAVAILABLE")
        self.assertFalse(checkpoint.complete)
        self.assertEqual(self.rest.opened, 1)
        self.assertEqual(self.flight_server.calls, 1)
        self.assertEqual(self.rest.range_observations, [("fixture-read-1", "OWNER_UNAVAILABLE")])
        self.assertFalse(any("receipt-recovery" in event[1] for event in self.rest.events))
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-1"))

    def test_direct_range_rejects_short_stream_and_closes_exact_read(self):
        request = self._request()
        self.flight_server.rows = [0, 1]
        request = replace(request, stop=3)
        with self.rest.client() as client:
            with self.assertRaisesRegex(DatasetReadError, "ended before the exact requested range"):
                with open_dataset_range(client, request) as session:
                    # Already delivered prefix is not recalled; incomplete page
                    # cannot pass clean EOF as successful completion.
                    stream = iter(session.batches)
                    self.assertEqual(next(stream).column("id").to_pylist(), [0, 1])
                    next(stream)
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-1"))

    def test_direct_range_withholds_final_batch_when_flight_has_extra_rows(self):
        request = self._request()
        self.flight_server.extra_rows = [999]
        request = replace(request, stop=2)
        with self.rest.client() as client:
            with self.assertRaisesRegex(DatasetReadError, "contains extra rows"):
                with open_dataset_range(client, request) as session:
                    # First matching-size final batch must not be exposed if
                    # its exact EOF probe discovers an unexpected next batch.
                    next(session.batches)
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-1"))

    def test_direct_range_rejects_expiry_before_batch_delivery(self):
        request = self._request()
        self.rest.read_expiry = int((datetime.now(timezone.utc) + timedelta(seconds=2)).timestamp() * 1000)
        request = replace(request, stop=3)
        with self.rest.client() as client:
            with self.assertRaises(DatasetRangeExpired):
                with open_dataset_range(client, request) as session:
                    remaining = (session.expires_at - datetime.now(timezone.utc)).total_seconds()
                    sleep(max(0, remaining) + 0.02)
                    next(session.batches)
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-1"))

    def test_direct_range_closes_retained_page_iterator_and_releases_consumed_arrow_buffer(self):
        self.flight_server.label_bytes = 4 * 1024 * 1024
        request = replace(self._request(), columns=("id", "label"))
        checkpoint = DatasetRangeCheckpoint.begin(request)
        delivered = sha256()
        with self.rest.client() as client:
            with open_dataset_range(client, request) as session:
                batch = next(session.batches)
                self.assertEqual(batch.num_rows, 2)
                for value in batch.column("label").to_pylist():
                    delivered.update(value)
                checkpoint = checkpoint.advance(0, batch.num_rows)
                previous = ref(batch)
                page_frame = session.batches.gi_frame
                del batch
            # Keep the public session and suspended frame deliberately. Its page iterator
            # must be closed by context exit, not by eventual garbage collection.
            self.assertIsNotNone(page_frame)
            self.assertTrue(previous() is None, "closed range session still retains the consumed batch")
            self.assertIsNone(next(session.batches, None))
            self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-1"))
            restored = DatasetRangeCheckpoint.from_dict(json.loads(json.dumps(checkpoint.to_dict())))
            with open_dataset_range(client, restored.remaining_request(request)) as reopened:
                for batch in reopened.batches:
                    start = restored.next_position
                    self.assertEqual(batch.column("id").to_pylist(), [2])
                    for value in batch.column("label").to_pylist():
                        delivered.update(value)
                    restored = restored.advance(start, start + batch.num_rows)
                    del batch
            self.assertTrue(restored.complete)
        expected = sha256()
        for position in range(3):
            expected.update(bytes([position]) * self.flight_server.label_bytes)
        self.assertEqual(delivered.digest(), expected.digest())
        self.assertEqual(self.flight_server.calls, 2)

    def test_interrupted_flight_read_closes_exact_read_id(self):
        request = self._request()
        with iter_dataset_range(self.rest.client, request) as stream:
            start, stop, batch = next(stream)
            self.assertEqual((start, stop), (0, 2))
            self.assertEqual(batch.column("id").to_pylist(), [0, 1])
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-1"))

    def test_mismatched_echo_and_expiry_fail_before_flight_and_still_close_read(self):
        request = self._request()
        self.rest.echo_changes = {"manifestSha256": "f" * 64}
        with self.assertRaisesRegex(ProtocolError, "exact immutable range"):
            with iter_dataset_range(self.rest.client, request) as stream:
                list(stream)
        self.assertEqual(self.rest.events[-1][0], "DELETE")
        self.assertEqual(self.flight_server.calls, 0)
        self.rest.echo_changes = {}
        self.rest.read_expiry = int((datetime.now(timezone.utc) - timedelta(seconds=1)).timestamp() * 1000)
        with self.assertRaises(DatasetRangeExpired):
            with iter_dataset_range(self.rest.client, request) as stream:
                list(stream)
        self.assertEqual(self.rest.events[-1][0], "DELETE")
        self.assertEqual(self.flight_server.calls, 0)
        self.rest.read_expiry = self.rest.retention + 1
        with self.assertRaisesRegex(ProtocolError, "retention"):
            with iter_dataset_range(self.rest.client, request) as stream:
                list(stream)
        self.assertEqual(self.rest.events[-1][0], "DELETE")

    def test_failed_close_preserves_diagnostic_without_retry_or_false_success(self):
        request = self._request()
        self.rest.close_status = 503
        with self.assertRaises(RequestError) as failure:
            with iter_dataset_range(self.rest.client, request) as stream:
                next(stream)
        self.assertEqual(failure.exception.status, 503)
        self.assertEqual([x[0] for x in self.rest.events], ["GET", "POST", "POST", "DELETE"])

        self.rest.echo_changes = {"manifestSha256": "f" * 64}
        with self.assertRaisesRegex(ProtocolError, "exact immutable range") as primary:
            with iter_dataset_range(self.rest.client, request) as stream:
                list(stream)
        self.assertIsInstance(primary.exception.__cause__, RequestError)
        self.assertEqual(primary.exception.__cause__.status, 503)
        self.assertEqual([x[0] for x in self.rest.events], ["GET", "POST", "POST", "DELETE", "POST", "POST", "DELETE"])

    def test_application_failure_remains_primary_when_exact_read_close_fails(self):
        request = self._request()
        self.rest.close_status = 503
        with self.assertRaisesRegex(ValueError, "consumer failure") as primary:
            with iter_dataset_range(self.rest.client, request) as stream:
                next(stream)
                raise ValueError("consumer failure")
        self.assertIsInstance(primary.exception.__cause__, RequestError)
        self.assertEqual(primary.exception.__cause__.status, 503)
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-1"))

    def _configure_segments(self, rows, segments):
        self.flight_server.rows = list(range(rows))
        self.rest.manifest["splitRowCounts"] = {"all": rows}
        self.rest.segments = segments

    def test_uneven_manifest_pages_close_before_next_and_refresh_credentials(self):
        mib = 1024 * 1024
        self._configure_segments(11, [(0, 2, 40 * mib), (2, 5, 30 * mib),
                                      (5, 6, 20 * mib), (6, 11, 50 * mib)])
        request = self._request()
        factories = []
        def connect():
            token = f"page-token-{len(factories) + 1}"
            factories.append(token)
            return self.rest.client(token=token)
        with iter_dataset_range(connect, request) as stream:
            batches = list(stream)
        self.assertEqual([row for batch in batches for row in batch[2].column("id").to_pylist()],
                         list(range(11)))
        self.assertEqual(batches[-1][1], 11)
        plans = [event[2] for event in self.rest.events if event[1] == "/v1/training-datasets/next-page"]
        opens = [event[2] for event in self.rest.events if event[1] == "/v1/training-datasets/open-range"]
        self.assertEqual([(p["start"], p["stop"]) for p in plans], [(0, 11), (2, 11), (6, 11)])
        self.assertEqual([(p["start"], p["stop"]) for p in opens], [(0, 2), (2, 6), (6, 11)])
        self.assertEqual([e[0] for e in self.rest.events], ["GET"] + ["POST", "POST", "GET", "DELETE"] * 3)
        self.assertEqual(factories, ["page-token-1", "page-token-2", "page-token-3"])
        self.assertEqual([token for _, token in self.rest.authorizations],
                         [f"Bearer page-token-{i}" for i in range(1, 4) for _ in range(4)])

    def test_interruption_inside_page_replans_from_durable_global_cursor(self):
        mib = 1024 * 1024
        self._configure_segments(9, [(0, 5, 50 * mib), (5, 9, 30 * mib)])
        request = self._request()
        with iter_dataset_range(self.rest.client, request) as stream:
            start, next_position, batch = next(stream)
            self.assertEqual(batch.column("id").to_pylist(), [0, 1])
        self.assertEqual(self.rest.events[-1][0], "DELETE")
        with iter_dataset_range(self.rest.client, replace(request, start=next_position)) as stream:
            resumed = list(stream)
        self.assertEqual([row for batch in resumed for row in batch[2].column("id").to_pylist()],
                         list(range(2, 9)))
        plans = [event[2] for event in self.rest.events if event[1] == "/v1/training-datasets/next-page"]
        opens = [event[2] for event in self.rest.events if event[1] == "/v1/training-datasets/open-range"]
        self.assertEqual([(p["start"], p["stop"]) for p in plans], [(0, 9), (2, 9), (5, 9)])
        self.assertEqual([(p["start"], p["stop"]) for p in opens], [(0, 5), (2, 5), (5, 9)])
        self.assertEqual(next_position, 2)  # caller-persisted position

    def test_large_mixed_lineage_range_resume_releases_previous_client_batch_before_reading_next(self):
        mib = 1024 * 1024
        self._configure_segments(9, [(0, 5, 50 * mib), (5, 9, 30 * mib)])
        self.flight_server.label_bytes = 4 * mib
        self.rest.manifest["sourceVersions"] = [
            {"sourceId": "lake.raw.iceberg", "format": "ICEBERG", "snapshot": "100"},
            {"sourceId": "lake.raw.lance", "format": "LANCE", "snapshot": "200"},
            {"sourceId": "lake.raw.paimon", "format": "PAIMON", "snapshot": "300"},
        ]
        with self.rest.client() as client:
            status = get_dataset_version_status(client, "lake", "training", "samples", 7)
        self.assertEqual([source.format for source in status.source_versions], ["ICEBERG", "LANCE", "PAIMON"])
        request = replace(self._request(), columns=("id", "label"))
        self.assertEqual(request.manifest.source_versions, status.source_versions)
        checkpoint = DatasetRangeCheckpoint.begin(request)
        delivered = sha256()
        expected = sha256()
        observed_rows = []
        previous = None
        maximum_batch_bytes = 0
        original = QueryBatchStream.__next__

        def monitored(query_stream):
            # The EOF probe retains its undelivered final batch by design; only
            # previously delivered and released application buffers must be gone.
            if previous is not None:
                self.assertTrue(previous() is None, "client generator kept the previous consumed batch alive")
            return original(query_stream)

        def consume(start, stop, batch):
            nonlocal checkpoint, previous, maximum_batch_bytes
            observed_rows.extend(batch.column("id").to_pylist())
            for value in batch.column("label").to_pylist():
                delivered.update(value)
            maximum_batch_bytes = max(maximum_batch_bytes, batch.get_total_buffer_size())
            checkpoint = checkpoint.advance(start, stop)
            previous = ref(batch)

        with patch.object(QueryBatchStream, "__next__", monitored):
            with iter_dataset_range(self.rest.client, request) as stream:
                start, stop, batch = next(stream)
                consume(start, stop, batch)
                iterator_frame = stream.gi_frame
                del batch
            # Frame retention can occur under CPython 3.10 or a debugger.
            # The exited iterator must drop its buffers independently of GC.
            self.assertIsNotNone(iterator_frame)
            self.assertTrue(previous() is None, "closed range iterator still retains the consumed batch")
            checkpoint = DatasetRangeCheckpoint.from_dict(json.loads(json.dumps(checkpoint.to_dict())))
            with iter_dataset_range(self.rest.client, checkpoint.remaining_request(request)) as stream:
                for start, stop, batch in stream:
                    consume(start, stop, batch)
                    del batch
        for value in range(9):
            expected.update(bytes([value % 251]) * self.flight_server.label_bytes)
        self.assertEqual(delivered.digest(), expected.digest())
        self.assertEqual(observed_rows, list(range(9)))
        self.assertTrue(checkpoint.complete)
        self.assertIsNone(checkpoint.remaining_request(request))
        self.assertLessEqual(maximum_batch_bytes, 8 * mib + 100)
        print(f"Verified client rows=9, max batch bytes={maximum_batch_bytes}, "
              f"process Arrow peak bytes={pa.default_memory_pool().max_memory()}")

    def test_persisted_checkpoint_resumes_exact_original_range_and_completed_value_has_no_io(self):
        mib = 1024 * 1024
        self._configure_segments(9, [(0, 5, 50 * mib), (5, 9, 30 * mib)])
        # A logical shard is independent of the transport page or Arrow batch.
        request = replace(self._request(), start=1, stop=8)
        checkpoint = DatasetRangeCheckpoint.begin(request)
        consumed = []
        with iter_dataset_range(self.rest.client, request) as stream:
            start, stop, batch = next(stream)
            self.assertEqual((start, stop), (1, 3))
            consumed.extend(batch.column("id").to_pylist())
            advanced = checkpoint.advance(start, stop)
        self.assertEqual(checkpoint.next_position, 1)
        self.assertEqual(advanced.next_position, 3)
        self.assertEqual(self.rest.events[-1][0], "DELETE")

        restored = DatasetRangeCheckpoint.from_dict(json.loads(json.dumps(advanced.to_dict())))
        self.assertEqual(restored, advanced)
        observed = len(self.rest.events)
        calls = self.flight_server.calls
        # Neither the latest alias nor the same number of rows with different
        # manifest/schema/projection/order/range can reuse a consumed position.
        mismatches = [
            replace(request, manifest=replace(request.manifest, version=8)),
            replace(request, manifest=replace(request.manifest, manifest_sha256="f" * 64)),
            replace(request, manifest=replace(request.manifest, schema_sha256="c" * 64)),
            replace(request, manifest=replace(request.manifest, order_version="another-order")),
            replace(request, columns=("label",)),
            replace(request, start=0),
            replace(request, stop=9),
        ]
        for changed in mismatches:
            with self.subTest(changed=changed):
                with self.assertRaisesRegex(DatasetReadError, "exact manifest, projection or logical range"):
                    restored.remaining_request(changed)
        self.assertEqual(len(self.rest.events), observed)
        self.assertEqual(self.flight_server.calls, calls)

        pending = restored.remaining_request(request)
        self.assertEqual((pending.start, pending.stop, pending.columns), (3, 8, ("id",)))
        with iter_dataset_range(self.rest.client, pending) as stream:
            for start, stop, batch in stream:
                consumed.extend(batch.column("id").to_pylist())
                restored = restored.advance(start, stop)
        self.assertEqual(consumed, list(range(1, 8)))
        self.assertTrue(restored.complete)
        self.assertEqual(restored.next_position, request.stop)
        completed = DatasetRangeCheckpoint.from_dict(json.loads(json.dumps(restored.to_dict())))
        observed = len(self.rest.events)
        calls = self.flight_server.calls
        self.assertIsNone(completed.remaining_request(request))
        self.assertIsNone(completed.remaining_request())
        self.assertEqual(len(self.rest.events), observed)
        self.assertEqual(self.flight_server.calls, calls)
        with self.assertRaises(DatasetReadError):
            completed.advance(8, 9)
        opens = [event[2] for event in self.rest.events if event[1] == "/v1/training-datasets/open-range"]
        self.assertEqual([(p["start"], p["stop"]) for p in opens], [(1, 5), (3, 5), (5, 8)])

    def test_checkpoint_rejects_noncontiguous_or_malformed_saved_state(self):
        request = replace(self._request(), start=1)
        checkpoint = DatasetRangeCheckpoint.begin(request)
        calls = len(self.rest.events)
        for interval in ((0, 2), (2, 3), (1, 1), (1, 4)):
            with self.subTest(interval=interval), self.assertRaises(DatasetReadError):
                checkpoint.advance(*interval)
        with self.assertRaises(ValueError):
            checkpoint.advance(True, 2)
        advanced = checkpoint.advance(1, 2)
        for changed in (
                {"checkpoint_version": True}, {"checkpoint_version": 1}, {"checkpoint_version": 3}, {"next_position": True},
                {"next_position": 0}, {"next_position": 4}, {"extra": "unexpected"},
                {"range": {"start": 1, "stop": 3, "columns": {"id": True}}},
                {"manifest": dict(advanced.to_dict()["manifest"], manifest_sha256="wrong")},
        ):
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                DatasetRangeCheckpoint.from_dict(advanced.to_dict() | changed)
        # Serialized metadata is a detached copy, not shared mutable state.
        saved = advanced.to_dict()
        saved["manifest"]["columns"].clear()
        saved["range"]["columns"].clear()
        self.assertEqual(advanced.request.columns, ("id",))
        self.assertEqual(advanced.request.manifest.columns, ("id", "label"))
        self.assertEqual(len(self.rest.events), calls)

    def test_completed_checkpoint_is_local_after_retention_but_remaining_read_still_expires(self):
        request = self._request()
        expired = replace(request, manifest=replace(request.manifest, retention_until_epoch_ms=1))
        unconsumed = DatasetRangeCheckpoint.begin(expired)
        completed = unconsumed.advance(expired.start, expired.stop)
        restored = DatasetRangeCheckpoint.from_dict(json.loads(json.dumps(completed.to_dict())))
        observed = len(self.rest.events)
        self.assertTrue(restored.complete)
        self.assertIsNone(restored.remaining_request(expired))
        self.assertEqual(len(self.rest.events), observed)
        self.assertEqual(self.flight_server.calls, 0)
        with self.assertRaises(DatasetRangeExpired):
            with iter_dataset_range(self.rest.client, unconsumed.remaining_request(expired)) as stream:
                next(stream)
        self.assertEqual(len(self.rest.events), observed)
        self.assertEqual(self.flight_server.calls, 0)
        with self.assertRaises(ValueError):
            DatasetRangeCheckpoint.begin(None)

    def test_expired_later_page_is_closed_without_retry_then_resumes_acknowledged_cursor(self):
        mib = 1024 * 1024
        self._configure_segments(7, [(0, 2, 60 * mib), (2, 4, 60 * mib), (4, 7, 60 * mib)])
        request = self._request()
        self.rest.read_expiry_overrides[2] = int((datetime.now(timezone.utc) - timedelta(seconds=1)).timestamp() * 1000)
        with iter_dataset_range(self.rest.client, request) as stream:
            start, next_position, batch = next(stream)
            self.assertEqual(batch.column("id").to_pylist(), [0, 1])
            with self.assertRaises(DatasetRangeExpired):
                next(stream)
        self.assertEqual(self.rest.opened, 2)
        self.assertEqual(self.flight_server.calls, 1)
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-2"))
        self.rest.read_expiry_overrides.clear()
        with iter_dataset_range(self.rest.client, replace(request, start=next_position)) as stream:
            resumed = list(stream)
        self.assertEqual([row for batch in resumed for row in batch[2].column("id").to_pylist()],
                         list(range(2, 7)))
        self.assertEqual(self.flight_server.calls, 3)

    def test_invalid_page_echo_progress_or_bounds_never_opens_flight(self):
        request = self._request()
        for changes in ({"pageStop": 0}, {"pageStop": 4}, {"pageStop": True},
                        {"fullObjectBytes": 0}, {"fullObjectBytes": 64 * 1024 * 1024 + 1},
                        {"objectCount": 0}, {"objectCount": 257}, {"uri": "unexpected"}):
            with self.subTest(changes=changes):
                self.rest.plan_changes = changes
                with self.assertRaises(ProtocolError):
                    with iter_dataset_range(self.rest.client, request) as stream:
                        list(stream)
                self.assertEqual(self.rest.events[-1][1], "/v1/training-datasets/next-page")
        self.rest.plan_changes = {}
        self.rest.plan_echo_changes = {"manifestSha256": "f" * 64}
        with self.assertRaisesRegex(ProtocolError, "exact immutable range"):
            with iter_dataset_range(self.rest.client, request) as stream:
                list(stream)
        self.assertEqual(self.rest.opened, 0)
        self.assertEqual(self.flight_server.calls, 0)

    def _snapshot(self, client):
        self.rest.manifest.update(readStrategy="SNAPSHOT", readCapability="SNAPSHOT_SQL",
                                  orderVersion=None, epoch=None, splitRowCounts=None, generation=None, jobId=None, columns=["id"])
        return get_snapshot_dataset_manifest(client, "lake", "training", "samples", 7)

    def test_format_neutral_snapshot_batches_preserve_mixed_source_versions_without_fake_ordinals(self):
        versions = (
            DatasetSourceVersion("lake.raw.iceberg", "ICEBERG", "9007199254740993"),
            DatasetSourceVersion("lake.raw.lance", "LANCE", "17"),
            DatasetSourceVersion("lake.raw.paimon", "PAIMON", "42"),
        )
        self.rest.manifest["sourceVersions"] = [
            {"sourceId": entry.source_id, "format": entry.format, "snapshot": entry.snapshot}
            for entry in versions
        ]
        with self.rest.client() as client:
            self._snapshot(client)
            snapshot = get_dataset_manifest(client, "lake", "training", "samples", 7)
        self.assertIsInstance(snapshot, SnapshotDatasetManifest)
        self.assertEqual(snapshot.source_versions, versions)
        self.assertFalse(hasattr(snapshot, "row_count"))
        self.assertFalse(hasattr(snapshot, "order_version"))
        with iter_dataset_batches(self.rest.client, snapshot) as stream:
            actual = []
            for start, stop, batch in stream:
                self.assertIsNone(start)
                self.assertIsNone(stop)
                actual.extend(batch.column("id").to_pylist())
        self.assertEqual(actual, [0, 1, 2])
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-snapshot"))
        self.assertEqual([event[1] for event in self.rest.events if event[0] == "POST"],
                         ["/v1/training-datasets/lake/training/samples/versions/7/open-snapshot"])

    def test_variable_tensor_borrows_original_arrow_values_over_snapshot_flight(self):
        import struct

        with self.rest.client() as client:
            self._snapshot(client)
            self.rest.manifest.update(columns=["tensor", "shape"], variableTensorColumns=[{
                "column": "tensor", "shapeColumn": "shape", "dtype": "int16", "axes": ["height", "width"],
                "byteOrder": "big", "unit": "mm",
            }])
            snapshot = get_snapshot_dataset_manifest(client, "lake", "training", "samples", 7)
        layout = DatasetVariableTensorLayout("tensor", "shape", "int16", ("height", "width"), "big", "mm")
        self.flight_server.variable_tensors = [(struct.pack(">hh", 12, -5), [1, 2]), (None, None), (b"", [0, 3])]
        with iter_dataset_variable_tensor_batches(self.rest.client, snapshot) as stream:
            arrays = next(stream)["tensor"]
            self.assertEqual(arrays[0].shape, (1, 2))
            self.assertEqual(arrays[0].tolist(), [[12, -5]])
            self.assertFalse(arrays[0].flags.writeable)
            self.assertIsNone(arrays[1])
            self.assertEqual(arrays[2].shape, (0, 3))
            self.assertEqual(list(stream), [])
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-snapshot"))

        for invalid in ((None, [0, 3]), (b"", None), (b"", [3]), (b"", [0, -3]), (b"", [1, 2])):
            self.flight_server.variable_tensors[0] = invalid
            with self.subTest(invalid=invalid), self.assertRaises(ProtocolError):
                with iter_dataset_variable_tensor_batches(self.rest.client, snapshot, (layout,)) as stream:
                    next(stream)
            self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-snapshot"))

    def test_variable_tensor_rejects_caller_override_and_changed_publication_before_open(self):
        with self.rest.client() as client:
            self._snapshot(client)
            self.rest.manifest.update(columns=["tensor", "shape"], variableTensorColumns=[{
                "column": "tensor", "shapeColumn": "shape", "dtype": "int16", "axes": ["height", "width"],
                "byteOrder": "big", "unit": "mm",
            }])
            snapshot = get_snapshot_dataset_manifest(client, "lake", "training", "samples", 7)
        alternate = DatasetVariableTensorLayout("tensor", "shape", "int16", ("height", "width"), "big", "cm")
        with self.assertRaisesRegex(ValueError, "differ from the original"):
            with iter_dataset_variable_tensor_batches(self.rest.client, snapshot, (alternate,)):
                self.fail("Unexpected variable tensor grant")
        self.rest.manifest["variableTensorColumns"][0]["byteOrder"] = "little"
        with self.assertRaisesRegex(ProtocolError, "differs from the exact published"):
            with iter_dataset_variable_tensor_batches(self.rest.client, snapshot):
                self.fail("Unexpected variable tensor grant")
        self.assertFalse(any(method == "POST" for method, _ in self.rest.events))

    def test_fixed_tensor_uses_original_rest_and_flight_and_rejects_bad_lengths(self):
        import struct

        with self.rest.client() as client:
            self._snapshot(client)
            self.rest.manifest.update(columns=["id", "tensor", "empty"], tensorColumns=[
                {"column": "tensor", "dtype": "float32", "shape": [2, 2], "axes": ["height", "width"],
                 "byteOrder": "big", "unit": "mm", "byteLength": 16},
                {"column": "empty", "dtype": "uint8", "shape": [0], "axes": ["points"],
                 "byteOrder": "little", "unit": "1", "byteLength": 0},
            ])
            snapshot = get_snapshot_dataset_manifest(client, "lake", "training", "samples", 7)
        self.flight_server.tensor_values = [struct.pack(">ffff", 0.0, 1.0, -2.5, 3.25), None,
                                            struct.pack(">ffff", 9.0, 0.0, 8.0, 7.0)]
        with iter_dataset_tensor_batches(self.rest.client, snapshot) as stream:
            start, stop, columns = next(stream)
            self.assertEqual((start, stop), (None, None))
            self.assertEqual(columns["tensor"][0].tolist(), [[0.0, 1.0], [-2.5, 3.25]])
            self.assertFalse(columns["tensor"][0].flags.writeable)
            self.assertEqual(columns["empty"][0].shape, (0,))
            self.assertIsNone(columns["tensor"][1])
            self.assertIsNone(columns["empty"][1])
            self.assertEqual(list(stream), [])
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-snapshot"))
        self.flight_server.tensor_values[0] = b"short"
        with self.assertRaisesRegex(ProtocolError, "immutable byte length"):
            with iter_dataset_tensor_batches(self.rest.client, snapshot) as stream:
                next(stream)
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-snapshot"))
        before = self.flight_server.calls
        self.rest.manifest["tensorColumns"][0]["byteOrder"] = "little"
        with self.assertRaisesRegex(ProtocolError, "exact published Dataset manifest"):
            with iter_dataset_tensor_batches(self.rest.client, snapshot):
                self.fail("changed metadata must not open a stream")
        self.assertEqual(self.flight_server.calls, before)

    def test_format_neutral_ordered_batches_checkpoint_preserves_source_vector(self):
        self.rest.manifest["sourceVersions"] = [
            {"sourceId": "lake.raw.iceberg", "format": "ICEBERG", "snapshot": "11"},
            {"sourceId": "lake.raw.paimon", "format": "PAIMON", "snapshot": "22"},
        ]
        with self.rest.client() as client:
            manifest = get_dataset_manifest(client, "lake", "training", "samples", 7)
        self.assertIsInstance(manifest, MaterializedDatasetManifest)
        request = DatasetRangeRequest(manifest, 0, 3, ("id",))
        checkpoint = DatasetRangeCheckpoint.begin(request)
        with iter_dataset_batches(self.rest.client, request) as stream:
            start, stop, batch = next(stream)
            self.assertEqual((start, stop, batch.column("id").to_pylist()), (0, 2, [0, 1]))
            checkpoint = checkpoint.advance(start, stop)
        restored = DatasetRangeCheckpoint.from_dict(json.loads(json.dumps(checkpoint.to_dict())))
        self.assertEqual(restored.request.manifest.source_versions, manifest.source_versions)
        changed_sources = manifest.source_versions[:-1] + (
            DatasetSourceVersion("lake.raw.paimon", "PAIMON", "23"),)
        different = replace(request, manifest=replace(manifest, source_versions=changed_sources))
        with self.assertRaisesRegex(DatasetReadError, "differs from the exact manifest"):
            restored.remaining_request(different)
        with iter_dataset_batches(self.rest.client, restored.remaining_request(request)) as stream:
            start, stop, batch = next(stream)
            self.assertEqual((start, stop, batch.column("id").to_pylist()), (2, 3, [2]))
            restored = restored.advance(start, stop)
        self.assertTrue(restored.complete)
        self.assertEqual(restored.request.manifest.source_versions, manifest.source_versions)
        self.assertEqual([event[0] for event in self.rest.events].count("DELETE"), 2)

    def test_snapshot_stream_has_no_ordinal_contract_and_confirms_actual_query_terminal(self):
        with self.rest.client() as client:
            snapshot = self._snapshot(client)
            self.assertFalse(hasattr(snapshot, "row_count"))
            with self.assertRaisesRegex(ProtocolError, "not an ordered materialization"):
                get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
            with open_snapshot_dataset(client, snapshot) as stream:
                self.assertEqual([x for b in stream for x in b.column("id").to_pylist()], [0, 1, 2])
                self.assertEqual(stream.terminal_status.state, "FINISHED")
            self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-snapshot"))
            self.assertTrue(any(event[1].startswith("/v1/query/fixture-snapshot/state") for event in self.rest.events))

    def test_snapshot_finished_status_must_confirm_the_original_flight_result(self):
        with self.rest.client() as client:
            snapshot = self._snapshot(client)
            close = ("DELETE", "/v1/training-datasets/reads/fixture-snapshot")
            for index, mode in enumerate(("different-stream", "resultless"), 1):
                with self.subTest(mode=mode):
                    self.rest.snapshot_terminal_stream_mode = mode
                    received = []
                    with self.assertRaisesRegex(ProtocolError, "completion differs from its admitted Flight result"):
                        with open_snapshot_dataset(client, snapshot) as stream:
                            for batch in stream:
                                received.extend(batch.column("id").to_pylist())
                    self.assertEqual(received, [0, 1, 2])
                    self.assertIsNone(stream.terminal_status)
                    self.assertEqual(self.rest.events.count(close), index)
                    self.assertEqual(self.rest.events[-1], close)

    def test_snapshot_late_failure_and_early_close_do_not_claim_success(self):
        with self.rest.client() as client:
            snapshot = self._snapshot(client)
            self.rest.snapshot_state = "FAILED"
            with self.assertRaises(QueryError):
                with open_snapshot_dataset(client, snapshot) as stream:
                    for _ in stream:
                        pass
            self.assertIsNone(stream.terminal_status)
            self.assertEqual(self.rest.events[-1][0], "DELETE")
            with open_snapshot_dataset(client, snapshot) as stream:
                self.assertEqual(next(stream).num_rows, 2)
            self.assertIsNone(stream.terminal_status)
            self.assertEqual(self.rest.events[-1][0], "DELETE")

    def test_dataset_identifiers_are_single_route_components(self):
        with self.rest.client() as client:
            for name in ("..", ".", "one/two", "one\\two", "one\nname"):
                with self.subTest(name=name), self.assertRaises(ValueError):
                    get_materialized_dataset_manifest(client, "lake", "training", name, 7)
            self.assertEqual(self.rest.events, [])

    def test_snapshot_has_no_materialized_range_request(self):
        with self.rest.client() as client:
            snapshot = self._snapshot(client)
            with self.assertRaisesRegex(ValueError, "ordered materialized"):
                DatasetRangeRequest(snapshot, 0, 1, ("id",))

    def test_public_lifecycle_status_without_fabricated_read_manifest(self):
        self.rest.manifest.update(state="DEFINED", manifestSha256=None, splitRowCounts=None,
                                  generation=None, jobId=None)
        with self.rest.client() as client:
            status = get_dataset_version_status(client, "lake", "training", "samples", 7)
            self.assertEqual(status.state, "DEFINED")
            self.assertEqual(status.read_strategy, "MATERIALIZED")
            self.assertIsNone(status.row_count)
            self.assertIsNone(status.manifest_sha256)
            with self.assertRaisesRegex(ProtocolError, "not published"):
                get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)

    def test_pending_or_changed_manifest_is_not_admitted(self):
        self.rest.manifest["state"] = "RETIRED"
        with self.assertRaisesRegex(ProtocolError, "not published"):
            self._request()
        self.rest.manifest["state"] = "PUBLISHED"
        self.rest.manifest["version"] = 8
        with self.assertRaisesRegex(ProtocolError, "identity differs"):
            self._request()
        self.assertEqual([x[0] for x in self.rest.events], ["GET", "GET"])


if __name__ == "__main__":
    unittest.main()
