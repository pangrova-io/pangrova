"""Canonical managed FILE metadata over actual Arrow and loopback Dataset Flight."""

from datetime import datetime
import hashlib
from threading import Thread
import tracemalloc
import unittest

import pyarrow as pa
import pyarrow.flight as flight

from pangrova import Client, ProtocolError
from pangrova.dataset import DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest, iter_dataset_range
from pangrova.files import ManagedFileReference, iter_managed_file_references
from test_client import CoordinatorFixture, coordinator
from test_dataset_client import FixtureRest
from test_flight import result_server, streaming_status


FILE_TYPE = pa.struct([
    ("uri", pa.string()), ("mime_type", pa.string()), ("size", pa.int64()),
    ("checksum", pa.string()), ("created_at", pa.timestamp("us")),
])


def metadata(payload: bytes, mime_type: str) -> dict:
    checksum = hashlib.sha256(payload).hexdigest()
    return {"uri": "pangrova-blob://v2/" + "b" * 64 + "/" + "c" * 64 + "/" + checksum,
            "mime_type": mime_type, "size": len(payload), "checksum": checksum,
            "created_at": datetime(2026, 11, 30, 1, 2, 3)}


def reference(row: dict) -> ManagedFileReference:
    return ManagedFileReference(*(row[field] for field in ("uri", "mime_type", "size", "checksum")))


class MetadataFlight(flight.FlightServerBase):
    def __init__(self, rows):
        self.endpoint_host = "127.0.0.1"
        self.endpoint_protocol = "grpc"
        super().__init__(location=f"{self.endpoint_protocol}://{self.endpoint_host}:0")
        self.rows = rows
        self.calls = 0

    def do_get(self, context, ticket):
        self.calls += 1
        prefix, start, stop = ticket.ticket.decode().split(":")
        if prefix != "fixture-range-ticket":
            raise ValueError("unexpected fixture ticket")
        values = self.rows[int(start):int(stop)]
        projection = pa.schema(list(FILE_TYPE)[:4])
        batches = [pa.record_batch([
            pa.array([row[field.name] if row is not None else None for row in values[index:index + 2]],
                     type=field.type) for field in projection], schema=projection)
            for index in range(0, len(values), 2)]
        return flight.RecordBatchStream(pa.Table.from_batches(batches))


class ManagedFileReferenceTest(unittest.TestCase):
    def test_reference_matches_canonical_worker_wire(self):
        row = metadata(b"", "image/png")
        ref = ManagedFileReference(row["uri"], " IMAGE/PNG ", 0, row["checksum"].upper())
        self.assertEqual(ref, reference(row))
        self.assertNotIn(row["uri"], repr(ref))
        for values in (
            {"uri": "pangrova-blob://v2/incomplete/" + row["checksum"]},
            {"uri": row["uri"] + "/"},
            {"checksum": "f" * 64}, {"checksum": "pending"},
            {"mime_type": None}, {"mime_type": "not-a-mime"},
            {"size": -1}, {"size": True}, {"size": 1 << 63},
        ):
            changed = row | values
            with self.subTest(field=tuple(values)), self.assertRaises(ValueError):
                reference(changed)

    def test_arrow_null_parent_and_exact_schema(self):
        first = metadata(b"image", "image/png")
        second = metadata(b"document", "application/pdf")
        columns = [pa.array([first[field.name], second[field.name]], type=field.type) for field in FILE_TYPE]
        masked = pa.StructArray.from_arrays(columns, fields=list(FILE_TYPE), mask=pa.array([True, False]))
        values = pa.chunked_array([masked.slice(0, 1), masked.slice(1, 1)])
        self.assertEqual(list(iter_managed_file_references(values)), [None, reference(second)])
        self.assertEqual(masked.field("created_at")[1].as_py(), second["created_at"])
        projected = pa.record_batch(columns[:4], schema=pa.schema(list(FILE_TYPE)[:4]))
        self.assertEqual(list(iter_managed_file_references(projected)), [reference(first), reference(second)])
        partial = projected.set_column(2, "size", pa.array([None, second["size"]], type=pa.int64()))
        with self.assertRaisesRegex(ProtocolError, "Invalid managed FILE reference"):
            next(iter_managed_file_references(partial))
        with self.assertRaisesRegex(ProtocolError, "exact managed FILE scalar projection"):
            next(iter_managed_file_references(projected.select(["uri", "size", "checksum"])))
        malformed = pa.array([first | {"size": None}], type=FILE_TYPE)
        with self.assertRaisesRegex(ProtocolError, "Invalid managed FILE reference"):
            next(iter_managed_file_references(malformed))
        wrong_schema = pa.array([first], type=pa.struct([field for field in FILE_TYPE if field.name != "created_at"]))
        with self.assertRaisesRegex(ProtocolError, "full managed FILE Arrow struct"):
            next(iter_managed_file_references(wrong_schema))
        wrong_type = pa.array([first], type=pa.struct([
            pa.field("size", pa.int32()) if field.name == "size" else field for field in FILE_TYPE]))
        with self.assertRaisesRegex(ProtocolError, "field types differ"):
            next(iter_managed_file_references(wrong_type))

    def test_arrow_metadata_iteration_does_not_materialize_the_column(self):
        row = metadata(b"image", "image/png")
        expected = reference(row)
        column = pa.array([row] * 65536, type=FILE_TYPE)
        count = 0
        # Measure incremental Python metadata conversion only; the caller's
        # Arrow buffer was already allocated and is intentionally not counted.
        tracemalloc.start()
        try:
            for ref in iter_managed_file_references(column):
                if ref != expected:
                    self.fail("metadata identity changed during Arrow iteration")
                count += 1
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        self.assertEqual(count, len(column))
        self.assertLess(peak, 1024 * 1024)
        print(f"FILE metadata decode Python incremental peak: {peak} bytes ({count} rows)")

    def test_actual_sql_http_flight_reads_full_file_struct(self):
        first = metadata(b"image", "image/png")
        second = metadata(b"document", "application/pdf")
        fixture = CoordinatorFixture()
        with result_server() as server:
            server.schema = pa.schema([("attachment", FILE_TYPE)])
            server.batches = [pa.record_batch([pa.array([first, None], type=FILE_TYPE)], schema=server.schema),
                              pa.record_batch([pa.array([second], type=FILE_TYPE)], schema=server.schema)]

            def response(method, path, body):
                if path == "/v1/query/submit":
                    return 200, fixture.receipt(body)
                return 200, streaming_status(fixture, server)

            fixture.override = response
            with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
                with client.submit("SELECT attachment FROM media").batches() as batches:
                    refs = [ref for batch in batches
                            for ref in iter_managed_file_references(batch.column("attachment"))]
                    self.assertEqual(batches.terminal_status.state, "FINISHED")
                self.assertEqual(refs, [reference(first), None, reference(second)])

    def test_actual_dataset_http_flight_retains_metadata_identity_and_nulls(self):
        first = metadata(b"image", "image/png")
        second = metadata(b"document", "application/pdf")
        server = MetadataFlight([first, None, second])
        thread = Thread(target=server.serve)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        rest = FixtureRest(server)
        self.addCleanup(rest.close)
        # The current server permits scalar Dataset outputs, not FILE/ROW.
        rest.manifest["columns"] = [field.name for field in list(FILE_TYPE)[:4]]
        with rest.client() as client:
            manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        request = DatasetRangeRequest(manifest, 0, manifest.row_count, tuple(rest.manifest["columns"]))
        refs = []
        offsets = []
        with iter_dataset_range(rest.client, request) as stream:
            for start, stop, batch in stream:
                offsets.append((start, stop))
                refs.extend(iter_managed_file_references(batch))
        self.assertEqual(offsets, [(0, 2), (2, 3)])
        self.assertEqual(refs, [reference(first), None, reference(second)])
        self.assertEqual(rest.range_observations, [("fixture-read-1", "FINISHED")])
        self.assertEqual(rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-1"))
        self.assertEqual(server.calls, 1)


if __name__ == "__main__":
    unittest.main()
