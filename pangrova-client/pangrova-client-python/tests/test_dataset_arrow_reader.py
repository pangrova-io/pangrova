"""Ordinary Arrow reader integration over the existing real TLS REST/Flight fixtures."""

from base64 import b64decode, b64encode
from hashlib import sha256
from io import BytesIO, RawIOBase
from pathlib import Path
from threading import Thread
from tempfile import TemporaryDirectory
import unittest

import pyarrow as pa
import pyarrow.dataset as ds

from pangrova import ProtocolError
from pangrova.dataset import DatasetRangeRequest
from pangrova.dataset_client import (
    export_dataset_range_arrow_ipc,
    export_empty_dataset_arrow_ipc,
    export_logical_dataset_range_arrow_ipc,
    export_snapshot_dataset_arrow_ipc,
    get_materialized_dataset_manifest,
    get_snapshot_dataset_manifest,
    next_dataset_page,
    open_dataset_record_batch_reader,
)
from test_dataset_client import FixtureFlight, FixtureRest


class DatasetArrowReaderTest(unittest.TestCase):
    def setUp(self):
        tls = (Path(__file__).resolve().parents[3]
               / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls")
        cert = tls / "localhost-cert.pem"
        key = tls / "localhost-key.pem"
        self.flight = FixtureFlight((cert.read_bytes(), key.read_bytes()))
        flight_thread = Thread(target=self.flight.serve)
        flight_thread.start()
        self.addCleanup(flight_thread.join)
        self.addCleanup(self.flight.shutdown)
        self.rest = FixtureRest(self.flight, tls=(str(cert), str(key)))
        self.addCleanup(self.rest.close)
        self.rest.manifest["columns"] = ["id"]
        self.rest.manifest["sourceVersions"] = [
            {"sourceId": "lake.raw.camera", "format": "LANCE", "snapshot": "6"},
            {"sourceId": "lake.raw.events", "format": "PAIMON", "snapshot": "8"},
            {"sourceId": "lake.raw.labels", "format": "ICEBERG", "snapshot": "10"},
        ]

    def snapshot(self):
        self.rest.manifest.update(readStrategy="SNAPSHOT", readCapability="SNAPSHOT_SQL")
        for field in ("orderVersion", "epoch", "splitRowCounts", "generation", "jobId"):
            del self.rest.manifest[field]
        with self.rest.client() as client:
            return get_snapshot_dataset_manifest(client, "lake", "training", "samples", 7)

    def range(self):
        self.flight.rows = list(range(7))
        self.rest.manifest["splitRowCounts"] = {"all": 7}
        self.rest.segments = [(0, 4, 48 << 20), (4, 7, 48 << 20)]
        with self.rest.client() as client:
            manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        return DatasetRangeRequest(manifest, 0, 7, tuple(self.rest.manifest["columns"]))

    def _empty_materialized(self):
        schema = pa.schema([
            pa.field("frame_id", pa.int64(), nullable=False),
            pa.field("observations", pa.list_(pa.field("item", pa.struct([
                pa.field("clock", pa.timestamp("ns", tz="UTC"), nullable=False),
                pa.field("depth", pa.decimal128(23, 7), metadata={b"unit": b"meters"}),
            ]), nullable=False)), metadata={b"role": b"sensor"}),
        ], metadata={b"dataset": b"episode"})
        self.rest.manifest.update(columns=schema.names, splitRowCounts={"all": 0})
        with self.rest.client() as client:
            manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        output = pa.BufferOutputStream()
        with pa.ipc.new_stream(output, schema):
            pass
        return manifest, schema, output.getvalue().to_pybytes()

    @staticmethod
    def _empty_evidence(manifest, data):
        return {"format": "ARROW_IPC_SCHEMA_STREAM_V1", "logicalSchemaSha256": manifest.schema_sha256,
                "ipcSha256": sha256(data).hexdigest(), "ipcBase64": b64encode(data).decode("ascii")}

    def test_materialized_zero_rows_preserve_published_nested_schema_without_flight(self):
        manifest, expected, data = self._empty_materialized()
        self.rest.schema_response = {"arrowSchema": self._empty_evidence(manifest, data)}
        with open_dataset_record_batch_reader(lambda: self.rest.client("ordinary-token"), manifest) as reader:
            with pa.RecordBatchReader.from_stream(reader) as consumer:
                self.assertTrue(consumer.schema.equals(expected, check_metadata=True))
                self.assertEqual(list(consumer), [])
        path = "/v1/training-datasets/lake/training/samples/versions/7"
        self.assertEqual(self.rest.events, [("GET", path), ("GET", path + "?includeArrowSchema=true")])
        self.assertEqual(self.rest.authorizations, [(path + "?includeArrowSchema=true", "Bearer ordinary-token")])
        self.assertEqual(self.flight.calls, 0)

    def test_empty_materialization_refuses_stale_absent_and_contradictory_publication_evidence(self):
        manifest, schema, data = self._empty_materialized()
        proof = self._empty_evidence(manifest, data)
        batch_stream = pa.BufferOutputStream()
        with pa.ipc.new_stream(batch_stream, schema) as writer:
            writer.write_batch(pa.record_batch([[], []], schema=schema))
        for update in ({}, {"state": "RETIRING"}, {"splitRowCounts": {"all": 1}, "arrowSchema": proof},
                       {"manifestSha256": "0" * 64, "arrowSchema": proof},
                       {"arrowSchema": proof | {"logicalSchemaSha256": "c" * 64}},
                       {"arrowSchema": proof | {"ipcSha256": "0" * 64}},
                       {"arrowSchema": proof | {"ipcBase64": "-"}},
                       {"arrowSchema": self._empty_evidence(manifest, data[:-8])},
                       {"arrowSchema": self._empty_evidence(manifest, data + data)},
                       {"arrowSchema": self._empty_evidence(manifest, batch_stream.getvalue().to_pybytes())}):
            with self.subTest(fields=list(update)):
                self.rest.schema_response = update
                with self.assertRaises(ProtocolError):
                    with open_dataset_record_batch_reader(self.rest.client, manifest):
                        self.fail("unexpected reader")
        self.assertEqual(self.flight.calls, 0)
        self.assertTrue(all(event[0] == "GET" for event in self.rest.events))

    def test_zero_row_export_requires_v1_framing_and_canonical_base64(self):
        manifest, schema, original = self._empty_materialized()
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, schema, options=pa.ipc.IpcWriteOptions(use_legacy_format=True)):
            pass
        # This is a readable Arrow stream, but the schema message still has a
        # legacy four-byte header, not the eight-byte header required by V1.
        legacy = sink.getvalue().to_pybytes()[:-4] + original[-8:]
        with pa.ipc.open_stream(legacy) as reader:
            self.assertTrue(reader.schema.equals(schema, check_metadata=True))
        proof = self._empty_evidence(manifest, original)
        canonical = proof["ipcBase64"]
        if canonical.endswith("="):
            # Python's strict decoder still ignores unused bits in the last sextet.
            alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
            last = len(canonical.rstrip("=")) - 1
            alternate = canonical[:last] + alphabet[alphabet.index(canonical[last]) ^ 1] + canonical[last + 1:]
        else:
            alternate = canonical + "="
        self.assertEqual(b64decode(alternate, validate=True), original)
        for candidate in (self._empty_evidence(manifest, legacy), proof | {"ipcBase64": alternate}):
            with self.subTest(candidate=candidate["ipcSha256"]):
                self.rest.schema_response = {"arrowSchema": candidate}
                output = BytesIO()
                with self.rest.client() as client, self.assertRaises(ProtocolError):
                    export_empty_dataset_arrow_ipc(client, manifest, output)
                self.assertEqual(output.getvalue(), b"")
        self.assertEqual(self.flight.calls, 0)

    def test_exact_empty_materialized_ipc_export_preserves_original_schema_bytes_and_sink(self):
        manifest, expected, data = self._empty_materialized()
        self.rest.schema_response = {"arrowSchema": self._empty_evidence(manifest, data)}

        class ShortSink(RawIOBase):
            def __init__(self):
                super().__init__()
                self.target = BytesIO()
                self.writes = 0

            def writable(self):
                return True

            def write(self, data):
                self.writes += 1
                return self.target.write(memoryview(data)[:37])

        raw = ShortSink()
        with self.rest.client("ordinary-token") as client:
            self.assertEqual(export_empty_dataset_arrow_ipc(client, manifest, raw, timeout=15), 0)
            self.assertFalse(raw.closed)
            self.assertGreater(raw.writes, 1)
            self.assertEqual(raw.target.getvalue(), data)
            with pa.ipc.open_stream(raw.target.getvalue()) as reader:
                self.assertTrue(reader.schema.equals(expected, check_metadata=True))
                self.assertEqual(list(reader), [])
            with TemporaryDirectory() as directory:
                path = Path(directory) / "empty.arrow"
                with pa.OSFile(str(path), "wb") as output:
                    self.assertEqual(export_empty_dataset_arrow_ipc(client, manifest, output), 0)
                    self.assertFalse(output.closed)
                self.assertEqual(path.read_bytes(), data)
                with pa.memory_map(str(path), "r") as source, pa.ipc.open_stream(source) as reader:
                    self.assertTrue(reader.schema.equals(expected, check_metadata=True))
                    self.assertEqual(list(reader), [])
        path = "/v1/training-datasets/lake/training/samples/versions/7"
        self.assertEqual(self.rest.events, [
            ("GET", path), ("GET", path + "?includeArrowSchema=true"), ("GET", path + "?includeArrowSchema=true")
        ])
        self.assertEqual(self.rest.authorizations, [(path + "?includeArrowSchema=true", "Bearer ordinary-token")] * 2)
        self.assertEqual(self.flight.calls, 0)

    def test_empty_ipc_export_requires_empty_publication_before_writing(self):
        request = self.range()
        before = list(self.rest.events)
        output = BytesIO()
        with self.rest.client() as client:
            with self.assertRaisesRegex(ValueError, "explicit ordered range"):
                export_empty_dataset_arrow_ipc(client, request.manifest, output)
        self.assertEqual(output.getvalue(), b"")
        self.assertFalse(output.closed)
        self.assertEqual(self.rest.events, before)
        self.assertEqual(self.flight.calls, 0)

    def test_nonempty_materialized_reader_still_needs_explicit_range(self):
        manifest = self.range().manifest
        before = list(self.rest.events)
        with self.assertRaisesRegex(ValueError, "explicit ordered range"):
            with open_dataset_record_batch_reader(self.rest.client, manifest):
                self.fail("unexpected reader")
        self.assertEqual(self.rest.events, before)
        self.assertEqual(self.flight.calls, 0)

    def test_zero_row_snapshot_retains_schema_through_actual_arrow_c_stream(self):
        self.flight.rows = []
        snapshot = self.snapshot()
        with open_dataset_record_batch_reader(self.rest.client, snapshot) as reader:
            self.assertIsInstance(reader, pa.RecordBatchReader)
            self.assertEqual(reader.schema, pa.schema([("id", pa.int64())]))
            with pa.RecordBatchReader.from_stream(reader) as imported:
                self.assertEqual(imported.schema, reader.schema)
                self.assertEqual(list(imported), [])
        self.assertEqual(self.flight.calls, 1)
        self.assertTrue(any(event[0] == "GET" and "/v1/query/fixture-snapshot/state" in event[1]
                            for event in self.rest.events))
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-snapshot"))

    def test_cross_page_c_stream_keeps_exact_values_schema_and_close_order(self):
        self.flight.label_bytes = 4096
        self.flight.label_metadata = {b"semantic": b"sample"}
        self.flight.schema_metadata = {b"dataset": b"training"}
        self.rest.manifest["columns"] = ["id", "label"]
        request = self.range()
        values = []
        expected = pa.schema([pa.field("id", pa.int64()), pa.field("label", pa.binary(),
                              metadata={b"semantic": b"sample"})],
                             metadata={b"dataset": b"training"})
        with open_dataset_record_batch_reader(self.rest.client, request) as reader:
            self.assertTrue(reader.schema.equals(expected, check_metadata=True))
            with pa.RecordBatchReader.from_stream(reader) as imported:
                for batch in imported:
                    self.assertTrue(batch.schema.equals(expected, check_metadata=True))
                    self.assertLessEqual(batch.num_rows, 2)
                    values.extend(zip(batch.column("id").to_pylist(), batch.column("label").to_pylist()))
        self.assertEqual(values, [(i, bytes([i]) * 4096) for i in range(7)])
        self.assertEqual(self.flight.calls, 2)
        operations = [event for event in self.rest.events if event[0] in ("POST", "DELETE")]
        self.assertEqual([event[1] for event in operations], [
            "/v1/training-datasets/next-page", "/v1/training-datasets/open-range",
            "/v1/training-datasets/reads/fixture-read-1",
            "/v1/training-datasets/next-page", "/v1/training-datasets/open-range",
            "/v1/training-datasets/reads/fixture-read-2"])
        self.assertEqual([(event[2]["start"], event[2]["stop"]) for event in operations
                          if event[1] == "/v1/training-datasets/open-range"], [(0, 4), (4, 7)])
        self.assertEqual(self.rest.range_observations,
                         [("fixture-read-1", "FINISHED"), ("fixture-read-2", "FINISHED")])

    def test_official_scanner_consumes_ordered_reader_without_materializing_input(self):
        request = self.range()
        selected = []
        with open_dataset_record_batch_reader(self.rest.client, request, timeout=15) as reader:
            scanner = ds.Scanner.from_batches(reader, columns=["id"], filter=ds.field("id") >= 3,
                                              batch_size=2, use_threads=False,
                                              batch_readahead=0, fragment_readahead=0)
            for batch in scanner.to_batches():
                self.assertLessEqual(batch.num_rows, 2)
                selected.extend(batch.column("id").to_pylist())
        self.assertEqual(selected, [3, 4, 5, 6])
        self.assertEqual(self.flight.calls, 2)
        self.assertEqual(self.rest.range_observations,
                         [("fixture-read-1", "FINISHED"), ("fixture-read-2", "FINISHED")])
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-2"))

    def test_early_external_reader_close_does_not_plan_next_page(self):
        request = self.range()
        with open_dataset_record_batch_reader(self.rest.client, request) as reader:
            with pa.RecordBatchReader.from_stream(reader) as imported:
                self.assertEqual(imported.read_next_batch().column("id").to_pylist(), [0, 1])
        self.assertEqual(self.flight.calls, 1)
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-1"))
        self.assertEqual([event[1] for event in self.rest.events if event[0] == "POST"], [
            "/v1/training-datasets/next-page", "/v1/training-datasets/open-range"])

    def test_materialized_reader_closed_before_consuming_first_batch(self):
        request = self.range()
        with open_dataset_record_batch_reader(self.rest.client, request) as reader:
            self.assertEqual(reader.schema.names, ["id"])
            reader.close()
        self.assertEqual(self.flight.calls, 1)
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-1"))
        self.assertEqual([event[1] for event in self.rest.events if event[0] == "POST"], [
            "/v1/training-datasets/next-page", "/v1/training-datasets/open-range"])

    def test_ipc_output_rejects_opaque_arrow_wrappers_before_admission(self):
        class ShortSink(RawIOBase):
            def __init__(self):
                super().__init__()
                self.target = BytesIO()
                self.short_writes = 0

            def writable(self):
                return True

            def tell(self):
                return self.target.tell()

            def write(self, data):
                count = self.target.write(memoryview(data)[:1024])
                if count < len(data):
                    self.short_writes += 1
                return count

        def reject(export):
            for number in range(3):
                raw = ShortSink()
                with pa.PythonFile(raw, mode="w") as bridge:
                    # Create only the wrapper currently under test.
                    if number == 0:
                        wrapper = bridge
                    elif number == 1:
                        wrapper = pa.BufferedOutputStream(bridge, buffer_size=4096)
                    else:
                        wrapper = pa.CompressedOutputStream(bridge, compression="gzip")
                    with wrapper:
                        before = list(self.rest.events)
                        calls, length = self.flight.calls, raw.tell()
                        with self.assertRaisesRegex(ValueError, "direct Python binary sink"):
                            export(wrapper)
                        self.assertFalse(wrapper.closed)
                        self.assertEqual(raw.tell(), length)
                        self.assertEqual(self.rest.events, before)
                        self.assertEqual(self.flight.calls, calls)

        def exercise(export, expected):
            reject(export)
            raw = ShortSink()
            self.assertEqual(export(raw), len(expected))
            self.assertFalse(raw.closed)
            self.assertGreater(raw.short_writes, 0)
            with pa.ipc.open_stream(raw.target.getvalue()) as reader:
                self.assertEqual(reader.schema.field("label").metadata, {b"role": b"media"})
                self.assertEqual(reader.schema.metadata, {b"dataset": b"supply"})
                self.assertEqual(reader.read_all().to_pydict(),
                                 {"id": expected, "label": [bytes([i]) * 4096 for i in expected]})

        self.flight.label_bytes = 4096
        self.flight.label_metadata = {b"role": b"media"}
        self.flight.schema_metadata = {b"dataset": b"supply"}
        self.rest.manifest["columns"] = ["id", "label"]
        request = self.range()
        with self.rest.client() as client:
            page = next_dataset_page(client, request)
            exercise(lambda output: export_dataset_range_arrow_ipc(client, page.request, output),
                     [0, 1, 2, 3])
        exercise(lambda output: export_logical_dataset_range_arrow_ipc(self.rest.client, request, output),
                 list(range(7)))
        # A real native file path retains the existing direct output behavior.
        with TemporaryDirectory() as directory:
            path = str(Path(directory) / "native.arrow")
            with pa.OSFile(path, "wb") as output:
                self.assertEqual(export_logical_dataset_range_arrow_ipc(self.rest.client, request, output), 7)
                self.assertFalse(output.closed)
            with pa.memory_map(path, "r") as source, pa.ipc.open_stream(source) as reader:
                self.assertEqual(reader.read_all().column("id").to_pylist(), list(range(7)))
        snapshot = self.snapshot()
        self.flight.rows = [0, 1, 2]
        with self.rest.client() as client:
            exercise(lambda output: export_snapshot_dataset_arrow_ipc(client, snapshot, output),
                     [0, 1, 2])
        self.assertEqual(self.flight.calls, 6)
        self.assertEqual(self.rest.range_observations,
                         [(f"fixture-read-{i}", "FINISHED") for i in range(1, 6)])
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-snapshot"))

    def test_snapshot_nonempty_arrow_reader_keeps_ordinary_query_terminal(self):
        snapshot = self.snapshot()
        values = []
        with open_dataset_record_batch_reader(self.rest.client, snapshot) as reader:
            for batch in reader:
                values.extend(batch.column("id").to_pylist())
        self.assertEqual(values, [0, 1, 2])
        self.assertEqual(self.flight.calls, 1)
        self.assertTrue(any(event[0] == "GET" and "/v1/query/fixture-snapshot/state" in event[1]
                            for event in self.rest.events))
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-snapshot"))


if __name__ == "__main__":
    unittest.main()
