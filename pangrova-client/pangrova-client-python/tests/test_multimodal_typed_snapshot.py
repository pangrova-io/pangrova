"""Actual TLS SDK/Arrow format fixture for per-row typed multimodal qualification."""
from hashlib import sha256
import json
from pathlib import Path
import struct
import sys
from tempfile import TemporaryDirectory
from threading import Thread
from unittest import TestCase

import pyarrow as pa
import pyarrow.flight as flight
import pyarrow.parquet as parquet

from pangrova.errors import QueryError
from test_dataset_client import FixtureFlight, FixtureRest

_acceptance = Path(__file__).resolve().parents[1] / "acceptance"
sys.path.insert(0, str(_acceptance))
try:
    import multimodal_typed_snapshot as typed
    import fixed_tensor
finally:
    sys.path.remove(str(_acceptance))


def independent_table():
    detection = pa.list_(pa.struct([pa.field("time_ns", pa.int64(), nullable=False),
                                    pa.field("confidence", pa.float64()), pa.field("bbox", pa.list_(pa.float64()))]))
    point_cloud = pa.list_(pa.list_(pa.float64()))
    return pa.table({
        "sample_id": pa.array([11, 22, 33], pa.int64()),
        "time_ns": pa.array([2**60 + 3, 2**60 + 5, 2**60 + 7], pa.int64()),
        "detections": pa.array([[None, {"time_ns": 2**60 + 3, "confidence": 0.0, "bbox": [1.,2.,3.,4.]}],
                                None, []], type=detection),
        "point_cloud": pa.array([[[1., 2., 3.], None], None, []], type=point_cloud),
        "point_values": pa.array([struct.pack(">fff", 1, 2, 3), None, b""], pa.binary()),
        "point_shape": pa.array([[1,3], None, [0,3]], pa.list_(pa.int32())),
        "audio_pcm": pa.array([struct.pack("<hhh",-4,0,7), None, b""], pa.binary()),
        "audio_shape": pa.array([[3], None, [0]], pa.list_(pa.int32())),
        "audio_start_sample": pa.array([9, None, 42], pa.int64()),
        "audio_stop_sample": pa.array([12, None, 42], pa.int64()),
        "rgb": pa.array([bytes(range(12)), None, bytes(range(12,24))], pa.binary()),
        "depth": pa.array([struct.pack("<HHHH", 1, 2, 0, 65535), None, struct.pack("<HHHH", 9,8,7,6)], pa.binary()),
    })


_FIXED = [
    {"column": "rgb", "dtype": "uint8", "shape": [2,2,3], "axes": ["height","width","channel"],
     "byteOrder": "little", "unit": "1", "byteLength": 12},
    {"column": "depth", "dtype": "uint16", "shape": [2,2], "axes": ["height","width"],
     "byteOrder": "little", "unit": "mm", "byteLength": 8},
]
_VARIABLE = [
    {"column": "audio_pcm", "shapeColumn": "audio_shape", "dtype": "int16", "axes": ["sample"],
     "byteOrder": "little", "unit": "pcm"},
    {"column": "point_values", "shapeColumn": "point_shape", "dtype": "float32", "axes": ["point","coordinate"],
     "byteOrder": "big", "unit": "m"},
]


class MixedTypedFlight(FixtureFlight):
    def __init__(self, tls):
        super().__init__(tls)
        self.observed = independent_table().take(pa.array([2,0,1]))

    def do_get(self, context, ticket):
        self.calls += 1
        if ticket.ticket != b"fixture-range-ticket:0:3":
            raise ValueError("Unexpected original snapshot ticket")
        return flight.RecordBatchStream(self.observed)


class TypedSnapshotTest(TestCase):
    def setUp(self):
        root = Path(__file__).resolve().parents[3]
        tls = root / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
        cert, key = tls / "localhost-cert.pem", tls / "localhost-key.pem"
        server = MixedTypedFlight((cert.read_bytes(), key.read_bytes()))
        thread = Thread(target=server.serve)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        self.rest = FixtureRest(server, tls=(str(cert),str(key)))
        self.addCleanup(self.rest.close)
        self.server = server
        self.rest.manifest.update(readStrategy="SNAPSHOT", readCapability="SNAPSHOT_SQL", orderVersion=None,
                                  epoch=None, splitRowCounts=None, generation=None, jobId=None,
                                  columns=independent_table().schema.names, tensorColumns=_FIXED,
                                  variableTensorColumns=_VARIABLE)
        self.scratch = TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        base = Path(self.scratch.name)
        self.oracle_file, self.contract_file = base/"fixture.arrow", base/"contract.json"
        # Real Parquet writer/read with schema-preserving legacy list child names,
        # then independent Arrow IPC persists the exact expected schema and data.
        expected = independent_table()
        p = base/"fixture.parquet"
        parquet.write_table(expected, p, use_compliant_nested_type=False, store_schema=True)
        reopened = parquet.read_table(p)
        self.assertTrue(reopened.schema.equals(expected.schema, check_metadata=True))
        self.assertTrue(reopened.equals(expected, check_metadata=True))
        with pa.OSFile(str(self.oracle_file), "wb") as sink, pa.ipc.new_file(sink, reopened.schema) as writer:
            writer.write_table(reopened)
        self.expected = typed.read_oracle(self.oracle_file, sha256(self.oracle_file.read_bytes()).hexdigest())

    def contract(self, fmt, snapshot):
        source = {"sourceId":"lake.raw.samples", "format":fmt, "snapshot":snapshot}
        self.rest.manifest["sourceVersions"] = [source]
        contract = {"dataset":{"catalog":"lake","schema":"training","name":"samples","version":7,
                                "manifestSha256":"a"*64,"schemaSha256":"b"*64},
                     "source":source, "oracleSha256":sha256(self.oracle_file.read_bytes()).hexdigest(),
                     "fixedTensorColumns":_FIXED, "variableTensorColumns":_VARIABLE}
        self.contract_file.write_text(json.dumps(contract))
        return typed.read_contract(self.contract_file)

    def test_fixed_tensor_source_proof_binds_actual_tls_read_id_to_row_identity(self):
        from pangrova.dataset_client import get_snapshot_dataset_manifest

        first = bytes.fromhex("000000003f800000c020000040500000")
        third = bytes.fromhex("41100000000000004100000040e00000")
        schema = pa.schema([("id", pa.int64()), ("tensor", pa.binary()), ("empty_tensor", pa.binary()),
                            ("variable_tensor", pa.binary()), ("tensor_shape", pa.list_(pa.int32()))])
        table = pa.Table.from_arrays([pa.array([3, 1, 2], pa.int64()), pa.array([third, first, None], pa.binary()),
                                     pa.array([b"", b"", None], pa.binary()), pa.array([third, first, None], pa.binary()),
                                     pa.array([[4, 1], [1, 4], None], pa.list_(pa.int32()))], schema=schema)
        self.server.observed = table
        self.rest.manifest.update(columns=schema.names, tensorColumns=[
            {"column": "tensor", "dtype": "float32", "shape": [2, 2], "axes": ["height", "width"],
             "byteOrder": "big", "unit": "mm", "byteLength": 16},
            {"column": "empty_tensor", "dtype": "uint8", "shape": [0], "axes": ["points"],
             "byteOrder": "little", "unit": "1", "byteLength": 0}], variableTensorColumns=[
            {"column": "variable_tensor", "shapeColumn": "tensor_shape", "dtype": "float32",
             "axes": ["height", "width"], "byteOrder": "big", "unit": "mm"}])
        with self.rest.client() as client:
            manifest = get_snapshot_dataset_manifest(client, "lake", "training", "samples", 7)
        self.assertEqual(fixed_tensor.verify_source_proof(self.rest.client, manifest), "fixture-snapshot")
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-snapshot"))
        self.server.observed = table.set_column(0, "id", pa.array([1, 3, 2], pa.int64()))
        with self.assertRaisesRegex(AssertionError, "exact original row IDs"):
            fixed_tensor.verify_source_proof(self.rest.client, manifest)
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-snapshot"))
        self.server.observed = table.set_column(0, "id", pa.array([3, 3, 2], pa.int64()))
        with self.assertRaisesRegex(AssertionError, "duplicate or unexpected row ID"):
            fixed_tensor.verify_source_proof(self.rest.client, manifest)
        self.assertEqual(self.rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-snapshot"))

    def test_local_tls_all_declared_formats_preserve_same_row_tensors_and_nested_fields(self):
        for fmt, token in (("ICEBERG","100"),("LANCE","200"),("PAIMON","300")):
            receipt = typed.verify_typed_snapshot(self.rest.client, self.contract(fmt, token), self.expected)
            self.assertEqual(receipt["rows"], 3)
            self.assertEqual(receipt["source"]["format"], fmt)
            self.assertEqual(self.rest.events[-1], ("DELETE","/v1/training-datasets/reads/fixture-snapshot"))
        self.assertEqual(self.server.calls, 3)

    def test_same_multiset_swapped_between_samples_is_not_the_original_case(self):
        contract = self.contract("LANCE","200")
        original = independent_table()
        pos = original.schema.get_field_index("rgb")
        altered = original.set_column(pos, original.schema.field(pos), original.column(pos).take(pa.array([2,1,0])))
        self.server.observed = altered
        with self.assertRaisesRegex(ValueError, "typed value"):
            typed.verify_typed_snapshot(self.rest.client, contract, self.expected)

    def test_null_empty_offset_schema_and_terminal_failures_cannot_pass(self):
        contract = self.contract("ICEBERG","100")
        original = independent_table()
        position = original.schema.get_field_index("detections")
        detection = original.column(position).chunk(0)
        # The logical value is unchanged, but the original null slot has gained
        # a hidden child interval. Do not let a logical equals() alone admit it.
        hidden = pa.ListArray.from_arrays(pa.array([0,2,3,3], pa.int32()),
                    pa.concat_arrays([detection.values, detection.values.slice(1,1)]),
                    mask=pa.array([False,True,False]))
        self.assertTrue(hidden.equals(detection))
        self.server.observed = original.set_column(position, original.schema.field(position), hidden)
        with self.assertRaisesRegex(ValueError, "logical offset or validity"):
            typed.verify_typed_snapshot(self.rest.client, contract, self.expected)
        changed = original.schema.set(position, pa.field("detections", pa.list_(pa.field("different",
                          detection.type.value_type))))
        self.server.observed = original.cast(changed)
        with self.assertRaisesRegex(ValueError, "Arrow schema changed"):
            typed.verify_typed_snapshot(self.rest.client, contract, self.expected)
        self.server.observed = original
        self.rest.snapshot_state = "FAILED"
        with self.assertRaises(QueryError):
            typed.verify_typed_snapshot(self.rest.client, contract, self.expected)
        self.assertEqual(self.rest.events[-1], ("DELETE","/v1/training-datasets/reads/fixture-snapshot"))

    def test_immutable_tensor_layout_or_source_digest_changes_fail_before_flight(self):
        contract = self.contract("PAIMON","300")
        with self.assertRaisesRegex(ValueError, "source digest"):
            typed.read_oracle(self.oracle_file, "e"*64)
        self.rest.manifest["tensorColumns"] = [_FIXED[0] | {"unit":"mm"}, _FIXED[1]]
        with self.assertRaisesRegex(ValueError, "tensor schema"):
            typed.verify_typed_snapshot(self.rest.client, contract, self.expected)
        self.assertEqual(self.server.calls, 0)
