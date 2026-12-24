"""Actual Arrow rows exercise the verifier; this is not a deployed model run."""
import hashlib
import importlib.util
from pathlib import Path
import struct
import unittest

import pyarrow as pa


class RetainedModelVectorWitnessTest(unittest.TestCase):
    def setUp(self):
        source = Path(__file__).resolve().parents[1] / "acceptance/retained_model_vector.py"
        spec = importlib.util.spec_from_file_location("retained_model_vector", source)
        self.module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.module)
        self.metadata = {b"ARROW:extension:name": b"pangrova.vector", b"ARROW:extension:metadata": b"3"}
        self.schema = pa.schema([pa.field("id", pa.int64()), *(
            pa.field(name, pa.string()) for name in ("source_manifest", "source_root", "member_id", "slice_sha", "model_sha")),
            pa.field("embedding", pa.list_(pa.field("item", pa.float32(), nullable=False)), metadata=self.metadata)])
        self.witness = {"dimension": 3, "sourceManifest": "a" * 64, "sourceRoot": "b" * 64,
                        "modelSha256": "c" * 64, "rows": []}
        self.rows, self.outputs = [], {}
        for index, values in enumerate(([1., 2., 3.], [-1.5, 4., 0.25]), 1):
            member = "member-" + str(index)
            sha = hashlib.sha256(member.encode()).hexdigest()
            output = struct.pack("<fff", *values)
            self.rows.append({"id": index, "source_manifest": "a" * 64, "source_root": "b" * 64,
                              "member_id": member, "slice_sha": sha, "model_sha": "c" * 64, "embedding": values})
            self.outputs[member + "-vector"] = output
            self.witness["rows"].append({"id": index, "memberId": member, "sliceSha256": sha,
                                         "outputMemberId": member + "-vector",
                                         "outputSha256": hashlib.sha256(output).hexdigest()})

    def stream(self, rows, schema=None):
        # Arrow's actual schema and physical FLOAT32 list values, not a fabricated
        # vector or model result. The formal deployment test supplies the real stream.
        return pa.RecordBatchReader.from_batches(schema or self.schema,
              pa.Table.from_pylist(rows, schema=schema or self.schema).to_batches(max_chunksize=1))

    def test_exact_rows_and_byte_receipts(self):
        self.module.verify_rows(self.stream(list(reversed(self.rows))), self.witness, self.outputs)
        self.assertEqual(len(self.outputs), 2)

    def test_wrong_model_member_source_coordinate_or_duplicate_fails(self):
        for mutate in (
            {"model_sha": "f" * 64}, {"source_root": "e" * 64},
            {"source_manifest": "d" * 64}, {"slice_sha": "f" * 64},
            {"member_id": "member-2"}, {"id": 2},
            {"embedding": self.rows[1]["embedding"]}, {"embedding": [1., 2.]},
        ):
            with self.subTest(mutate=mutate), self.assertRaises(AssertionError):
                self.module.verify_rows(self.stream([{**self.rows[0], **mutate}, self.rows[1]]),
                                        self.witness, self.outputs)
        with self.assertRaises(AssertionError):
            self.module.verify_rows(self.stream(self.rows[:1]), self.witness, self.outputs)

    def test_missing_dimension_metadata_and_swapped_stage_payload_fail(self):
        field = self.schema.field("embedding")
        schema = self.schema.set(self.schema.get_field_index("embedding"),
                                 field.with_metadata({**self.metadata, b"ARROW:extension:metadata": b"4"}))
        with self.assertRaises(AssertionError):
            self.module.verify_rows(self.stream(self.rows, schema), self.witness, self.outputs)
        with self.assertRaises(AssertionError):
            self.module.verify_rows(self.stream(self.rows), self.witness,
                                    {"member-1-vector": self.outputs["member-2-vector"],
                                     "member-2-vector": self.outputs["member-1-vector"]})
