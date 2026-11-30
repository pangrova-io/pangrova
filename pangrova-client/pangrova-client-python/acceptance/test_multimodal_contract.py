"""Local corpus/proof contract tests; never pretend to be a deployed P2 test."""

from __future__ import annotations

import hashlib
import io
import json
from pathlib import Path
import struct
import tempfile
import unittest
import zlib

import multimodal as pilot


class FixtureTest(unittest.TestCase):
    def test_deterministic_distinct_fixture_rows(self):
        first = pilot.corpus()
        second = pilot.corpus()
        self.assertEqual(first, second)
        self.assertEqual(7, len(first))
        self.assertEqual({"image/png", "application/pdf", "text/plain"}, {item.mime for item in first})
        self.assertEqual(len(first), len({item.sha256 for item in first}))
        self.assertEqual(len(first), len({item.label for item in first}))
        self.assertEqual(len(first), len({item.name for item in first}))

    def test_png_chunks_valid_crc_and_pixel_geometry(self):
        for shape, color in (("red", b"\xff\x00\x00"), ("blue", b"\x00\x00\xff"), ("green", b"\x00\x80\x00")):
            png = pilot.png(shape)
            self.assertEqual(b"\x89PNG\r\n\x1a\n", png[:8])
            offset, body = 8, bytearray()
            while offset < len(png):
                length = struct.unpack(">I", png[offset:offset + 4])[0]
                kind = png[offset + 4:offset + 8]
                content = png[offset + 8:offset + 8 + length]
                crc = struct.unpack(">I", png[offset + 8 + length:offset + 12 + length])[0]
                self.assertEqual(zlib.crc32(kind + content) & 0xFFFFFFFF, crc)
                if kind == b"IDAT":
                    body.extend(content)
                offset += length + 12
            self.assertEqual(len(png), offset)
            raw = zlib.decompress(body)
            self.assertEqual(224 * (224 * 3 + 1), len(raw))
            stride = 224 * 3 + 1
            self.assertEqual(color, raw[112 * stride + 1 + 112 * 3:112 * stride + 1 + 113 * 3])
            self.assertEqual(b"\xff\xff\xff", raw[1:4])

    def test_pdf_xref_points_to_every_real_object(self):
        data = pilot.pdf("Geometry specification. Red square.")
        self.assertTrue(data.startswith(b"%PDF-1.4"))
        xref = int(data.split(b"startxref\n")[1].splitlines()[0])
        self.assertEqual(b"xref", data[xref:xref + 4])
        records = data[xref:].splitlines()[3:8]
        for number, entry in enumerate(records, 1):
            offset = int(entry[:10])
            self.assertTrue(data[offset:].startswith(f"{number} 0 obj".encode()))
        self.assertIn(b"(Geometry specification. Red square.)", data)

    def test_managed_metadata_receipt_rejects_duplicate_and_mutated_row(self):
        items = pilot.corpus()
        expected = {item.name: item for item in items}
        versions = {item.name: f"version-{index}" for index, item in enumerate(items)}
        rows = [{"source_path": item.name, "source_version": versions[item.name],
                 "mime_type": item.mime, "size_bytes": len(item.data), "checksum": item.sha256,
                 "file_uri": "pangrova-blob://v2/" + "a" * 64 + "/" + "b" * 64 + "/" + item.sha256,
                 "source_row_id": f"row-{index}", "source_stage_id": "stage-id"}
                for index, item in enumerate(items)]
        self.assertEqual(len(items), len(pilot.verify_rows(rows, expected, versions)))
        changed = [dict(row) for row in rows]
        changed[0]["source_version"] = "overwritten"
        with self.assertRaises(AssertionError):
            pilot.verify_rows(changed, expected, versions)
        changed = [dict(row) for row in rows]
        changed[0]["file_uri"] = "s3://raw/key"
        with self.assertRaises(AssertionError):
            pilot.verify_rows(changed, expected, versions)
        changed = [dict(row) for row in rows]
        changed[1]["source_row_id"] = changed[0]["source_row_id"]
        with self.assertRaises(AssertionError):
            pilot.verify_rows(changed, expected, versions)


class ProofTest(unittest.TestCase):
    def test_zero_blob_reads_uses_exact_query_id_and_positive_event(self):
        with tempfile.TemporaryDirectory() as tmp:
            file = Path(tmp) / "worker.log"
            file.write_text("event=ai_blob_read queryId=old checksum=" + "a" * 64 + " size=12\n")
            positions = pilot.log_positions(["worker-a=" + str(file)], {"worker-a"})
            with file.open("a") as stream:
                stream.write("event=ai_blob_read tenant=t principal=p queryId=positive taskId=a "
                             "checksum=" + "b" * 64 + " size=17 mimeType=image/png\n")
                stream.write("event=ai_blob_read queryId=metadata-long checksum=" + "c" * 64 + " size=3\n")
            self.assertEqual([], pilot.blob_events(positions, "metadata"))
            self.assertEqual([("worker-a", "b" * 64, 17)], pilot.blob_events(positions, "positive"))
            with self.assertRaises(AssertionError):
                pilot.log_positions(["worker-a=" + str(file)], {"worker-a", "worker-b"})
            file.write_text("truncated")
            with self.assertRaises(AssertionError):
                pilot.blob_events(positions, "positive")

    def test_profile_gate_requires_actual_operator_and_preflight_delivery(self):
        attempts = [
            {"stageId": 1_000_000_000, "reportState": "FINISHED",
             "nativeResultDelivery": {"payloadBatches": 1, "transportCompleteNanos": 8},
             "operators": []},
            {"stageId": 1, "reportState": "FINISHED",
             "operators": [{"operatorType": "FilteredArtifactRetrieval", "outputRows": 1}]},
        ]
        pilot.validate_retrieval_profile(attempts, ("FilteredArtifactRetrieval",), True)
        with self.assertRaises(AssertionError):
            pilot.validate_retrieval_profile(attempts, ("RetrievalMerge",), True)
        with self.assertRaises(AssertionError):
            pilot.validate_retrieval_profile(attempts[1:], ("FilteredArtifactRetrieval",), True)
        attempts[0]["nativeResultDelivery"]["transportCompleteNanos"] = None
        with self.assertRaises(AssertionError):
            pilot.validate_retrieval_profile(attempts, ("FilteredArtifactRetrieval",), True)

    def test_vector_gate_rejects_malformed_or_unscaled_vector(self):
        pilot.validate_vector([1.0] + [0.0] * 511)
        for vector in ([1.0] * 512, [float("nan")] + [0.0] * 511, [1.0] * 511):
            with self.assertRaises(AssertionError):
                pilot.validate_vector(vector)

    def test_sql_literal_never_changes_query_text_boundary(self):
        self.assertEqual("'O''Reilly'", pilot.sql_literal("O'Reilly"))
        self.assertEqual("'x''; DROP TABLE y; --'", pilot.sql_literal("x'; DROP TABLE y; --"))


if __name__ == "__main__":
    unittest.main()
