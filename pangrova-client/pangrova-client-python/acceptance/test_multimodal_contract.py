"""Local storage corpus and receipt contract tests; not deployed acceptance."""

from __future__ import annotations

import struct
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


if __name__ == "__main__":
    unittest.main()
