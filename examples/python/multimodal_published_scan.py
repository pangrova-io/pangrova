"""Verify a source-pinned, raster-only historical scan and its OCR citation through FILE replay."""

from __future__ import annotations

import argparse
import csv
import hashlib
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from multimodal_document_video import _digest, _render, _run

_ORIGINAL = "c03-29.pdf"
_CITATION = "page-citation.json"
_BYTES = 167_938
_SHA256 = "c2ff83af7d028c95209cc7eebdf80fd5bb4cd292973ed6601e4bab7d1929f201"
_REVISION = "aa861978b181dcb65ad4224efe024f132c6dacec"
_REPO = "https://github.com/ocrmypdf/OCRmyPDF"
_BOOK = "https://www.gutenberg.org/ebooks/76"


def _read(path: Path, bound: int) -> bytes:
    if path.is_symlink() or not path.is_file():
        raise ValueError("The published scan example requires regular files")
    with path.open("rb") as stream:
        payload = stream.read(bound + 1)
    if len(payload) > bound:
        raise ValueError("The published scan example exceeded its byte bound")
    return payload


def _original(path: Path) -> bytes:
    payload = _read(path, _BYTES)
    if len(payload) != _BYTES or hashlib.sha256(payload).hexdigest() != _SHA256:
        raise ValueError("Expected the exact published OCRmyPDF historical scan")
    return payload


def _word_bbox(row: dict, width: int, height: int) -> list[int]:
    x, y, w, h = (int(row[key]) for key in ("left", "top", "width", "height"))
    if not (0 <= x < x + w <= width and 0 <= y < y + h <= height):
        raise ValueError("OCR citation contains an out-of-page word region")
    return [x, y, w, h]


def _citation(original: bytes) -> bytes:
    with TemporaryDirectory(prefix="pangrova-published-scan-") as scratch:
        source = Path(scratch) / _ORIGINAL
        source.write_bytes(original)
        if _run("pdftotext", str(source), "-").strip():
            raise ValueError("The published scan has a pre-existing text layer")
        base = Path(scratch) / "page"
        _render(source, base)
        raster = base.with_suffix(".png")
        tsv = _run("tesseract", str(raster), "stdout", "-l", "eng", "tsv")
        rows = list(csv.DictReader(StringIO(tsv.decode("utf-8")), delimiter="\t"))
        pages = [row for row in rows if row["level"] == "1"]
        if len(pages) != 1 or pages[0]["page_num"] != "1":
            raise ValueError("Expected the bounded first-page OCR export")
        width, height = int(pages[0]["width"]), int(pages[0]["height"])
        if not (0 < width <= 2048 and 0 < height <= 2048):
            raise ValueError("The rendered page exceeds the citation raster budget")
        words = [row for row in rows if row["level"] == "5" and row["text"].strip()]
        identity = ("page_num", "block_num", "par_num", "line_num")
        matches = []
        for context in zip(words, words[1:], words[2:], words[3:]):
            tokens = tuple(row["text"].rstrip(",").casefold() for row in context)
            if tokens == ("from", "old", "miss", "watson") and all(
                    len({row[field] for row in context}) == 1 for field in identity):
                matches.append(context[2:])
        if len(matches) != 1:
            raise ValueError("The expected unique two-word source citation did not survive OCR")
        bounds = [_word_bbox(word, width, height) for word in matches[0]]
        first, second = bounds
        if first[0] + first[2] > second[0] or max(first[1], second[1]) >= min(
                first[1] + first[3], second[1] + second[3]):
            raise ValueError("The cited OCR words are not adjacent on the same rendered line")
        record = {
            "asset": _ORIGINAL, "page": 1, "dpi": 144, "rasterSize": [width, height], "words": ["Miss", "Watson"],
            "wordBoxesPx": bounds, "sha256": _SHA256, "rasterSha256": _digest(raster),
            "source": f"{_REPO}/blob/{_REVISION}/tests/resources/{_ORIGINAL}",
            "licenseSource": f"{_REPO}/blob/{_REVISION}/REUSE.toml", "book": _BOOK,
        }
        return (json.dumps(record, sort_keys=True) + "\n").encode("ascii")


def prepare(source: Path, directory: Path, manifest: Path) -> None:
    if manifest.resolve().is_relative_to(directory.resolve()) or manifest.is_symlink() or manifest.exists():
        raise ValueError("The FILE manifest must be outside the new input directory")
    original = _original(source)
    record = _citation(original)
    directory.mkdir(mode=0o700)
    with (directory / _ORIGINAL).open("xb") as output:
        output.write(original)
    with (directory / _CITATION).open("xb") as output:
        output.write(record)
    with manifest.open("x", encoding="utf-8") as output:
        json.dump([{"path": _ORIGINAL, "mimeType": "application/pdf"},
                   {"path": _CITATION, "mimeType": "application/json"}], output)


def verify(directory: Path) -> dict:
    expected = _citation(_original(directory / _ORIGINAL))
    if _read(directory / _CITATION, len(expected)) != expected:
        raise ValueError("Restored source page, raster, or OCR citation geometry changed")
    return json.loads(expected)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    operations = parser.add_subparsers(dest="operation", required=True)
    writer = operations.add_parser("prepare")
    writer.add_argument("--source", required=True, type=Path)
    writer.add_argument("--directory", required=True, type=Path)
    writer.add_argument("--manifest", required=True, type=Path)
    reader = operations.add_parser("verify")
    reader.add_argument("--directory", required=True, type=Path)
    args = parser.parse_args()
    if args.operation == "prepare":
        prepare(args.source, args.directory, args.manifest)
    else:
        print(json.dumps(verify(args.directory), sort_keys=True))


if __name__ == "__main__":
    main()
