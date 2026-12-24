"""Reopen an official Hubble image distribution and verify its source-backed caption pair."""

from __future__ import annotations

import argparse
import csv
import hashlib
from io import BytesIO, StringIO
import json
from pathlib import Path

_IMAGE = "hubble_deep_field.jpg"
_PAIR = "pairs.csv"
_DIALOGUE = "visual-dialogues.jsonl"
_SOURCE = "source.json"
_SIZE = 527_940
_SHA256 = "3a19c5dd8a927a9334bb1229a6d63711b1c0c767fb27e2286e7c84a3e2c2f5f4"
_REVISION = "ee0a7a3ebd9ac8c2602f40e55bc015a3c8a81ae8"
_UPSTREAM = f"https://github.com/scikit-image/scikit-image/blob/{_REVISION}/src/skimage/data"
_CAPTION_SOURCE = "https://science.nasa.gov/asset/hubble/hubble-extreme-deep-field-xdf/"
_TITLE = "Hubble eXtreme Deep Field: a composite view of galaxies in Fornax."
_ANSWER = "The Hubble eXtreme Deep Field shows a small region in the constellation Fornax."
_ID = "hubble-xdf"


def _read(path: Path, bound: int) -> bytes:
    if path.is_symlink() or not path.is_file():
        raise ValueError("The Hubble image example requires regular files")
    with path.open("rb") as stream:
        payload = stream.read(bound + 1)
    if len(payload) > bound:
        raise ValueError("The Hubble image example exceeded its byte bound")
    return payload


def _original(path: Path) -> tuple[bytes, str]:
    payload = _read(path, _SIZE)
    if len(payload) != _SIZE or hashlib.sha256(payload).hexdigest() != _SHA256:
        raise ValueError("Expected exactly the pinned scikit-image Hubble JPEG")
    from PIL import Image

    with Image.open(BytesIO(payload)) as image:
        if image.format != "JPEG" or image.size != (1000, 872) or image.mode != "RGB":
            raise ValueError("The original Hubble image does not match the expected RGB projection")
        return payload, hashlib.sha256(image.tobytes()).hexdigest()


def _records(pixel_sha256: str) -> dict[str, bytes]:
    pair = StringIO(newline="")
    writer = csv.DictWriter(pair, fieldnames=["filepath", "title"])
    writer.writeheader()
    writer.writerow({"filepath": _IMAGE, "title": _TITLE})
    dialogue = {"id": _ID, "messages": [
        {"role": "user", "content": [{"type": "image", "path": _IMAGE},
                                     {"type": "text", "text": "What is this field, and where is it located?"}]},
        {"role": "assistant", "content": [{"type": "text", "text": _ANSWER}]},
    ]}
    source = {"id": _ID, "asset": _IMAGE, "sha256": _SHA256, "rgbPixelSha256": pixel_sha256,
              "imageSource": f"{_UPSTREAM}/{_IMAGE}", "sourceNotes": f"{_UPSTREAM}/_fetchers.py",
              "captionSource": _CAPTION_SOURCE,
              "credit": "NASA, ESA, G. Illingworth, D. Magee, P. Oesch, R. Bouwens, and the HUDF09 Team"}
    return {_PAIR: pair.getvalue().encode("utf-8"),
            _DIALOGUE: (json.dumps(dialogue, sort_keys=True) + "\n").encode("utf-8"),
            _SOURCE: (json.dumps(source, sort_keys=True) + "\n").encode("utf-8")}


def prepare(source: Path, directory: Path, manifest: Path) -> None:
    if manifest.resolve().is_relative_to(directory.resolve()) or manifest.is_symlink() or manifest.exists():
        raise ValueError("The FILE manifest must be outside the new input directory")
    image, pixels = _original(source)
    records = _records(pixels)
    directory.mkdir(mode=0o700)
    for name, contents in {_IMAGE: image, **records}.items():
        with (directory / name).open("xb") as output:
            output.write(contents)
    types = {_IMAGE: "image/jpeg", _PAIR: "text/csv", _DIALOGUE: "application/x-ndjson",
             _SOURCE: "application/json"}
    with manifest.open("x", encoding="utf-8") as output:
        json.dump([{"path": name, "mimeType": kind} for name, kind in types.items()], output)


def verify(directory: Path) -> dict:
    _, pixels = _original(directory / _IMAGE)
    for name, expected in _records(pixels).items():
        if _read(directory / name, len(expected)) != expected:
            raise ValueError("Restored Hubble image, caption, and dialogue no longer share their original pair")
    return {"sampleId": _ID, "contrastivePairs": 1, "visualDialogues": 1, "rgbPixelSha256": pixels,
            "originalSha256": _SHA256, "captionSource": _CAPTION_SOURCE}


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
