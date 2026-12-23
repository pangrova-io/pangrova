"""Prepare and independently verify a pinned, real 13-band EuroSAT GeoTIFF."""

from __future__ import annotations

import argparse
import hashlib
from io import BytesIO
import json
from pathlib import Path

_ASSET = "AnnualCrop_1.tif"
_METADATA = "source.json"
_SHA256 = "9bf3091f23064ff4d84b850ebbe3cc35e366e9b29fc041ab6894e61a157d0aa7"
_PIXELS_SHA256 = "270ed4e50967ea8504284f8933b2bf23d34a6fcaaca9f552c67df075c4d77cfd"
_SIZE = 107244
_BANDS = [f"B{band:02d}" for band in range(1, 13)] + ["B08A"]
_REVISION = "dc41c07dee68b0574ccec71f535424a09486eb68"
_UPSTREAM = f"https://github.com/kai-tub/rico-hdl/blob/{_REVISION}"
_SOURCE = ("https://github.com/phelber/EuroSAT/blob/"
           "353fc2ff01447cbcf84c4496dd98e82f197515bd/README.md#license")
_CRS = 32635
_TIEPOINT = (0.0, 0.0, 0.0, 624602.2348443292, 4877286.033637, 0.0)
_PIXEL_SCALE = (10.00570688714736, 9.994088099999352, 0.0)


def _read(path: Path, bound: int) -> bytes:
    if path.is_symlink() or not path.is_file():
        raise ValueError("The EuroSAT sample requires a regular file")
    with path.open("rb") as stream:
        data = stream.read(bound + 1)
    if len(data) > bound:
        raise ValueError("EuroSAT sample exceeded its byte bound")
    return data


def _original(path: Path) -> bytes:
    import tifffile

    data = _read(path, _SIZE)
    if len(data) != _SIZE or hashlib.sha256(data).hexdigest() != _SHA256:
        raise ValueError("Expected exactly the pinned EuroSAT AnnualCrop GeoTIFF")
    with tifffile.TiffFile(BytesIO(data)) as tiff:
        image = tiff.asarray()
        tags = tiff.pages[0].tags
        keys = tags[34735].value
        geo = {tuple(keys[i:i + 4]) for i in range(4, len(keys), 4)}
        pixels = hashlib.sha256(image.astype("<u2", copy=False).tobytes(order="C")).hexdigest()
        if (len(tiff.pages) != 1 or tiff.series[0].axes != "YXS" or image.shape != (64, 64, 13)
                or image.dtype.kind != "u" or image.dtype.itemsize != 2 or pixels != _PIXELS_SHA256
                or tags[33550].value != _PIXEL_SCALE or tags[33922].value != _TIEPOINT
                or (3072, 0, 1, _CRS) not in geo or (1024, 0, 1, 1) not in geo):
            raise ValueError("Decoded EuroSAT pixels or original projected CRS no longer agree")
    return data


def _record() -> bytes:
    metadata = {"sampleId": "eurosat-annual-crop-1", "class": "AnnualCrop",
                "asset": _ASSET, "originalSha256": _SHA256, "pixelsSha256": _PIXELS_SHA256,
                "bands": _BANDS, "crs": f"EPSG:{_CRS}", "shapeYXS": [64, 64, 13],
                "pixelType": "uint16", "pixelScale": _PIXEL_SCALE, "tiepoint": _TIEPOINT,
                "datasetSource": _SOURCE, "license": "MIT (EuroSAT); Copernicus Sentinel Data Terms and Conditions",
                "assetSource": f"{_UPSTREAM}/integration_tests/tiffs/EuroSAT_MS/AnnualCrop/{_ASSET}",
                "bandOrderSource": f"{_UPSTREAM}/README.md#eurosat-example"}
    return (json.dumps(metadata, sort_keys=True) + "\n").encode("utf-8")


def prepare(source: Path, directory: Path, manifest: Path) -> None:
    if manifest.resolve().is_relative_to(directory.resolve()) or manifest.is_symlink() or manifest.exists():
        raise ValueError("The FILE manifest must be outside the new input directory")
    image = _original(source)
    record = _record()
    directory.mkdir(mode=0o700)
    for name, data in {_ASSET: image, _METADATA: record}.items():
        with (directory / name).open("xb") as output:
            output.write(data)
    with manifest.open("x", encoding="utf-8") as output:
        json.dump([{"path": _ASSET, "mimeType": "image/tiff"},
                   {"path": _METADATA, "mimeType": "application/json"}], output)


def verify(directory: Path) -> dict:
    _original(directory / _ASSET)
    record = _record()
    if _read(directory / _METADATA, len(record)) != record:
        raise ValueError("Restored band order, class or source does not match the original sample")
    return {"sampleId": "eurosat-annual-crop-1", "spectralBands": 13, "shapeYXS": [64, 64, 13],
            "crs": "EPSG:32635", "originalSha256": _SHA256, "pixelsSha256": _PIXELS_SHA256}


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
