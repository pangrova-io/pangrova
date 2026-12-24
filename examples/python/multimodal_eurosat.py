"""Prepare and verify pinned real EuroSAT Forest/River 13-band GeoTIFFs."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import hashlib
from io import BytesIO
import json
from pathlib import Path

_METADATA = "tiles.json"
_SIZE = 107244
_BANDS = [f"B{band:02d}" for band in range(1, 13)] + ["B8A"]
_REVISION = "8433094f363e594a0b687c7ed3a3ebaced73e346"
_UPSTREAM = ("https://github.com/SohailaMMostafa/Land-Type-Classification-using-Sentinel-2-Satellite-Images/"
             f"blob/{_REVISION}")
_BAND_SOURCE = ("https://github.com/torchgeo/torchgeo/blob/"
                "63a553bf5e7de0babd169a8fc29606fe8c9677c1/torchgeo/datasets/eurosat.py")
_LICENSE_SOURCE = ("https://github.com/phelber/EuroSAT/blob/"
                   "353fc2ff01447cbcf84c4496dd98e82f197515bd/LICENSE")
_SOURCE = ("https://github.com/phelber/EuroSAT/blob/"
           "353fc2ff01447cbcf84c4496dd98e82f197515bd/README.md#license")


@dataclass(frozen=True)
class _Tile:
    filename: str
    label: str
    sample_id: str
    sha256: str
    pixels_sha256: str
    window_sha256: str
    crs: int
    scale: tuple[float, float, float]
    tiepoint: tuple[float, float, float, float, float, float]


_TILES = (
    _Tile("Forest_1.tif", "Forest", "eurosat-forest-1",
          "62801264bad392e70de7824b678b841931cf04dbce3b755ee1cb91b41b0f34af",
          "58460fe38b2d2855892ce0ea0d3492e5da6f4d7e5326938bf9a28c454d748cd7",
          "c4841160c9d0957a788dea99f2e3c00e2bedaa9b5bcf3ee57f3598d7e6f92428",
          32632, (10.005196165071764, 10.008080018868775, 0.0),
          (0.0, 0.0, 0.0, 533043.6787387297, 5567792.427645094, 0.0)),
    _Tile("River_1.tif", "River", "eurosat-river-1",
          "c0c6154ac02cf5d381592922979d33097b6765e4eb7e4b67ac299edb8632f289",
          "6a0fafc6f86d364ef2b01dee4a15a71a23e925d0a35bd52ffcc42c4beaaff328",
          "fcc4649df160a4ac207f0db8b2b5fb86c938949a352cdb223bbf0daebdccfe09",
          32632, (9.999715362068992, 10.001651742957979, 0.0),
          (0.0, 0.0, 0.0, 314531.0944185345, 5502450.401013539, 0.0)),
)


def _read(path: Path, bound: int) -> bytes:
    if path.is_symlink() or not path.is_file():
        raise ValueError("The EuroSAT sample requires a regular file")
    with path.open("rb") as stream:
        data = stream.read(bound + 1)
    if len(data) > bound:
        raise ValueError("EuroSAT sample exceeded its byte bound")
    return data


def _original(path: Path, tile: _Tile) -> bytes:
    import tifffile

    data = _read(path, _SIZE)
    if len(data) != _SIZE or hashlib.sha256(data).hexdigest() != tile.sha256:
        raise ValueError(f"Expected exactly the pinned EuroSAT {tile.label} GeoTIFF")
    with tifffile.TiffFile(BytesIO(data)) as tiff:
        image = tiff.asarray()
        tags = tiff.pages[0].tags
        keys = tags[34735].value
        geo = {tuple(keys[i:i + 4]) for i in range(4, len(keys), 4)}
        pixels = hashlib.sha256(image.astype("<u2", copy=False).tobytes(order="C")).hexdigest()
        if (len(tiff.pages) != 1 or tiff.series[0].axes != "YXS" or image.shape != (64, 64, 13)
                or image.dtype.kind != "u" or image.dtype.itemsize != 2 or pixels != tile.pixels_sha256
                or tags[33550].value != tile.scale or tags[33922].value != tile.tiepoint
                or (3072, 0, 1, tile.crs) not in geo or (1024, 0, 1, 1) not in geo
                or 42113 in tags):  # neither pinned source declares a NoData value
            raise ValueError("Decoded EuroSAT pixels or original projected CRS no longer agree")
        # This is a local window after the intact file has been transferred; no
        # object-store spatial-predicate pushdown or cross-CRS association is implied.
        patch = image[:16, :16, :].transpose(2, 0, 1)
        if (patch.shape != (13, 16, 16)
                or hashlib.sha256(patch.astype("<u2", copy=False).tobytes(order="C")).hexdigest()
                != tile.window_sha256):
            raise ValueError("Decoded local window disagrees with the original spectral pixels")
    return data


def _records() -> bytes:
    rows = []
    for tile in _TILES:
        rows.append({"sampleId": tile.sample_id, "class": tile.label,
                     "asset": tile.filename, "originalSha256": tile.sha256,
                     "pixelsSha256": tile.pixels_sha256, "windowSha256": tile.window_sha256,
                     "bands": _BANDS, "crs": f"EPSG:{tile.crs}", "shapeYXS": [64, 64, 13],
                     "window": {"column": 0, "row": 0, "width": 16, "height": 16,
                                "shapeSYX": [13, 16, 16], "validPixels": 16 * 16, "validBandValues": 13 * 16 * 16},
                     "pixelType": "uint16", "pixelScale": tile.scale, "tiepoint": tile.tiepoint,
                     "datasetSource": _SOURCE, "license": "MIT (EuroSAT); Copernicus Sentinel Data Terms and Conditions",
                     "licenseSource": _LICENSE_SOURCE,
                     "assetSource": f"{_UPSTREAM}/EuroSATallBands/{tile.label}/{tile.filename}",
                     "mirrorDescription": f"{_UPSTREAM}/README.md",
                     "bandOrderSource": _BAND_SOURCE})
    return (json.dumps(rows, sort_keys=True) + "\n").encode("utf-8")


def prepare(source: Path, directory: Path, manifest: Path) -> None:
    if source.is_symlink() or not source.is_dir():
        raise ValueError("The EuroSAT source must be a regular directory with both pinned samples")
    if manifest.resolve().is_relative_to(directory.resolve()) or manifest.is_symlink() or manifest.exists():
        raise ValueError("The FILE manifest must be outside the new input directory")
    images = {tile.filename: _original(source / tile.filename, tile) for tile in _TILES}
    record = _records()
    directory.mkdir(mode=0o700)
    for name, data in {**images, _METADATA: record}.items():
        with (directory / name).open("xb") as output:
            output.write(data)
    with manifest.open("x", encoding="utf-8") as output:
        json.dump([{"path": tile.filename, "mimeType": "image/tiff"} for tile in _TILES]
                  + [{"path": _METADATA, "mimeType": "application/json"}], output)


def verify(directory: Path) -> dict:
    for tile in _TILES:
        _original(directory / tile.filename, tile)
    record = _records()
    if _read(directory / _METADATA, len(record)) != record:
        raise ValueError("Restored band order, class or source does not match the original sample")
    return {"tiles": len(_TILES), "spectralBands": 13, "windowShapeSYX": [13, 16, 16],
            "samples": json.loads(record)}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    operations = parser.add_subparsers(dest="operation", required=True)
    writer = operations.add_parser("prepare")
    writer.add_argument("--source", required=True, type=Path,
                        help="Directory containing both pinned TIFF files")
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
