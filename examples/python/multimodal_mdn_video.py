"""Reopen an original MDN MP4 and match a half-open presentation-timestamp window."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from multimodal_document_video import _frame_hashes

_SOURCE_REPO = "https://github.com/mdn/shared-assets"
_REVISION = "bce59dcddb61940e27bb690b1298b1b311a4a7cf"
_ORIGINAL = "flower.mp4"
_WINDOW = "clip.json"
_BYTES = 1_128_375
_SHA256 = "0cd83d944a6ca7822b4a8306cecc60a36e859b041f6702c6a1ad9ead78924451"
_SOURCE_FRAMES = 150
_START_PTS = 30_030
_STOP_PTS = 90_090
_CLIP_FRAMES = 60


def _read(path: Path, bound: int) -> bytes:
    if path.is_symlink() or not path.is_file():
        raise ValueError("The MDN video example requires regular files")
    with path.open("rb") as stream:
        buffer = stream.read(bound + 1)
    if len(buffer) > bound:
        raise ValueError("The MDN video example input exceeds its byte bound")
    return buffer


def _original(path: Path) -> bytes:
    payload = _read(path, _BYTES)
    if len(payload) != _BYTES or hashlib.sha256(payload).hexdigest() != _SHA256:
        raise ValueError("Expected exactly the pinned MDN original MP4")
    return payload


def _window_record() -> bytes:
    record = {
        "asset": _ORIGINAL, "clipId": "flower-motion", "startPts": _START_PTS,
        "stopPtsExclusive": _STOP_PTS, "timeBase": [1, 30_000], "presentationFrames": _CLIP_FRAMES,
        "sha256": _SHA256, "source": f"{_SOURCE_REPO}/blob/{_REVISION}/videos/{_ORIGINAL}",
        "license": "https://creativecommons.org/publicdomain/zero/1.0/",
        "licenseSource": "https://github.com/mdn/interactive-examples/tree/"
                         "d219a246408cff9a4b15a766acb3d8746cde341d/live-examples/media/cc0-videos",
    }
    return (json.dumps(record, sort_keys=True) + "\n").encode("ascii")


def prepare(source: Path, directory: Path, manifest: Path) -> None:
    if manifest.resolve().is_relative_to(directory.resolve()) or manifest.is_symlink() or manifest.exists():
        raise ValueError("The new FILE manifest must be outside the new input directory")
    original = _original(source)
    directory.mkdir(mode=0o700)
    with (directory / _ORIGINAL).open("xb") as output:
        output.write(original)
    with (directory / _WINDOW).open("xb") as output:
        output.write(_window_record())
    with manifest.open("x", encoding="utf-8") as output:
        json.dump([{"path": _ORIGINAL, "mimeType": "video/mp4"},
                   {"path": _WINDOW, "mimeType": "application/json"}], output)


def verify(directory: Path) -> dict:
    expected = _window_record()
    if _read(directory / _WINDOW, len(expected)) != expected:
        raise ValueError("Restored MDN source or half-open clip metadata changed")
    original = _original(directory / _ORIGINAL)
    # Decode a private copy of the verified bytes, not a path that could change.
    with TemporaryDirectory(prefix="pangrova-mdn-clip-") as temporary:
        source = Path(temporary) / _ORIGINAL
        source.write_bytes(original)
        return _verify_original_window(source)


def _verify_original_window(source: Path) -> dict:
    probe = subprocess.run(["ffprobe", "-v", "error", "-select_streams", "v:0",
                            "-show_entries", "stream=codec_name,width,height,time_base:frame=best_effort_timestamp",
                            "-of", "json", str(source)], capture_output=True, check=True, timeout=20)
    metadata = json.loads(probe.stdout)
    stream, = metadata["streams"]
    if stream != {"codec_name": "h264", "width": 960, "height": 540, "time_base": "1/30000"}:
        raise ValueError("The original MDN video stream or PTS time base changed")
    stamps = tuple(frame["best_effort_timestamp"] for frame in metadata["frames"])
    if len(stamps) != _SOURCE_FRAMES or any(type(pts) is not int for pts in stamps) or any(
            a >= b for a, b in zip(stamps, stamps[1:])):
        raise ValueError("Expected the full ordered MDN presentation timestamps")

    hashes = _frame_hashes(source, None)
    selected = [digest for pts, digest in zip(stamps, hashes) if _START_PTS <= pts < _STOP_PTS]
    actual = _frame_hashes(source, f"trim=start_pts={_START_PTS}:end_pts={_STOP_PTS},setpts=PTS-STARTPTS")
    if len(hashes) != len(stamps) or len(selected) != _CLIP_FRAMES or actual != selected:
        raise ValueError("The independently decoded half-open MDN window has different frames")
    return {"sourceFrames": len(stamps), "clipFrames": len(actual), "startPts": _START_PTS,
            "stopPtsExclusive": _STOP_PTS, "timeBase": [1, 30_000], "originalSha256": _SHA256}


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
