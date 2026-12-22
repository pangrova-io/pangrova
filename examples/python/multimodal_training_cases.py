"""Generate and validate small training corpora around the public FILE replay example.

Text and WAV use Python's standard library. Image/text requires Pillow in the
external application. The synthetic audio validates transport and timing, not
speech recognition or transcription accuracy.
"""

from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path
import struct
import wave

from multimodal_document_video import prepare_page, prepare_video, verify_page, verify_video
from multimodal_lerobot_case import prepare_lerobot, verify_lerobot
from multimodal_robotics_cases import (
    prepare_kitti, prepare_mcap, prepare_nuscenes, verify_kitti, verify_mcap, verify_nuscenes,
)
from multimodal_scientific_imaging import (
    prepare_defect, prepare_dicom, prepare_satellite, verify_defect, verify_dicom, verify_satellite,
)


def _write_jsonl(path, rows):
    with path.open("x", encoding="utf-8") as stream:
        for row in rows:
            stream.write(json.dumps(row, ensure_ascii=False) + "\n")


def _read_jsonl(path):
    with path.open(encoding="utf-8") as stream:
        return tuple(json.loads(line) for line in stream)


def _require(condition, message):
    if not condition:
        raise ValueError(message)


def _prepare_text(directory):
    _write_jsonl(directory / "documents.jsonl", (
        {"id": "manual-7", "text": "A steady green light means the reader is ready."},
        {"id": "manual-8", "text": "Use a dry cloth to clean the lens."},
    ))
    _write_jsonl(directory / "dialogues.jsonl", (
        {"id": "qa-7", "source_id": "manual-7", "messages": [
            {"role": "user", "content": "What does a steady green light mean?"},
            {"role": "assistant", "content": "The reader is ready."},
        ]},
    ))
    return {"documents.jsonl": "application/x-ndjson", "dialogues.jsonl": "application/x-ndjson"}


def _verify_text(directory):
    docs = _read_jsonl(directory / "documents.jsonl")
    by_id = {row["id"]: row["text"] for row in docs}
    _require(len(docs) == len(by_id) == 2 and set(by_id) == {"manual-7", "manual-8"},
             "Pretraining documents have missing or duplicate IDs")
    dialogue, = _read_jsonl(directory / "dialogues.jsonl")
    _require(dialogue["source_id"] in by_id and dialogue["id"] == "qa-7",
             "A supervised sample has an unknown source")
    user, assistant = dialogue["messages"]
    _require((user["role"], assistant["role"]) == ("user", "assistant")
             and all(turn["content"].strip() for turn in (user, assistant))
             and assistant["content"].lower().rstrip(".") in by_id[dialogue["source_id"]],
             "Dialogue roles or source evidence do not match")
    return {"pretraining_documents": len(docs), "supervised_dialogues": 1}


def _prepare_image_text(directory):
    from PIL import Image

    with Image.new("RGB", (16, 16), "blue") as image:
        image.save(directory / "mug.jpg", format="JPEG")
    with (directory / "pairs.csv").open("x", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=["filepath", "title"])
        writer.writeheader()
        writer.writerow({"filepath": "mug.jpg", "title": "Blue product sample"})
    _write_jsonl(directory / "visual-dialogues.jsonl", (
        {"id": "visual-1", "messages": [
            {"role": "user", "content": [{"type": "image", "path": "mug.jpg"},
                                         {"type": "text", "text": "What is the dominant color?"}]},
            {"role": "assistant", "content": [{"type": "text", "text": "Blue."}]},
        ]},
    ))
    return {"mug.jpg": "image/jpeg", "pairs.csv": "text/csv", "visual-dialogues.jsonl": "application/x-ndjson"}


def _verify_image_text(directory):
    from PIL import Image

    with (directory / "pairs.csv").open(encoding="utf-8", newline="") as stream:
        pair, = csv.DictReader(stream)
    dialogue, = _read_jsonl(directory / "visual-dialogues.jsonl")
    user, assistant = dialogue["messages"]
    image_part, prompt = user["content"]
    _require((user["role"], assistant["role"]) == ("user", "assistant")
             and image_part == {"type": "image", "path": "mug.jpg"} and pair["filepath"] == image_part["path"]
             and pair["title"].strip() and prompt["type"] == "text" and prompt["text"].strip()
             and assistant["content"] == [{"type": "text", "text": "Blue."}],
             "Caption and visual dialogue do not share the exact image")
    with Image.open(directory / "mug.jpg") as image:
        _require(image.format == "JPEG" and image.size == (16, 16) and image.mode == "RGB",
                 "Unexpected decoded image format or shape")
        image.load()
        red, green, blue = image.getpixel((8, 8))
        _require(blue > max(red, green) + 96, "Decoded image contradicts the synthetic label")
    return {"contrastive_pairs": 1, "visual_dialogues": 1}


def _prepare_audio(directory):
    frames = 16_000
    with wave.open(str(directory / "u01.wav"), "wb") as audio:
        audio.setparams((1, 2, 16_000, frames, "NONE", "not compressed"))
        audio.writeframes(b"".join(struct.pack("<h", (i % 20 - 10) * 64) for i in range(frames)))
    _write_jsonl(directory / "utterances.jsonl", (
        {"id": "u01", "file": "u01.wav", "language": "und", "text": "[synthetic tone]",
         "start_ms": 0, "stop_ms": 1000},
    ))
    return {"u01.wav": "audio/wav", "utterances.jsonl": "application/x-ndjson"}


def _verify_audio(directory):
    row, = _read_jsonl(directory / "utterances.jsonl")
    _require(row == {"id": "u01", "file": "u01.wav", "language": "und", "text": "[synthetic tone]",
                      "start_ms": 0, "stop_ms": 1000}, "Audio manifest does not identify the known interval")
    with wave.open(str(directory / "u01.wav"), "rb") as audio:
        _require((audio.getnchannels(), audio.getsampwidth(), audio.getframerate(), audio.getcomptype())
                 == (1, 2, 16_000, "NONE"), "Unexpected PCM sample format")
        frames = audio.getnframes()
        _require(frames * 1000 == audio.getframerate() * (row["stop_ms"] - row["start_ms"]),
                 "Audio duration differs from its half-open manifest interval")
        payload = audio.readframes(frames)
        _require(len(payload) == 2 * frames and struct.unpack_from("<h", payload, 0) == (-640,),
                 "PCM frames are missing or do not match the known sample")
    return {"utterances": 1, "pcm_frames": frames, "fixture": "synthetic-tone-not-asr"}


CASES = {
    "text": (_prepare_text, _verify_text),
    "image-text": (_prepare_image_text, _verify_image_text),
    "audio": (_prepare_audio, _verify_audio),
    "ocr": (prepare_page, verify_page),
    "video": (prepare_video, verify_video),
    "defect": (prepare_defect, verify_defect),
    "satellite": (prepare_satellite, verify_satellite),
    "dicom": (prepare_dicom, verify_dicom),
    "ros2-mcap": (prepare_mcap, verify_mcap),
    "kitti": (prepare_kitti, verify_kitti),
    "nuscenes": (prepare_nuscenes, verify_nuscenes),
    "lerobot": (prepare_lerobot, verify_lerobot),
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("prepare", "verify"))
    parser.add_argument("case", choices=CASES)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--manifest", type=Path, help="New explicit FILE input manifest (prepare only)")
    args = parser.parse_args()
    prepare, verify = CASES[args.case]
    if args.operation == "prepare":
        if args.manifest is None or args.manifest.exists() or args.manifest.is_symlink():
            parser.error("prepare requires a new --manifest outside the input directory")
        if args.manifest.resolve().is_relative_to(args.directory.resolve()):
            parser.error("the manifest must be outside the input directory")
        args.directory.mkdir(mode=0o700)
        entries = prepare(args.directory)
        with args.manifest.open("x", encoding="utf-8") as output:
            json.dump([{"path": path, "mimeType": kind} for path, kind in entries.items()], output)
        return
    if args.manifest is not None:
        parser.error("--manifest is only used by prepare")
    print(json.dumps(verify(args.directory), sort_keys=True))


if __name__ == "__main__":
    main()
