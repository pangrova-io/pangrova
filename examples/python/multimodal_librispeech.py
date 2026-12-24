"""Verify one attributed LibriSpeech recording through the existing FILE corpus example."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import wave

_UTTERANCE = "1272-128104-0000"
_FLAC_NAME = "original.flac"
_WAV_NAME = "utterance.wav"
_UTTERANCE_NAME = "utterances.jsonl"
_RATE = 16_000
_FRAMES = 93_680
_FLAC_BYTES = 120_041
_FLAC_SHA = "4e25e22555cd16e90edb0a3b49fdcf1fe652b2a1250ab643634db33895c75b41"
_PCM_SHA = "156e1e1821700d4c4ad31a63e6d901a5088d5ee155fafd02a9d0d2de37f771e6"
_SOURCE = ("https://github.com/QwenLM/Qwen-Audio/blob/e81cc2655f744db96f1df46fde39467c5913fb9f/"
           "assets/audio/1272-128104-0000.flac")
_TRANSCRIPT = ("MISTER QUILTER IS THE APOSTLE OF THE MIDDLE CLASSES AND WE ARE GLAD "
               "TO WELCOME HIS GOSPEL")


def _read(path: Path, limit: int) -> bytes:
    if path.is_symlink() or not path.is_file():
        raise ValueError("The LibriSpeech example requires regular files")
    with path.open("rb") as stream:
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise ValueError("LibriSpeech example file exceeds its byte bound")
    return data


def _json_record() -> dict:
    return {
        "id": _UTTERANCE, "file": _WAV_NAME, "original": _FLAC_NAME,
        "split": "dev-clean", "speakerGroup": "1272", "chapterGroup": "128104",
        "text": _TRANSCRIPT, "sampleRate": _RATE, "startSample": 0, "stopSampleExclusive": _FRAMES,
        "originalSha256": _FLAC_SHA, "pcmSha256": _PCM_SHA,
        "derivation": "FLAC decode to signed 16-bit PCM; no resampling",
        "attribution": "LibriSpeech ASR corpus, Vassil Panayotov et al.; recorded by LibriVox volunteers",
        "dataset": "https://www.openslr.org/12", "license": "https://creativecommons.org/licenses/by/4.0/",
        "source": _SOURCE,
    }


def _decode(path: Path) -> tuple[bytes, bytes]:
    flac = _read(path, _FLAC_BYTES)
    if len(flac) != _FLAC_BYTES or hashlib.sha256(flac).hexdigest() != _FLAC_SHA:
        raise ValueError("Expected exactly the pinned LibriSpeech FLAC bytes")
    # Pass the already verified bytes rather than reopening a mutable caller path.
    result = subprocess.run(["ffmpeg", "-xerror", "-nostdin", "-v", "error", "-protocol_whitelist", "pipe",
                             "-f", "flac", "-i", "pipe:0", "-map", "0:a:0",
                             "-c:a", "pcm_s16le", "-f", "s16le", "pipe:1"],
                            input=flac, capture_output=True, check=True, timeout=15)
    pcm = result.stdout
    if len(pcm) != 2 * _FRAMES or hashlib.sha256(pcm).hexdigest() != _PCM_SHA:
        raise ValueError("Decoded FLAC differs from the pinned mono 16 kHz PCM")
    return flac, pcm


def prepare(source: Path, directory: Path, manifest: Path) -> None:
    if manifest.resolve().is_relative_to(directory.resolve()) or manifest.is_symlink() or manifest.exists():
        raise ValueError("The new FILE manifest must be outside the new input directory")
    flac, pcm = _decode(source)
    directory.mkdir(mode=0o700)
    with (directory / _FLAC_NAME).open("xb") as output:
        output.write(flac)
    with (directory / _WAV_NAME).open("xb") as output, wave.open(output, "wb") as audio:
        audio.setparams((1, 2, _RATE, _FRAMES, "NONE", "not compressed"))
        audio.writeframes(pcm)
    with (directory / _UTTERANCE_NAME).open("x", encoding="utf-8") as output:
        output.write(json.dumps(_json_record()) + "\n")
    with manifest.open("x", encoding="utf-8") as output:
        json.dump([{"path": name, "mimeType": mime} for name, mime in (
            (_FLAC_NAME, "audio/flac"), (_WAV_NAME, "audio/wav"),
            (_UTTERANCE_NAME, "application/x-ndjson"))], output)


def verify(directory: Path, nemo_manifest: Path) -> dict:
    root = directory.resolve(strict=True)
    if nemo_manifest.resolve().is_relative_to(root) or nemo_manifest.is_symlink() or nemo_manifest.exists():
        raise ValueError("The new NeMo manifest must be outside the restored directory")
    record = json.loads(_read(root / _UTTERANCE_NAME, 4096))
    expected = _json_record()
    if (type(record) is not dict or record.keys() != expected.keys()
            or any(type(record[key]) is not type(value) or record[key] != value
                   for key, value in expected.items())):
        raise ValueError("The transcript, split, sample window, or original-source identity changed")
    _, pcm = _decode(root / _FLAC_NAME)
    wav_path = root / _WAV_NAME
    if wav_path.is_symlink() or not wav_path.is_file():
        raise ValueError("The restored WAV must be a regular file")
    with wave.open(str(wav_path), "rb") as audio:
        if ((audio.getnchannels(), audio.getsampwidth(), audio.getframerate(), audio.getcomptype(),
             audio.getnframes()) != (1, 2, _RATE, "NONE", _FRAMES)
                or audio.readframes(_FRAMES) != pcm):
            raise ValueError("Restored WAV does not match the exact original decoded PCM frames")
    duration = _FRAMES / _RATE
    with nemo_manifest.open("x", encoding="utf-8") as output:
        output.write(json.dumps({"audio_filepath": str(wav_path), "duration": duration, "text": _TRANSCRIPT}) + "\n")
    return {"utterance": _UTTERANCE, "frames": _FRAMES, "duration": duration,
            "originalSha256": _FLAC_SHA, "pcmSha256": _PCM_SHA}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    operations = parser.add_subparsers(dest="operation", required=True)
    source = operations.add_parser("prepare")
    source.add_argument("--source", required=True, type=Path)
    source.add_argument("--directory", required=True, type=Path)
    source.add_argument("--manifest", required=True, type=Path)
    replay = operations.add_parser("verify")
    replay.add_argument("--directory", required=True, type=Path)
    replay.add_argument("--nemo-manifest", required=True, type=Path)
    args = parser.parse_args()
    if args.operation == "prepare":
        prepare(args.source, args.directory, args.manifest)
    else:
        print(json.dumps(verify(args.directory, args.nemo_manifest), sort_keys=True))


if __name__ == "__main__":
    main()
