"""Upload and inspect an explicitly listed multimodal corpus through the governed FILE plane.

No model, training framework, managed-URI dereference or new server endpoint.
Use a fresh isolated Stage prefix and private upload receipts. The optional
managed import/SQL step has a separate live acceptance gate in the documentation.
"""

from __future__ import annotations

import argparse
import codecs
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import struct
import tempfile
import wave
import zlib

from pangrova import Client
from pangrova.files import FileClient, FileLocation, FileSpace, FileVersion
from stream_file import consume_file, upload_source

MAX_FILES = 4096
MAX_MANIFEST_BYTES = 1024 * 1024
MAX_REPORT_BYTES = 64 * 1024 * 1024
CURRENT_FILE_QUALIFICATION = "verified-conditional-current-file-plane"
MAX_UPLOAD_BYTES = 64 * 1024 ** 2 * 10_000
MEDIA_CHUNK_BYTES = 64 * 1024


@dataclass(frozen=True)
class SourceItem:
    path: str
    mime_type: str
    local: Path


def load_manifest(source_dir: Path, manifest_path: Path, space: FileSpace) -> tuple[SourceItem, ...]:
    """Resolve only explicit normalized paths in the caller-selected local directory."""
    root = source_dir.resolve(strict=True)
    if not root.is_dir():
        raise ValueError("Source directory is required")
    with manifest_path.open("rb") as manifest:
        raw = manifest.read(MAX_MANIFEST_BYTES + 1)
    if len(raw) > MAX_MANIFEST_BYTES:
        raise ValueError("Corpus manifest exceeds 1 MiB")
    entries = json.loads(raw)
    if not isinstance(entries, list) or not 1 <= len(entries) <= MAX_FILES:
        raise ValueError("Corpus manifest must contain 1–4096 explicit files")
    items = []
    seen = set()
    for entry in entries:
        if type(entry) is not dict or set(entry) != {"path", "mimeType"}:
            raise ValueError("Each corpus entry must contain exactly path and mimeType")
        path, mime = entry["path"], entry["mimeType"]
        FileLocation(space.kind, space.catalog, space.schema, space.space, path)
        if path in seen or type(mime) is not str or len(mime) > 255 or not re.fullmatch(
                r"[a-z0-9][a-z0-9!#$&^_.+-]*/[a-z0-9][a-z0-9!#$&^_.+-]*", mime):
            raise ValueError("Corpus paths must be distinct, with explicit canonical MIME types")
        local = (root / path).resolve(strict=True)
        if (not local.is_relative_to(root) or not local.is_file()
                or not 0 < local.stat().st_size <= MAX_UPLOAD_BYTES):
            raise ValueError("Corpus files must be nonempty bounded regular files within the source directory")
        seen.add(path)
        items.append(SourceItem(path, mime, local))
    return tuple(items)


def png_header(stream) -> dict:
    header = stream.read(33)
    if (len(header) != 33 or header[:8] != b"\x89PNG\r\n\x1a\n"
            or header[8:16] != b"\x00\x00\x00\rIHDR"
            or zlib.crc32(header[12:29]) & 0xffffffff != struct.unpack(">I", header[29:33])[0]):
        raise ValueError("Invalid PNG signature or IHDR")
    width, height = struct.unpack(">II", header[16:24])
    if width <= 0 or height <= 0:
        raise ValueError("Invalid PNG dimensions")
    return {"kind": "png-header", "width": width, "height": height}


def pdf_header_and_trailer(stream, size: int) -> dict:
    if not stream.read(8).startswith(b"%PDF-"):
        raise ValueError("Invalid PDF signature")
    stream.seek(-min(size, 2048), os.SEEK_END)
    if b"%%EOF" not in stream.read(min(size, 2048)):
        raise ValueError("Missing PDF end marker")
    return {"kind": "pdf-header-trailer"}


def pcm_audio(stream) -> dict:
    with wave.open(stream, "rb") as audio:
        frame_bytes = audio.getnchannels() * audio.getsampwidth()
        if audio.getcomptype() != "NONE" or not 0 < frame_bytes <= MEDIA_CHUNK_BYTES:
            raise ValueError("This example supports bounded PCM WAV frames")
        remaining = audio.getnframes()
        frames_per_read = MEDIA_CHUNK_BYTES // frame_bytes
        while remaining:
            count = min(remaining, frames_per_read)
            if len(audio.readframes(count)) != count * frame_bytes:
                raise ValueError("Incomplete PCM WAV frame stream")
            remaining -= count
        return {"kind": "pcm-wav", "channels": audio.getnchannels(), "sampleRate": audio.getframerate(),
                "sampleWidth": audio.getsampwidth(), "frames": audio.getnframes()}


def inspect_current(files, location, uploaded, expected_sha256: str, mime_type: str) -> dict:
    """Verify exact current provider identity and stream content; then use bounded standard consumers."""
    entry = files.metadata(location)
    version = entry.require_version()
    if (version.version != uploaded.version or version.size != uploaded.size
            or version.content_type != mime_type):
        raise ValueError("Current FILE metadata differs from the acknowledged upload")

    digest = hashlib.sha256()
    characters = 0
    decoder = codecs.getincrementaldecoder("utf-8")() if mime_type == "text/plain" else None

    def inspect_chunk(chunk):
        nonlocal characters
        digest.update(chunk)
        if decoder is not None:
            characters += len(decoder.decode(chunk))

    count = consume_file(files, version, inspect_chunk)
    if count != version.size or digest.hexdigest() != expected_sha256:
        raise ValueError("Conditional FILE stream differs from the bound source bytes")

    if decoder is not None:
        characters += len(decoder.decode(b"", final=True))
        inspection = {"kind": "utf8-text", "characters": characters}
    elif mime_type in {"image/png", "application/pdf", "audio/wav"}:
        with files.open_seekable(version, window_bytes=MEDIA_CHUNK_BYTES,
                                 max_read_bytes=1024 * 1024) as stream:
            if mime_type == "image/png":
                inspection = png_header(stream)
            elif mime_type == "application/pdf":
                inspection = pdf_header_and_trailer(stream, version.size)
            else:
                inspection = pcm_audio(stream)
    else:
        inspection = {"kind": "checksum-only"}

    return {"path": location.path, "providerVersion": version.version,
            "immutableVersionId": entry.immutable_version_id, "size": version.size,
            "etag": version.etag, "mimeType": mime_type, "sha256": expected_sha256, "inspection": inspection}


def verify_listing(files, space: FileSpace, prefix: str, objects: list[dict]) -> None:
    """A bounded listing checks corpus membership, never supplies immutable version authority."""
    expected = {item["path"]: item for item in objects}
    seen = set()
    tokens = set()
    token = None
    for _ in range(MAX_FILES + 1):
        page = files.list_page(space, prefix=prefix, page_size=100, page_token=token)
        for entry in page.files:
            path = entry.location.path
            item = expected.get(path)
            if path in seen or item is None or entry.size != item["size"]:
                raise ValueError("Stage listing differs from the verified isolated corpus")
            seen.add(path)
        token = page.next_page_token
        if token is None:
            break
        if token in tokens:
            raise ValueError("Stage listing repeated a continuation")
        tokens.add(token)
    if token is not None or seen != set(expected):
        raise ValueError("Stage listing lacks the complete corpus")


def run_corpus(files, space: FileSpace, prefix: str, items: tuple[SourceItem, ...], receipt_dir: Path) -> dict:
    # Explicitly select a new prefix. This is an observation, not an atomic
    # create-if-absent guarantee; operator must keep the prefix isolated.
    FileLocation(space.kind, space.catalog, space.schema, space.space, prefix)
    first = files.list_page(space, prefix=prefix, page_size=1)
    if first.files or first.next_page_token is not None:
        raise ValueError("Choose a fresh isolated Stage prefix")
    receipt_dir.mkdir(mode=0o700, parents=False, exist_ok=False)
    objects = []
    for number, item in enumerate(items, 1):
        location = FileLocation(space.kind, space.catalog, space.schema, space.space, prefix + "/" + item.path)
        receipt_path = receipt_dir / f"{number:04d}.json"
        with item.local.open("rb") as source:
            uploaded, receipt = upload_source(files, location, source, receipt_path, content_type=item.mime_type)
        objects.append(inspect_current(files, location, uploaded, receipt.source_manifest.sha256, item.mime_type))
    verify_listing(files, space, prefix, objects)
    return {"qualification": CURRENT_FILE_QUALIFICATION,
            "stage": {"catalog": space.catalog, "schema": space.schema, "space": space.space},
            "prefix": prefix, "objects": objects}


@dataclass(frozen=True)
class CorpusReportMember:
    relative: str
    version: FileVersion
    immutable_version_id: str | None
    sha256: str


def read_corpus_report(report_path: Path, space: FileSpace, *, expected_prefix: str | None = None,
                       max_report_bytes: int = MAX_REPORT_BYTES) -> tuple[CorpusReportMember, ...]:
    """Decode the same bounded Stage observation for current reads and exact import preparation."""
    with report_path.open("rb") as stream:
        raw = stream.read(max_report_bytes + 1)
    if len(raw) > max_report_bytes:
        raise ValueError("Corpus report exceeds the read budget")
    report = json.loads(raw)
    if (type(report) is not dict or set(report) != {"qualification", "stage", "prefix", "objects"}
            or report["qualification"] != CURRENT_FILE_QUALIFICATION or space.kind != "stages"
            or report["stage"] != {"catalog": space.catalog, "schema": space.schema, "space": space.space}
            or (expected_prefix is not None and report["prefix"] != expected_prefix)
            or type(report["objects"]) is not list or not 1 <= len(report["objects"]) <= MAX_FILES):
        raise ValueError("Corpus report does not identify this exact Stage release")
    prefix = report["prefix"]
    FileLocation(space.kind, space.catalog, space.schema, space.space, prefix)
    members = {}
    for row in report["objects"]:
        if (type(row) is not dict or set(row) != {"path", "providerVersion", "immutableVersionId", "size",
                                                 "etag", "mimeType", "sha256", "inspection"}
                or type(row["path"]) is not str or not row["path"].startswith(prefix + "/")
                or type(row["sha256"]) is not str or re.fullmatch("[0-9a-f]{64}", row["sha256"]) is None
                or type(row["inspection"]) is not dict):
            raise ValueError("Invalid acknowledged corpus member")
        location = FileLocation(space.kind, space.catalog, space.schema, space.space, row["path"])
        relative = row["path"][len(prefix) + 1:]
        if relative in members:
            raise ValueError("Repeated corpus member")
        version = FileVersion(location, row["providerVersion"], row["size"], row["etag"], row["mimeType"])
        immutable = row["immutableVersionId"]
        if immutable is not None and immutable != version.version:
            raise ValueError("Conflicting immutable version in corpus receipt")
        members[relative] = CorpusReportMember(relative, version, immutable, row["sha256"])
    return tuple(members.values())


def restore_corpus(files: FileClient, space: FileSpace, prefix: str, report_path: Path, target: Path) -> int:
    """Reopen acknowledged FILE identities and expose only a fully verified corpus."""
    if target.exists() or target.is_symlink() or not target.parent.is_dir():
        raise ValueError("Choose a new restore path in an existing private directory")
    members = read_corpus_report(report_path, space, expected_prefix=prefix)
    names = {member.relative for member in members}
    if any(any(parent.as_posix() in names for parent in Path(name).parents) for name in names):
        raise ValueError("A corpus member cannot also be a parent directory")
    with tempfile.TemporaryDirectory(prefix=".corpus-verify-", dir=target.parent) as staging:
        draft = Path(staging) / "release"
        draft.mkdir(mode=0o700)
        for member in members:
            destination = draft / member.relative
            destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            digest = hashlib.sha256()
            with destination.open("xb") as output:
                def write_chunk(chunk):
                    if output.write(chunk) != len(chunk):
                        raise OSError("Short local corpus write")
                    digest.update(chunk)
                count = consume_file(files, member.version, write_chunk)
                output.flush()
                os.fsync(output.fileno())
            if count != member.version.size or digest.hexdigest() != member.sha256:
                raise ValueError("Conditional FILE restore differs from its acknowledged bytes")
        if target.exists() or target.is_symlink():
            raise FileExistsError(target)
        # The application must own the parent directory and be its only writer.
        # Directory rename makes the complete data visible at once to readers.
        draft.rename(target)
    return len(members)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--stage", required=True)
    parser.add_argument("--prefix", required=True, help="New isolated relative Stage prefix")
    parser.add_argument("--source-dir", type=Path)
    parser.add_argument("--manifest", type=Path, help="Explicit JSON array of path and mimeType")
    parser.add_argument("--receipt-dir", type=Path, help="New private directory for upload receipts")
    parser.add_argument("--report", type=Path, required=True, help="New local JSON content/metadata report, no upload tokens")
    parser.add_argument("--worker-origin", action="append", required=True)
    parser.add_argument("--restore-to", type=Path, help="Reopen the exact saved report into a new local directory")
    args = parser.parse_args()
    space = FileSpace("stages", args.catalog, args.schema, args.stage)
    upload_inputs = (args.source_dir, args.manifest, args.receipt_dir)
    if args.restore_to is not None:
        if any(path is not None for path in upload_inputs):
            parser.error("--restore-to cannot be combined with upload inputs")
    elif (any(path is None for path in upload_inputs) or args.report.exists()
          or args.receipt_dir.exists() or not args.report.parent.is_dir()
          or not args.receipt_dir.parent.is_dir()):
        parser.error("Upload requires --source-dir, --manifest and new report and receipt paths")
    with Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"],
                ca_file=os.environ.get("PANGROVA_REST_CA")) as client:
        files = FileClient(client, worker_origins=args.worker_origin,
                           ca_file=os.environ.get("PANGROVA_FILE_CA"))
        if args.restore_to is not None:
            restored = restore_corpus(files, space, args.prefix, args.report, args.restore_to)
            print(f"Reopened {restored} current-version FILE objects with verified bytes")
            return
        items = load_manifest(args.source_dir, args.manifest, space)
        report = run_corpus(files, space, args.prefix, items, args.receipt_dir)
    descriptor = os.open(args.report, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as output:
        json.dump(report, output, ensure_ascii=False, indent=2)
        output.write("\n")
        output.flush()
        os.fsync(output.fileno())
    print(f"Verified {len(report['objects'])} current-version FILE objects; managed import is not part of this run")


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        # No signed grants, upload IDs or unverified peer response bodies in logs.
        raise SystemExit("Corpus FILE operation failed: " + type(error).__name__) from None
