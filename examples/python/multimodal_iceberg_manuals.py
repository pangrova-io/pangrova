"""Prepare and reopen two pinned Iceberg manuals and a cited training dialogue."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

_REVISION = "30b38843d4daa4f4dbf5bb76c4a645c53bd8f22d"
_BLOB_URL = f"https://github.com/apache/iceberg/blob/{_REVISION}/docs/docs/"
# name, original byte size, SHA-256, one-based original source line
_MANUALS = (
    ("maintenance.md", 16_078, "0901ccfab922dead83c80260a13527aacb251dd72483882262f6272aee2e58ab", 60),
    ("reliability.md", 4_544, "5d34ffd1979af188435b9b00256044ff41a64d053be6fa0f3f0d9ac52a367765", 50),
)
_GROUP = f"apache-iceberg-manuals:{_REVISION}"
_DOCUMENTS = "documents.jsonl"
_DIALOGUES = "instruction.jsonl"


def _read(path: Path, limit: int) -> bytes:
    if path.is_symlink() or not path.is_file():
        raise ValueError("The Iceberg example requires regular files")
    with path.open("rb") as stream:
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise ValueError("The Iceberg example input exceeds its byte bound")
    return data


def _line(row: dict) -> bytes:
    return (json.dumps(row, sort_keys=True) + "\n").encode("utf-8")


def _frozen_corpus(directory: Path) -> dict[str, bytes]:
    metadata, citations, corpus = [], [], {}
    for name, size, digest, source_line in _MANUALS:
        document = _read(directory / name, size)
        if len(document) != size or hashlib.sha256(document).hexdigest() != digest:
            raise ValueError(f"Expected the pinned Apache Iceberg document: {name}")
        document.decode("utf-8")
        lines = document.splitlines(keepends=True)
        indexed = lines[source_line - 1]
        start = sum(map(len, lines[:source_line - 1]))
        document_id = name.removesuffix(".md")
        corpus[name] = document
        metadata.append({"documentId": document_id, "path": name, "sha256": digest,
                         "source": _BLOB_URL + name, "license": "Apache-2.0",
                         "attribution": "Apache Iceberg / Apache Software Foundation",
                         "group": _GROUP, "split": "train"})
        citations.append({"documentId": document_id, "sourceLine": source_line, "startByte": start,
                          "stopByteExclusive": start + len(indexed),
                          "sha256": hashlib.sha256(indexed).hexdigest()})
    corpus[_DOCUMENTS] = b"".join(_line(row) for row in metadata)
    corpus[_DIALOGUES] = _line({
        "id": "iceberg-table-history-1", "group": _GROUP, "split": "train",
        "messages": [
            {"role": "user", "content": "When can old table files go away, and what happens if two writes race?"},
            {"role": "assistant", "content": "Keep files as long as a usable snapshot refers to them. "
                                              "A writer that loses the commit race retries from the new table state."},
        ],
        "citations": citations,
    })
    return corpus


def prepare(source: Path, directory: Path, manifest: Path) -> None:
    if manifest.resolve().is_relative_to(directory.resolve()) or manifest.is_symlink() or manifest.exists():
        raise ValueError("The new FILE manifest must be outside the new input directory")
    corpus = _frozen_corpus(source)
    directory.mkdir(mode=0o700)
    for name, payload in corpus.items():
        with (directory / name).open("xb") as output:
            output.write(payload)
    with manifest.open("x", encoding="utf-8") as output:
        json.dump([{"path": name, "mimeType": "text/plain" if name.endswith(".md") else "application/x-ndjson"}
                   for name in corpus], output)


def verify(directory: Path) -> dict:
    expected = _frozen_corpus(directory)
    for name in (_DOCUMENTS, _DIALOGUES):
        if _read(directory / name, len(expected[name])) != expected[name]:
            raise ValueError("Restored training groups, dialogue or exact source citations changed")
    return {"sourceRevision": _REVISION, "pretrainingDocuments": len(_MANUALS), "trainingDialogues": 1,
            "sourceCitations": len(_MANUALS), "groups": 1, "split": "train"}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="operation", required=True)
    writer = commands.add_parser("prepare")
    writer.add_argument("--source", required=True, type=Path)
    writer.add_argument("--directory", required=True, type=Path)
    writer.add_argument("--manifest", required=True, type=Path)
    reader = commands.add_parser("verify")
    reader.add_argument("--directory", required=True, type=Path)
    args = parser.parse_args()
    if args.operation == "prepare":
        prepare(args.source, args.directory, args.manifest)
    else:
        print(json.dumps(verify(args.directory), sort_keys=True))


if __name__ == "__main__":
    main()
