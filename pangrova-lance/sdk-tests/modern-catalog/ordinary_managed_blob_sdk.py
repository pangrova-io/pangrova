#!/usr/bin/env python3
"""Independent official Lance 15 managed media lifecycle oracle."""

from __future__ import annotations

import hashlib
import sys
from pathlib import Path

import lance
import pyarrow as pa
from lance.blob import Blob, blob_array, blob_field

MEDIA = "media"
SCHEMA = pa.schema(
    [
        pa.field("key", pa.int64()),
        blob_field(MEDIA, inline_size_threshold=16, dedicated_size_threshold=1024,
                   pack_file_size_threshold=4096),
    ],
    metadata={b"lance.blob.managed": b"true", b"dataset.kind": b"frames"},
)
CHUNK_BYTES = 4096


def table(start: int, values: list[bytes | None]) -> pa.Table:
    return pa.Table.from_arrays(
        [pa.array(range(start, start + len(values)), type=pa.int64()),
         blob_array([None if value is None else Blob.from_bytes(value) for value in values])],
        schema=SCHEMA,
    )


def rows(dataset: lance.LanceDataset) -> dict[int, dict]:
    assert dataset.schema.metadata == SCHEMA.metadata
    assert dataset.schema.field(MEDIA).metadata == SCHEMA.field(MEDIA).metadata
    return {row["key"]: row for row in dataset.to_table(
        with_row_id=True, with_row_address=True).to_pylist()}


def verify_media(dataset: lance.LanceDataset, expected: dict[int, bytes | None]) -> None:
    selected = rows(dataset)
    assert set(selected) == set(expected)
    assert all(selected[key]["_rowid"] == key for key in expected)
    # This deliberately requests ordinary sample indices out of physical order;
    # stable IDs, not old file offsets, identify the media after rewriting.
    keys = list(reversed(expected))
    handles = dataset.take_blobs(MEDIA, ids=keys, buffer_size=CHUNK_BYTES)
    try:
        for key, handle in zip(keys, handles, strict=True):
            value = expected[key]
            if value is None:
                assert handle is None and selected[key][MEDIA] is None
                continue
            assert handle is not None and handle.size() == len(value)
            if len(value) > CHUNK_BYTES:
                assert handle.tell() == 0
                assert handle.read_range(CHUNK_BYTES - 2, 5) == value[CHUNK_BYTES - 2:CHUNK_BYTES + 3]
                assert handle.tell() == 0
            digest = hashlib.sha256()
            read_bytes = 0
            while chunk := handle.read(CHUNK_BYTES):
                assert len(chunk) <= CHUNK_BYTES
                digest.update(chunk)
                read_bytes += len(chunk)
            assert read_bytes == len(value)
            assert digest.digest() == hashlib.sha256(value).digest()
    finally:
        for handle in handles:
            if handle is not None:
                handle.close()


def main(path: Path) -> None:
    assert lance.__version__ == "15.0.0" and pa.__version__ == "20.0.0"
    initial = [None, b"", b"rgb!", bytes(range(128)), bytes(range(256)) * 16]
    extension = [bytes(range(251)) * 300, b"depth" * 20, None]
    first = lance.write_dataset(table(0, initial), path, data_storage_version="2.2",
                                enable_stable_row_ids=True, max_rows_per_file=2)
    first_version = first.version
    first_rows = rows(first)
    assert [first_rows[k][MEDIA]["kind"] for k in range(1, 5)] == [0, 0, 4, 4]
    verify_media(first, dict(enumerate(initial)))
    appended = lance.write_dataset(table(len(initial), extension), path, mode="append",
                                   max_rows_per_file=2)
    append_version = appended.version
    append_rows = rows(appended)
    assert append_version > first_version
    assert {k: append_rows[k] for k in first_rows} == first_rows
    assert [append_rows[k][MEDIA]["kind"] for k in (5, 6)] == [4, 4]
    verify_media(appended, dict(enumerate(initial + extension)))
    appended.delete("key = 3")
    before = lance.dataset(path)
    before_count = len(before.get_fragments())
    before.optimize.compact_files(target_rows_per_fragment=128, materialize_deletions=True,
                                  num_threads=1)
    current = lance.dataset(path)
    current_rows = rows(current)
    survivors = {k: value for k, value in enumerate(initial + extension) if k != 3}
    assert len(current.get_fragments()) < before_count
    assert any(current_rows[k]["_rowaddr"] != append_rows[k]["_rowaddr"] for k in survivors)
    # Managed objects survive the rewrite without moving the referenced media.
    assert all(current_rows[k][MEDIA] == append_rows[k][MEDIA] for k in (4, 5, 6))
    assert all(current_rows[k][MEDIA]["blob_uri"].startswith("_blobs/") for k in (4, 5, 6))
    verify_media(current, survivors)
    historical_first = lance.dataset(path, version=first_version)
    historical_append = lance.dataset(path, version=append_version)
    assert rows(historical_first) == first_rows
    assert rows(historical_append) == append_rows
    verify_media(historical_first, dict(enumerate(initial)))
    verify_media(historical_append, dict(enumerate(initial + extension)))
    print(f"Official Lance {lance.__version__} Arrow {pa.__version__}: managed Blob "
          f"CREATE {len(initial)}, APPEND {len(initial)+len(extension)}, "
          f"DELETE/COMPACT {len(survivors)} rows, fragments {before_count}->{len(current.get_fragments())}, "
          f"retained versions {first_version},{append_version}, latest {current.version}, "
          "stable row IDs, exact media hashes and seek ranges preserved")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
