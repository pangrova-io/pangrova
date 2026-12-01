#!/usr/bin/env python3
"""Independent upstream compatibility oracle, not a Pangrova managed read/write path."""

from __future__ import annotations

import hashlib
import json
import tempfile
from importlib.metadata import version
from pathlib import Path

import lance
import pyarrow as pa
from lance.blob import Blob, blob_array, blob_field

SDK_VERSION = "14.0.3"
ARROW_VERSION = "20.0.0"
RANGE_OFFSET = (5 << 30) + 10
RANGE_BYTES = b"sparse-tail"
BLOB_NAME = "payload"


def descriptors(dataset: lance.LanceDataset) -> dict[int, dict | None]:
    rows = dataset.to_table(columns=["key", BLOB_NAME]).to_pylist()
    return {row["key"]: row[BLOB_NAME] for row in rows}


def selected_payloads(
    dataset: lance.LanceDataset, indices: list[int]
) -> list[bytes | None]:
    """Read only bounded chunks; all fixture payloads are intentionally small."""
    handles = dataset.take_blobs(BLOB_NAME, indices=indices, buffer_size=64)
    result = []
    try:
        for handle in handles:
            if handle is None:
                result.append(None)
                continue
            parts = []
            expected = handle.size()
            while chunk := handle.read(32):
                assert len(chunk) <= 32
                parts.append(chunk)
            data = b"".join(parts)
            assert len(data) == expected
            result.append(data)
    finally:
        for handle in handles:
            if handle is not None:
                handle.close()
    return result


def make_blob_table(values: list[Blob | None], managed: bool = False) -> pa.Table:
    schema = pa.schema(
        [
            pa.field("key", pa.int64()),
            blob_field(
                BLOB_NAME,
                inline_size_threshold=16,
                dedicated_size_threshold=1024,
                pack_file_size_threshold=4096,
            ),
        ],
        metadata={b"lance.blob.managed": b"true"} if managed else None,
    )
    return pa.Table.from_arrays(
        [pa.array(range(len(values)), type=pa.int64()), blob_array(values)],
        schema=schema,
    )


def blob_placements(root: Path) -> dict:
    source = root / "source.bin"
    original_external = b"original"
    source.write_bytes(original_external)
    sparse = root / "sparse.bin"
    with sparse.open("wb") as stream:
        stream.seek(RANGE_OFFSET)
        stream.write(RANGE_BYTES)
    sparse_stat = sparse.stat()
    assert sparse_stat.st_size == RANGE_OFFSET + len(RANGE_BYTES)
    if hasattr(sparse_stat, "st_blocks"):
        assert sparse_stat.st_blocks * 512 < 1024 * 1024

    expected = [None, b"", b"abc", b"p" * 128, b"d" * 4096, original_external, RANGE_BYTES]
    blobs = [
        None,
        Blob.empty(),
        Blob.from_bytes(expected[2]),
        Blob.from_bytes(expected[3]),
        Blob.from_bytes(expected[4]),
        Blob.from_uri(source.as_uri()),
        Blob.from_uri(sparse.as_uri(), RANGE_OFFSET, len(RANGE_BYTES)),
    ]
    common = {
        "data_storage_version": "2.2",
        "enable_stable_row_ids": True,
        "max_rows_per_file": 2,
        "allow_external_blob_outside_bases": True,
    }
    default = lance.write_dataset(make_blob_table(blobs), root / "default", **common)
    default_refs = descriptors(default)
    assert default_refs[0] is None
    assert [default_refs[i]["kind"] for i in range(1, 7)] == [0, 0, 1, 2, 3, 3]
    assert default_refs[1]["size"] == 0
    assert default_refs[5]["size"] == 0  # external whole-object lookup sentinel
    assert default_refs[6]["position"] == RANGE_OFFSET
    assert default_refs[6]["size"] == len(RANGE_BYTES)
    assert selected_payloads(default, list(range(7))) == expected

    # A large logical source is selected by its small exact range, not materialized whole.
    with default.take_blobs(BLOB_NAME, indices=[6], buffer_size=0)[0] as handle:
        assert handle.tell() == 0
        assert handle.read_range(1, 4) == RANGE_BYTES[1:5]
        assert handle.tell() == 0
        assert handle.read(3) == RANGE_BYTES[:3]

    managed = lance.write_dataset(
        make_blob_table(blobs, managed=True), root / "managed", **common
    )
    managed_refs = descriptors(managed)
    assert [managed_refs[i]["kind"] for i in range(1, 7)] == [0, 0, 4, 4, 3, 3]
    assert all(managed_refs[i]["blob_uri"].startswith("_blobs/") for i in (3, 4))
    assert selected_payloads(managed, list(range(7))) == expected

    explicit_base = root / "explicit-base"
    explicit_base.mkdir()
    explicit = lance.write_dataset(
        make_blob_table(blobs, managed=True),
        root / "explicit",
        initial_bases=[
            lance.DatasetBasePath(str(explicit_base), name="base", is_dataset_root=True, id=7)
        ],
        target_bases=["base"],
        **common,
    )
    explicit_refs = descriptors(explicit)
    assert [explicit_refs[i]["kind"] for i in range(1, 7)] == [0, 0, 5, 5, 3, 3]
    assert all(explicit_refs[i]["blob_id"] == 7 for i in (3, 4))
    assert selected_payloads(explicit, list(range(7))) == expected

    # Managed payload references survive a data-file rewrite, including its old version.
    managed_version = managed.version
    before = len(managed.get_fragments())
    managed.optimize.compact_files(target_rows_per_fragment=128, num_threads=1)
    compacted = lance.dataset(root / "managed")
    assert len(compacted.get_fragments()) < before
    after_refs = descriptors(compacted)
    for index in (3, 4):
        assert after_refs[index] == managed_refs[index]
    assert selected_payloads(compacted, list(range(7))) == expected
    old_managed = lance.dataset(root / "managed", version=managed_version)
    assert descriptors(old_managed) == managed_refs
    assert selected_payloads(old_managed, list(range(7))) == expected

    # Ingested bytes are a managed copy whereas External descriptors still reference live source bytes.
    owned_source = root / "ingest-source.bin"
    source_bytes = bytes(range(128))
    owned_source.write_bytes(source_bytes)
    ingested = lance.write_dataset(
        make_blob_table([Blob.from_uri(owned_source.as_uri(), 16, 64)], managed=True),
        root / "ingested",
        data_storage_version="2.2",
        external_blob_mode="ingest",
    )
    assert descriptors(ingested)[0]["kind"] == 4
    assert selected_payloads(ingested, [0]) == [source_bytes[16:80]]
    owned_source.write_bytes(b"z" * len(source_bytes))
    assert selected_payloads(lance.dataset(root / "ingested"), [0]) == [source_bytes[16:80]]

    source.write_bytes(b"replaced")
    old_external = lance.dataset(root / "default", version=default.version)
    assert descriptors(old_external)[5] == default_refs[5]
    assert selected_payloads(old_external, [5]) == [b"replaced"]
    return {
        "descriptor_kinds": sorted({default_refs[i]["kind"] for i in range(1, 7)}
                                   | {managed_refs[i]["kind"] for i in range(1, 7)}
                                   | {explicit_refs[i]["kind"] for i in range(1, 7)}),
        "null_and_empty_distinct": True,
        "sparse_source_logical_bytes": sparse_stat.st_size,
        "sparse_selected_range_bytes": len(RANGE_BYTES),
        "sparse_selected_sha256": hashlib.sha256(RANGE_BYTES).hexdigest(),
        "managed_fragments_before": before,
        "managed_fragments_after": len(compacted.get_fragments()),
        "managed_object_references_preserved": True,
        "managed_ingest_survives_source_replacement": True,
        "external_snapshot_observes_source_replacement": True,
    }


def stable_rows(root: Path) -> dict:
    path = root / "rows"
    dataset = lance.write_dataset(
        pa.table({"key": list(range(8)), "score": [10 * key for key in range(8)]}),
        path,
        max_rows_per_file=2,
        data_storage_version="2.2",
        enable_stable_row_ids=True,
    )
    initial_version = dataset.version
    initial = {
        row["key"]: row
        for row in dataset.to_table(with_row_id=True, with_row_address=True).to_pylist()
    }
    dataset.update({"score": "score + 1000"}, where="key = 1")
    dataset.delete("key = 2")
    dataset.add_columns({"feature": "score * 2"})
    dataset.alter_columns({"path": "feature", "name": "derived"})
    before = lance.dataset(path)
    fragment_count = len(before.get_fragments())
    before.optimize.compact_files(
        target_rows_per_fragment=128, materialize_deletions=True, num_threads=1
    )
    compacted = lance.dataset(path)
    assert len(compacted.get_fragments()) < fragment_count
    current = {
        row["key"]: row
        for row in compacted.to_table(with_row_id=True, with_row_address=True).to_pylist()
    }
    assert set(current) == set(initial) - {2}
    assert current[1]["score"] == 1010 and current[1]["derived"] == 2020
    assert all(row["_rowid"] == initial[key]["_rowid"] for key, row in current.items())
    assert any(row["_rowaddr"] != initial[key]["_rowaddr"] for key, row in current.items())
    historical = lance.dataset(path, version=initial_version)
    assert "derived" not in historical.schema.names and "feature" not in historical.schema.names
    assert {
        row["key"]: row
        for row in historical.to_table(with_row_id=True, with_row_address=True).to_pylist()
    } == initial
    return {
        "initial_version": initial_version,
        "compacted_version": compacted.version,
        "fragments_before": fragment_count,
        "fragments_after": len(compacted.get_fragments()),
        "surviving_stable_rows": len(current),
        "unstable_physical_addresses_changed": True,
        "historical_version_and_schema_preserved": True,
    }


def main() -> None:
    assert lance.__version__ == SDK_VERSION
    assert pa.__version__ == ARROW_VERSION
    assert version("lance-namespace") == "0.13.0"
    assert version("numpy") == "2.3.5"
    with tempfile.TemporaryDirectory(prefix="pangrova-lance-upstream-format-") as directory:
        root = Path(directory)
        result = {
            "upstream_sdk": lance.__version__,
            "pyarrow": pa.__version__,
            "scope": "official SDK local format oracle; not Pangrova runtime or production provider qualification",
            "blob_v2": blob_placements(root),
            "stable_rows": stable_rows(root),
        }
        print(json.dumps(result, sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
