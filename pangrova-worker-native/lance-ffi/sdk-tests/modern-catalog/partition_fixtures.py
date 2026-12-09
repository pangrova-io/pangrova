#!/usr/bin/env python3
"""Actual large historical SDK manifests with only selected partition receipts.

The oracle never collects the entire large table. All objects are positive
references from the selected official fragment and the exact manifest.
"""
from __future__ import annotations

import argparse
import json
import hashlib
from importlib.metadata import version
from pathlib import Path

import lance
import numpy as np
import pyarrow as pa

from fixture_snapshot import snapshot_entry


def data(start: int, count: int) -> pa.Table:
    return pa.table({"key": pa.array(np.arange(start, start + count, dtype=np.int64))})


def selected_snapshot(root: Path, directory: Path, label: str, dataset, count: int, columns: list[str], stable: bool) -> dict:
    all_fragments = [{"id": fragment.fragment_id, "rows": fragment.metadata.physical_rows}
                     for fragment in dataset.get_fragments()]
    included = [item for item in all_fragments if item["rows"] == count]
    assert len(included) == 1
    entry = snapshot_entry(root, label, dataset, directory, columns,
                           expected_deletion=True, selected_fragments={included[0]["id"]},
                           include_lineage=False)
    entry["all_partitions"] = all_fragments
    entry["total_physical_rows"] = sum(item["rows"] for item in all_fragments)
    entry["stable"] = stable
    entry["columns"] = columns
    assert len(entry["fragments"]) == 1
    assert len(entry["objects"]) == len(entry["fragments"][0]["files"]) + 1
    return entry


def generate(root: Path) -> None:
    assert version("pylance") == "14.0.3" and pa.__version__ == "20.0.0"
    directory = root / "large-stable"
    small = 20_000
    large = 600_000
    dataset = lance.write_dataset(data(0, small), directory,
                                  data_storage_version="2.2", enable_stable_row_ids=True,
                                  max_rows_per_file=small)
    # Two independently written unselected partitions. Each writer materializes
    # only its own Arrow table; the partition oracle contains just the small one.
    for start in (small, small + large):
        dataset = lance.write_dataset(data(start, large), directory, mode="append",
                                      max_rows_per_file=large)
    dataset.add_columns({"derived": "CAST(key * 2 AS BIGINT)"})
    dataset.delete("key < 8192 OR key = 18000")
    entry = selected_snapshot(root, directory, "large-stable", dataset, small, ["key", "derived"], True)
    assert entry["total_physical_rows"] == small + 2 * large > 1_048_576
    assert len(entry["fragments"][0]["files"]) == 2
    assert len(entry["rows"]) == small - 8193
    assert entry["rows"][0]["key"] == 8192

    # The existing ordinary C Data read path must not invent a requirement
    # for stable IDs on an official V2.0 table. Physical visibility is exact
    # even when no stable logical ID capability exists.
    directory = root / "legacy-no-stable"
    dataset = lance.write_dataset(data(0, 7_000), directory,
                                  data_storage_version="2.0", enable_stable_row_ids=False,
                                  max_rows_per_file=7_000)
    dataset = lance.write_dataset(data(7_000, 8_000), directory, mode="append",
                                  max_rows_per_file=8_000)
    dataset.delete("key < 2048 OR key = 5000")
    legacy = selected_snapshot(root, directory, "legacy-no-stable", dataset,
                               7_000, ["key"], False)
    assert legacy["total_physical_rows"] == 15_000
    assert len(legacy["rows"]) == 7_000 - 2049
    # Stream a whole partition larger than the legacy stable-index limit.
    # Both the input and the independent visible-offset oracle are bounded.
    directory = root / "sparse-large-partition"
    rows = 1_048_576 + 8193
    schema = pa.schema([("key", pa.int64())])
    batches = (data(start, min(4096, rows - start)).to_batches()[0]
               for start in range(0, rows, 4096))
    ds = lance.write_dataset(pa.RecordBatchReader.from_batches(schema, batches), directory,
                             data_storage_version="2.2", max_rows_per_file=rows)
    removed = (0, 4097, rows - 2)
    ds.delete(f"key IN ({','.join(map(str, removed))})")
    [fragment] = ds.get_fragments()
    assert fragment.metadata.physical_rows == rows
    big = snapshot_entry(root, "sparse-large-partition", ds, directory, ["key"],
                         expected_deletion=True, include_lineage=False, include_rows=False)
    digest = hashlib.sha256()
    count = 0
    for batch in ds.scanner(columns=["key"], with_row_address=True, batch_size=4096).to_batches():
        offsets = batch.column("_rowaddr").to_numpy().astype("<u8", copy=False)
        assert batch.num_rows <= 4096 and np.array_equal(offsets, batch.column("key").to_numpy())
        digest.update(offsets.tobytes())
        count += len(offsets)
    assert count == rows - len(removed)
    big["visible_count"], big["visible_sha256"] = count, digest.hexdigest()
    (root / "large-visible-offsets.json").write_text(json.dumps(big) + "\n")
    # SDK-created index versions. The metadata oracle intentionally supplies
    # no index object receipts: the inventory is a stored declaration, not
    # a physical receipt or proof that a retrieval operation is supported.
    directory = root / "index-inventory"
    indexed = lance.write_dataset(pa.table({
        "key": pa.array([*range(512), 42, 42], type=pa.int64()),
        "category": pa.array(["a", "b"] * 257),
        "payload": pa.array(range(1000, 1514), type=pa.int64()),
    }), directory, data_storage_version="2.2", enable_stable_row_ids=False,
        max_rows_per_file=256)
    before = snapshot_entry(root, "no-indices", indexed, directory,
                            ["key", "category", "payload"], include_lineage=False, include_rows=False)
    # Independent official bounded flat scanner oracle on the original
    # index-free snapshot. Index creation only adds metadata and payload;
    # the exact original physical data addresses remain unchanged.
    index_match_rows = indexed.scanner(
        columns=["key", "payload"], filter="key IN (42, 123, 456)", with_row_address=True,
        batch_size=64).to_table().to_pylist()
    assert sorted(row["key"] for row in index_match_rows) == [42, 42, 42, 123, 456]
    indexed.create_scalar_index("key", "BTREE")
    first = snapshot_entry(root, "one-index", indexed, directory,
                           ["key", "category", "payload"], include_lineage=False, include_rows=False)
    first["index_match_rows"] = index_match_rows
    indexed.create_scalar_index("category", "BITMAP")
    second = snapshot_entry(root, "two-indices", indexed, directory,
                            ["key", "category", "payload"], include_lineage=False, include_rows=False)
    # The independent official pre-index flat oracle also applies to this
    # historical two-index snapshot: only metadata and index objects changed.
    second["index_match_rows"] = index_match_rows
    assert before["version"] < first["version"] < second["version"]
    (root / "index-inventory-fixtures.json").write_text(
        json.dumps([before, first, second], indent=2) + "\n")
    snapshots = [entry, legacy]
    (root / "partition-fixtures.json").write_text(json.dumps(snapshots, indent=2) + "\n")
    print(json.dumps({"sdk": version("pylance"), "partitions": [
        {"label": item["label"], "version": item["version"],
         "table_physical_rows": item["total_physical_rows"],
         "selected_physical_rows": item["fragments"][0]["rows"],
         "selected_visible_rows": len(item["rows"]), "receipts": len(item["objects"])}
        for item in snapshots]}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    args.root.mkdir(parents=True, exist_ok=True)
    generate(args.root.resolve())
