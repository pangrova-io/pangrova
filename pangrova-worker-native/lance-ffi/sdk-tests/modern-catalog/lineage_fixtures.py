#!/usr/bin/env python3
"""Produce real modern Lance row-lineage layouts, frozen by exact snapshot receipts."""
from __future__ import annotations

import argparse
import json
from importlib.metadata import version
from pathlib import Path

import lance
import pyarrow as pa

from fixture_snapshot import snapshot_entry

LINEAGE_IDS = {-3, -4, -5}


def table(start: int) -> pa.Table:
    keys = list(range(start, start + 4))
    return pa.table({
        "key": pa.array(keys, type=pa.int64()),
        "meta": pa.array([{"a": i, "b": f"b{i}"} for i in keys],
                         type=pa.struct([("a", pa.int32()), ("b", pa.string())])),
        "tags": pa.array([[f"t{i}", None] for i in keys], type=pa.list_(pa.string())),
        "value": pa.array([i * 10 for i in keys], type=pa.int64()),
    })


def generate(root: Path) -> None:
    assert version("pylance") == "14.0.3" and pa.__version__ == "20.0.0"
    snapshots: list[dict] = []

    def snapshot(label: str, dataset, directory: Path, *, expected_deletion: bool = False) -> dict:
        entry = snapshot_entry(root, label, dataset, directory, ["key", "value"], expected_deletion=expected_deletion)
        snapshots.append(entry)
        return entry

    def make_dataset(directory: Path, file_version: str):
        dataset = lance.write_dataset(table(0), directory, data_storage_version=file_version,
                                      enable_stable_row_ids=True, max_rows_per_file=4)
        for start in [4, 8]:
            dataset = lance.write_dataset(table(start), directory, mode="append", max_rows_per_file=4)
        return dataset

    def spill(dataset) -> None:
        dataset.update_config({"lance.row_lineage.spill": "true", "lance.row_lineage.inline_max_bytes": "0"})

    def compact(dataset, mode: str) -> None:
        dataset.optimize.compact_files(target_rows_per_fragment=64, num_threads=1, compaction_mode=mode)
        assert len(dataset.get_fragments()) == 1

    for file_version, mode in [("2.0", "reencode"), ("2.1", "force_binary_copy")]:
        directory = root / f"v{file_version.replace('.', '')}"
        dataset = make_dataset(directory, file_version)
        before = snapshot(f"{file_version}-inline", dataset, directory)
        spill(dataset)
        compact(dataset, mode)
        after = snapshot(f"{file_version}-spilled", dataset, directory)
        assert all(after["fragments"][0]["spilled"])
        files = after["fragments"][0]["files"]
        assert len(files) == (1 if mode == "reencode" else 2)
        assert LINEAGE_IDS.issubset(set(files[-1]["fields"]))
        assert {row["_rowid"]: (row["_row_created_at_version"], row["_row_last_updated_at_version"])
                for row in before["rows"]} == {row["_rowid"]: (row["_row_created_at_version"], row["_row_last_updated_at_version"])
                                                for row in after["rows"]}

    directory = root / "v22"
    dataset = make_dataset(directory, "2.2")
    snapshot("2.2-inline", dataset, directory)
    spill(dataset)
    assert dataset.update({"value": "value + 1000"}, where="key < 4")["num_rows_updated"] == 4
    mixed = snapshot("2.2-mixed-update", dataset, directory)
    assert any(fragment["spilled"] == [True, True, False] for fragment in mixed["fragments"])
    compact(dataset, "reencode")
    compacted = snapshot("2.2-spilled", dataset, directory)
    assert all(compacted["fragments"][0]["spilled"])
    assert len(compacted["fragments"][0]["files"]) == 1
    clone_dir = root / "v22-clone"
    clone = dataset.shallow_clone(clone_dir, dataset.version)
    cloned = snapshot("2.2-clone", clone, clone_dir)
    assert cloned["bases"] and cloned["fragments"][0]["files"][0]["base"] == 0
    assert cloned["rows"] == compacted["rows"]
    dataset.delete("key = 11")
    snapshot("2.2-deleted", dataset, directory, expected_deletion=True)

    def simple(count: int) -> pa.Table:
        keys = list(range(count))
        return pa.table({"key": pa.array(keys, type=pa.int64()), "value": pa.array([i * 10 for i in keys], type=pa.int64())})

    # Partial update keeps the old stable IDs in tombstoned physical slots
    # and introduces their live versions in a newly written fragment.
    directory = root / "visibility-array"
    dataset = lance.write_dataset(simple(12), directory, data_storage_version="2.2",
                                  enable_stable_row_ids=True, max_rows_per_file=12)
    snapshot("visibility-array-before", dataset, directory)
    spill(dataset)
    assert dataset.update({"value": "value + 1000"}, where="key = 2 OR key = 5")["num_rows_updated"] == 2
    updated = snapshot("visibility-array-updated", dataset, directory, expected_deletion=True)
    assert any(f["deletion"] and f["deletion"]["file_type"] == "array" for f in updated["fragments"])
    dataset.delete("key = 7")
    deleted = snapshot("visibility-array-deleted", dataset, directory, expected_deletion=True)
    assert len(deleted["rows"]) == 11
    clone_dir = root / "visibility-array-clone"
    clone = dataset.shallow_clone(clone_dir, dataset.version)
    cloned = snapshot("visibility-array-clone", clone, clone_dir, expected_deletion=True)
    assert any(f["deletion"] and f["deletion"]["base"] == 0 for f in cloned["fragments"])
    compact(dataset, "reencode")
    snapshot("visibility-array-compacted", dataset, directory)

    # Above the SDK's promotion threshold, real deletion file is Roaring.
    directory = root / "visibility-bitmap"
    dataset = lance.write_dataset(simple(12_000), directory, data_storage_version="2.2",
                                  enable_stable_row_ids=True, max_rows_per_file=12_000)
    snapshot("visibility-bitmap-before", dataset, directory)
    dataset.delete("key % 2 = 0")
    bitmap = snapshot("visibility-bitmap-deleted", dataset, directory, expected_deletion=True)
    assert len(bitmap["rows"]) == 6_000
    assert bitmap["fragments"][0]["deletion"]["file_type"] == "bitmap"
    clone_dir = root / "visibility-bitmap-clone"
    clone = dataset.shallow_clone(clone_dir, dataset.version)
    cloned = snapshot("visibility-bitmap-clone", clone, clone_dir, expected_deletion=True)
    assert cloned["fragments"][0]["deletion"]["base"] == 0

    (root / "lineage-fixtures.json").write_text(json.dumps(snapshots, indent=2) + "\n")
    print(json.dumps({"sdk": version("pylance"), "snapshots": [{"label": entry["label"], "version": entry["version"],
                      "placements": [item["spilled"] for item in entry["fragments"]]} for entry in snapshots]}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    args.root.mkdir(parents=True, exist_ok=True)
    generate(args.root.resolve())
