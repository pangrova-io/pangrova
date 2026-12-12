#!/usr/bin/env python3
"""Bounded SDK-created scalar index history and independent flat-read oracle."""
from __future__ import annotations

import argparse
import json
from importlib.metadata import version
from pathlib import Path

import lance
import pyarrow as pa

from fixture_snapshot import snapshot_entry


def generate_scalar_inventory(root: Path, *, stable: bool = False, index_type: str = "BTREE") -> None:
    # SDK-created index versions. The metadata oracle intentionally supplies
    # no index object receipts: the inventory is a stored declaration, not
    # a physical receipt or proof that a retrieval operation is supported.
    directory = root / "index-inventory"
    indexed = lance.write_dataset(pa.table({
        "key": pa.array([*range(512), 42, 42], type=pa.int64()),
        "category": pa.array(["a", "b"] * 257),
        "payload": pa.array(range(1000, 1514), type=pa.int64()),
    }), directory, data_storage_version="2.2", enable_stable_row_ids=stable,
        max_rows_per_file=256)
    before = snapshot_entry(root, "no-indices", indexed, directory,
                            ["key", "category", "payload"], include_lineage=False, include_rows=False)
    # Independent official bounded flat scanner oracle on the original
    # index-free snapshot. Index creation only adds metadata and payload;
    # the exact original physical data addresses remain unchanged.
    index_match_rows = indexed.scanner(
        columns=["key", "payload"], filter="key IN (42, 123, 456)", with_row_address=True, with_row_id=stable,
        batch_size=64).to_table().to_pylist()
    assert sorted(row["key"] for row in index_match_rows) == [42, 42, 42, 123, 456]
    indexed.create_scalar_index("key", index_type)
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


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    assert version("pylance") == "15.0.0" and pa.__version__ == "20.0.0"
    args.root.mkdir(parents=True, exist_ok=True)
    generate_scalar_inventory(args.root.resolve())
    for index_type in ("BTREE", "BITMAP"):
        stable_root = args.root.resolve() / ("stable-" + index_type.lower())
        stable_root.mkdir()
        generate_scalar_inventory(stable_root, stable=True, index_type=index_type)
    print(json.dumps({"sdk": version("pylance"), "rows_per_dataset": 514,
                      "datasets": 3, "indexed_historical_versions": 6}))
