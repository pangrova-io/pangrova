#!/usr/bin/env python3
"""Real official schema evolution and stable-row historical snapshots."""
from __future__ import annotations

import argparse
import json
from importlib.metadata import version
from pathlib import Path

import lance
import pyarrow as pa
from lance.schema import LanceSchema
from fixture_snapshot import snapshot_entry

INITIAL_SCHEMA = pa.schema([
    pa.field("key", pa.int64(), nullable=False),
    pa.field("small", pa.int32()),
    pa.field("text", pa.string()),
    pa.field("gone", pa.int64()),
    pa.field("meta", pa.struct([pa.field("a", pa.int32()), pa.field("b", pa.string())])),
])


def table(start: int, *, nullable_parent: bool = True) -> pa.Table:
    keys = list(range(start, start + 4))
    small = [-(2**31), None, 2**31 - 1, 30, 40, 50, 60, 70]
    return pa.Table.from_arrays([
        pa.array(keys, type=pa.int64()), pa.array([small[i] for i in keys], type=pa.int32()),
        pa.array([None if i == 2 else f"t{i}" for i in keys], type=pa.string()),
        pa.array([i + 100 for i in keys], type=pa.int64()),
        pa.array([None if i == 3 and nullable_parent else {"a": None if i == 1 else i, "b": f"b{i}"} for i in keys],
                 type=INITIAL_SCHEMA.field("meta").type),
    ], schema=INITIAL_SCHEMA)


def describe(field) -> dict:
    arrow = field.to_arrow()
    dtype = arrow.type
    kind = "struct" if pa.types.is_struct(dtype) else {pa.int32(): "i32", pa.int64(): "i64", pa.string(): "utf8"}[dtype]
    return {"name": field.name(), "id": field.id(), "nullable": arrow.nullable,
            "type": kind, "children": [describe(child) for child in field.children()]}


def explicit_field(field):
    arrow = field.to_arrow()
    metadata = dict(arrow.metadata or {})
    metadata[b"lance:field_id"] = str(field.id()).encode()
    dtype = pa.struct([explicit_field(child) for child in field.children()]) if pa.types.is_struct(arrow.type) else arrow.type
    return pa.field(arrow.name, dtype, arrow.nullable, metadata=metadata)


def generate(root: Path) -> None:
    assert version("pylance") == "14.0.3" and pa.__version__ == "20.0.0"
    directory = root / "schema"
    dataset = lance.write_dataset(table(0), directory, data_storage_version="2.2",
                                  enable_stable_row_ids=True, max_rows_per_file=4)
    dataset = lance.write_dataset(table(4), directory, mode="append", max_rows_per_file=4)
    snapshots = []
    rejected = []

    def snapshot(label: str, dataset, directory: Path, *, deleted: bool = False, partial_nested: bool = False):
        columns = list(dataset.schema.names)
        oracle_columns = columns
        try:
            entry = snapshot_entry(root, label, dataset, directory, oracle_columns, expected_deletion=deleted)
        except Exception as error:
            if not partial_nested:
                raise
            # Some pinned V2.0 structural split manifests are written, but
            # the official scanner itself rejects their complete projection.
            # Keep the exact accepted manifest and independent scalar oracle;
            # never fabricate or normalize a missing struct value.
            rejected.append({"operation": f"{label}-full-projection", "version": dataset.version, "error": str(error)})
            oracle_columns = [name for name in columns if name != "meta"]
            entry = snapshot_entry(root, label, dataset, directory, oracle_columns, expected_deletion=deleted)
        entry["schema"] = [describe(field) for field in dataset.lance_schema.fields()]
        entry["oracle_columns"] = oracle_columns
        entry["projection_order"] = list(reversed(oracle_columns))
        actual = dataset.to_table(columns=entry["projection_order"], with_row_id=True, with_row_address=True)
        assert actual.schema.names[:-2] == entry["projection_order"]
        assert sorted(actual.to_pylist(), key=lambda row: row["_rowid"]) == sorted([
            {name: row[name] for name in oracle_columns + ["_rowid", "_rowaddr"]} for row in entry["rows"]
        ], key=lambda row: row["_rowid"])
        entry["partial_nested"] = partial_nested
        snapshots.append(entry)
        return entry

    before = snapshot("initial", dataset, directory)
    dataset.add_columns({"derived": "CAST(key * 2 AS BIGINT)"})
    snapshot("add-computed", dataset, directory)
    dataset.add_columns(pa.field("optional", pa.int64(), nullable=True))
    snapshot("add-all-null", dataset, directory)
    dataset.alter_columns({"path": "small", "name": "renamed"}, {"path": "meta.a", "name": "a_renamed"})
    renamed = snapshot("rename", dataset, directory)
    assert renamed["schema"][1]["id"] == before["schema"][1]["id"]
    dataset.alter_columns({"path": "renamed", "data_type": pa.int64()})
    widened = snapshot("widen", dataset, directory)
    assert widened["schema"][1]["type"] == "i64" and widened["schema"][1]["id"] != renamed["schema"][1]["id"]
    dataset.drop_columns(["gone"])
    snapshot("drop", dataset, directory)
    dataset.add_columns({"gone": "CAST(key + 1000 AS BIGINT)"})
    readded = snapshot("readd-same-name", dataset, directory)
    assert readded["schema"][-1]["name"] == "gone" and readded["schema"][-1]["id"] != before["schema"][3]["id"]

    # Do not invent a persisted reorder by positional IDs. The pinned Python
    # public LanceSchema conversion currently discards explicit field IDs;
    # an actual Project attempt fails on the original physical mapping.
    old = dataset.version
    fields = dataset.lance_schema.fields()
    wanted = [(field.name(), field.id()) for field in reversed(fields)]
    candidate = LanceSchema.from_pyarrow(pa.schema([explicit_field(field) for field in reversed(fields)], metadata=dataset.schema.metadata))
    actual = [(field.name(), field.id()) for field in candidate.fields()]
    assert actual != wanted
    try:
        lance.LanceDataset.commit(dataset, lance.LanceOperation.Project(candidate, preserves_nullability=True), read_version=old)
    except Exception as error:
        rejected.append({"operation": "persisted-reorder", "version": old, "wanted_ids": wanted,
                         "actual_conversion_ids": actual, "error": str(error)})
    else:
        raise AssertionError("Positional-ID reorder must not publish a new snapshot")
    dataset = lance.dataset(directory)
    assert dataset.version == old

    dataset.alter_columns({"path": "meta.a_renamed", "data_type": pa.int64()})
    snapshot("nested-split-widen", dataset, directory, partial_nested=True)
    dataset.drop_columns(["meta.b"])
    snapshot("nested-drop", dataset, directory)
    dataset.update_config({"lance.row_lineage.spill": "true", "lance.row_lineage.inline_max_bytes": "0"})
    assert dataset.update({"renamed": "renamed + 100", "optional": "CAST(key + 10000 AS BIGINT)"}, where="key = 2 OR key = 5")["num_rows_updated"] == 2
    snapshot("stable-partial-update", dataset, directory, deleted=True)
    dataset.delete("key = 7")
    snapshot("stable-delete", dataset, directory, deleted=True)
    dataset.optimize.compact_files(target_rows_per_fragment=64, num_threads=1, compaction_mode="reencode")
    snapshot("stable-compact", dataset, directory)
    clone_dir = root / "clone"
    clone = dataset.shallow_clone(clone_dir, dataset.version)
    snapshot("stable-clone", clone, clone_dir)

    # A downcast would lose the now-updated Int64 value beyond Int32 max.
    old = dataset.version
    for name, dtype in [("lossy-downcast", pa.int32()), ("cross-family-cast", pa.string())]:
        try:
            dataset.alter_columns({"path": "renamed", "data_type": dtype})
        except Exception as error:
            rejected.append({"operation": name, "version": old, "error": str(error)})
        else:
            raise AssertionError(f"Unqualified operation {name} must not publish")
        assert lance.dataset(directory).version == old

    # The earlier V2.0 and V2.1 physical grammars must preserve the same
    # field-ID evolution rule, particularly their different struct headers.
    try:
        lance.write_dataset(table(0), root / "unsupported-v20-null-parent", data_storage_version="2.0",
                            enable_stable_row_ids=True)
    except Exception as error:
        rejected.append({"operation": "v2.0-null-struct-parent", "error": str(error)})
    else:
        raise AssertionError("Pinned V2.0 shall not silently normalize nullable struct parents")

    for grammar in ["2.0", "2.1"]:
        grammar_dir = root / f"schema-{grammar.replace('.', '')}"
        older = lance.write_dataset(table(0, nullable_parent=grammar != "2.0"), grammar_dir, data_storage_version=grammar,
                                    enable_stable_row_ids=True, max_rows_per_file=4)
        older = lance.write_dataset(table(4, nullable_parent=grammar != "2.0"), grammar_dir, mode="append", max_rows_per_file=4)
        snapshot(f"grammar-{grammar}-initial", older, grammar_dir)
        older.add_columns({"derived": "CAST(key * 2 AS BIGINT)"})
        older.add_columns(pa.field("optional", pa.int64(), nullable=True))
        older.alter_columns({"path": "small", "name": "renamed"}, {"path": "meta.a", "name": "a_renamed"})
        older.alter_columns({"path": "renamed", "data_type": pa.int64()})
        older.drop_columns(["gone"])
        snapshot(f"grammar-{grammar}-evolved", older, grammar_dir)
        older.alter_columns({"path": "meta.a_renamed", "data_type": pa.int64()})
        snapshot(f"grammar-{grammar}-nested-split", older, grammar_dir, partial_nested=True)
        older.drop_columns(["meta.b"])
        snapshot(f"grammar-{grammar}-nested-drop", older, grammar_dir)

    (root / "schema-evolution-fixtures.json").write_text(json.dumps({"snapshots": snapshots, "rejected": rejected}, indent=2) + "\n")
    print(json.dumps({"sdk": version("pylance"), "snapshots": [{"label": row["label"], "version": row["version"], "fields": [(field["name"], field["id"]) for field in row["schema"]]} for row in snapshots], "rejected": rejected}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    args.root.mkdir(parents=True, exist_ok=True)
    generate(args.root.resolve())
