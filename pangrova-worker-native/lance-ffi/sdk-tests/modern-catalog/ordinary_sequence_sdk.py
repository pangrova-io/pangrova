#!/usr/bin/env python3
"""Independent official Lance 15 SDK ordinary multimodal sequence and history oracle."""
from __future__ import annotations

import argparse
import hashlib
from importlib.metadata import version
from pathlib import Path

import lance
import numpy as np
import pyarrow as pa


def verify(root: Path) -> None:
    assert (version("pylance"), pa.__version__, np.__version__) == ("15.0.0", "20.0.0", "2.3.5")
    item = pa.field("token", pa.string(), nullable=True, metadata={b"logical": b"token-sequence"})
    sequence = pa.large_list(item)
    dictionary_type = pa.dictionary(pa.int8(), pa.string())
    schema = pa.schema([
        pa.field("id", pa.int64(), nullable=False),
        pa.field("sequence", sequence),
        pa.field("label", dictionary_type, metadata={b"logical": b"label"}),
    ], metadata={b"dataset": b"ordinary-sequence"})

    def table(ids, lists, indexes, labels):
        dictionary = pa.DictionaryArray.from_arrays(pa.array(indexes, type=pa.int8()), pa.array(labels))
        return pa.Table.from_arrays([
            pa.array(ids, type=pa.int64()), pa.array(lists, type=sequence), dictionary,
        ], schema=schema)

    initial = table([11, 12, 13, 14], [["lake", None, "river"], None, [], ["harbor"]],
                    [1, None, 0, 2], ["lake", "warehouse", "river"])
    created = lance.write_dataset(initial, root, data_storage_version="2.2", enable_stable_row_ids=True)
    before = lance.dataset(root, version=1).to_table(with_row_id=True, with_row_address=True)
    assert before.select(initial.column_names).to_pylist() == initial.to_pylist()
    assert before.select(initial.column_names).schema.equals(schema, check_metadata=True)

    appended = table([15, 16], [["train", None], ["station"]], [0, 1], ["station", "train"])
    updated = lance.write_dataset(appended, root, mode="append", data_storage_version="2.2")
    actual = lance.dataset(root, version=2).to_table(with_row_id=True, with_row_address=True)
    historical = lance.dataset(root, version=1).to_table(with_row_id=True, with_row_address=True)
    assert actual.select(initial.column_names).to_pylist() == initial.to_pylist() + appended.to_pylist()
    assert historical.to_pylist() == before.to_pylist()
    assert actual.column("_rowid").to_pylist() == list(range(6))
    assert actual.column("_rowaddr").to_pylist()[:4] == before.column("_rowaddr").to_pylist()
    assert actual.select(initial.column_names).schema.equals(schema, check_metadata=True)
    assert (created.version, updated.version) == (1, 2)
    assert len(updated.get_fragments()) == 2
    print("Official Lance", version("pylance"), "Arrow", pa.__version__, "rows", actual.num_rows,
          "versions", created.version, updated.version, "stable_ids", actual.column("_rowid").to_pylist())
    print(actual.to_pylist())


def verify_sidecar_history(root: Path) -> None:
    """Ordinary only: stable field IDs select the exact version's data carriers."""
    schema = pa.schema([pa.field("id", pa.int64(), nullable=False)] +
                       [pa.field(f"attribute_{i}", pa.int64()) for i in range(32)],
                       metadata={b"dataset": b"sidecar-history"})
    first = pa.Table.from_arrays([pa.array(range(12), type=pa.int64())] +
                                [pa.array([i + row for row in range(12)], type=pa.int64())
                                 for i in range(32)], schema=schema)
    dataset = lance.write_dataset(first, root, data_storage_version="2.2",
                                  enable_stable_row_ids=True, max_rows_per_file=4)

    def receipt(file):
        path = root / "data" / file.path
        digest = hashlib.sha256()
        with path.open("rb") as reader:
            while chunk := reader.read(65536):
                digest.update(chunk)
        assert path.stat().st_size == file.file_size_bytes
        return (file.path, file.file_size_bytes, digest.hexdigest())

    def selection(version_number, column):
        retained = lance.dataset(root, version=version_number)
        field_id = retained.lance_schema.field(column).id()
        selected = []
        for fragment in retained.get_fragments():
            owners = [file for file in fragment.metadata.files if field_id in file.fields]
            if owners:
                assert len(owners) == 1
                selected.append(receipt(owners[0]))
            else:
                assert retained.schema.field(column).nullable
        return field_id, tuple(selected)

    dataset.add_columns({"sample": "id * 2"})
    computed = dataset.version
    original_id, original_receipts = selection(computed, "sample")
    assert len(original_receipts) == 3
    dataset.add_columns({"margin": "id + 100"})
    dataset.add_columns(pa.field("optional", pa.int64(), nullable=True))
    nullable = dataset.version
    assert selection(nullable, "optional")[1] == ()
    dataset.alter_columns({"path": "sample", "name": "renamed"})
    renamed = dataset.version
    assert selection(renamed, "renamed") == (original_id, original_receipts)
    dataset.drop_columns(["renamed"])
    dropped = dataset.version
    dataset.add_columns({"renamed": "id + 1000"})
    readded = dataset.version
    new_id, new_receipts = selection(readded, "renamed")
    assert new_id != original_id and new_receipts != original_receipts
    assert set(path for path, _, _ in original_receipts).isdisjoint(path for path, _, _ in new_receipts)
    assert "renamed" not in lance.dataset(root, version=dropped).schema.names
    # Every old physical object remains at the exact historical receipt.
    assert selection(computed, "sample") == (original_id, original_receipts)
    assert selection(renamed, "renamed") == (original_id, original_receipts)
    rows = [11, 0, 4, 9, 4]
    old = lance.dataset(root, version=renamed).take(rows, columns=["renamed", "id"])
    new = lance.dataset(root, version=readded).take(rows, columns=["renamed", "id", "optional"])
    assert old.column("renamed").to_pylist() == [2 * row for row in rows]
    assert new.column("renamed").to_pylist() == [1000 + row for row in rows]
    assert new.column("optional").null_count == len(rows)
    assert old.column("id").to_pylist() == new.column("id").to_pylist() == rows
    for v in [computed, nullable, renamed, dropped, readded]:
        assert lance.dataset(root, version=v).to_table(columns=["id"], with_row_id=True).column(
            "_rowid").to_pylist() == list(range(12))
    print("Official sidecar history", computed, nullable, renamed, dropped, readded,
          "stable field IDs", original_id, new_id, "retained ordinary carrier receipts",
          len(original_receipts), len(new_receipts))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    root = parser.parse_args().root.resolve()
    verify(root)
    verify_sidecar_history(root.with_name(root.name + "-sidecars"))
