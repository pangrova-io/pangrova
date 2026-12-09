#!/usr/bin/env python3
"""Independent official Lance 15 SDK ordinary multimodal sequence and history oracle."""
from __future__ import annotations

import argparse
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


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    verify(parser.parse_args().root.resolve())
