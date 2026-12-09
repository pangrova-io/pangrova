#!/usr/bin/env python3
"""Exercise the production Native reader through the real official SDK C stream."""

from __future__ import annotations

import ctypes
import sys
from pathlib import Path

import lance
import pyarrow as pa
from ordinary_managed_blob_sdk import MEDIA, SCHEMA, table, verify_media


class ArrowArrayStream(ctypes.Structure):
    _fields_ = [(name, ctypes.c_void_p) for name in (
        "get_schema", "get_next", "get_last_error", "release", "private_data",
    )]


def main(root: Path, library: Path) -> None:
    assert lance.__version__ == "15.0.0" and pa.__version__ == "20.0.0"
    root.mkdir(parents=True, exist_ok=True)
    values = [
        None if key % 11 == 0 else
        b"" if key % 11 == 1 else
        f"frame-{key}".encode() if key % 11 == 2 else
        bytes([key % 251]) * (8192 + key if key % 11 >= 8 else 1000 + key)
        for key in range(132)
    ]
    paths = [root / "input-0.arrow", root / "input-1.arrow"]
    for ordinal, path in enumerate(paths):
        first = ordinal * 66
        with pa.OSFile(str(path), "wb") as sink, pa.ipc.new_stream(sink, SCHEMA) as writer:
            writer.write_table(table(first, values[first:first + 66]), max_chunksize=66)

    dll = ctypes.CDLL(str(library.resolve()))
    open_blob = dll.open_ordinary_blob
    open_blob.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.POINTER(ArrowArrayStream)]
    open_blob.restype = ctypes.c_int

    def open_real() -> pa.RecordBatchReader:
        stream = ArrowArrayStream()
        assert open_blob(*(str(path).encode() for path in paths), ctypes.byref(stream)) == 0
        reader = pa.RecordBatchReader._import_from_c(ctypes.addressof(stream))
        assert reader.schema.equals(SCHEMA, check_metadata=True)
        return reader

    # This is the real immutable Native source, not a Python replacement.
    batches: list[int] = []
    keys: list[int] = []
    with open_real() as reader:
        for batch in reader:
            batches.append(len(batch))
            keys.extend(batch.column(0).to_pylist())
    assert batches == [64, 2, 64, 2] and keys == list(range(132))

    with open_real() as reader:
        dataset = lance.write_dataset(
            reader, root / "dataset", data_storage_version="2.2",
            enable_stable_row_ids=True, max_rows_per_file=32,
        )
    assert dataset.version == 1 and dataset.count_rows() == len(values)
    assert dataset.schema.metadata == SCHEMA.metadata
    assert dataset.schema.field(MEDIA).metadata == SCHEMA.field(MEDIA).metadata
    reopened = lance.dataset(root / "dataset", version=1)
    verify_media(reopened, dict(enumerate(values)))
    print("Production C++ immutable Blob reader → Arrow C stream 64/2/64/2 → "
          "official Lance15 CREATE → retained version1: 132 exact stable IDs, "
          "original metadata, NULL/empty, media SHA-256 and ordinary seek ranges")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
