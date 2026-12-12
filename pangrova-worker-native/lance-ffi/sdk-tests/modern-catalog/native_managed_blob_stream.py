#!/usr/bin/env python3
"""Exercise the production Native reader through the real official SDK C stream."""

from __future__ import annotations

import ctypes
import subprocess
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

    # The same logical VARCHAR/VARBINARY values may have either Arrow offset
    # width. Preserve the SDK's frozen ordinary columns through the real
    # physical-to-logical Native spool without changing their semantics.
    logical_annotations = pa.struct([
        pa.field("description", pa.large_string(), metadata={b"role": b"caption"}),
        pa.field("signature", pa.large_binary()),
    ])
    descriptions_type = pa.list_(pa.field("item", pa.large_string(), metadata={b"role": b"caption"}))
    auxiliary_type = pa.map_(pa.string(), pa.large_binary())
    frames_type = pa.large_list(pa.field("item", pa.large_binary()))
    wide_schema = SCHEMA.append(pa.field("caption", pa.large_string(),
                                         metadata={b"role": b"description"})).append(
        pa.field("thumbnail", pa.large_binary(), metadata={b"role": b"auxiliary-media"})).append(
        pa.field("annotations", logical_annotations, metadata={b"kind": b"ordinary-row"})).append(
        pa.field("descriptions", descriptions_type)).append(pa.field("auxiliary", auxiliary_type)).append(
        pa.field("frames", frames_type))
    blob_children = [child.with_type(pa.binary()) if child.name == "data" else child
                     for child in SCHEMA.field(MEDIA).type.storage_type]
    physical_schema = pa.schema([
        pa.field("key", pa.int64()), pa.field(MEDIA, pa.struct(blob_children)),
        pa.field("caption", pa.string()), pa.field("thumbnail", pa.binary()),
        pa.field("annotations", pa.struct([pa.field("description", pa.string()),
                                           pa.field("signature", pa.binary())])),
        pa.field("descriptions", pa.list_(pa.string())),
        pa.field("auxiliary", pa.map_(pa.string(), pa.binary())),
        pa.field("frames", pa.large_list(pa.binary())),
    ])
    captions = [None if key % 5 == 0 else "" if key % 7 == 0 else f"帧-{key}"
                for key in range(len(values))]
    thumbnails = [None if key % 9 == 0 else b"" if key % 3 == 0 else bytes([key]) * 31
                  for key in range(len(values))]
    annotations = [None if key % 11 == 0 else {"description": captions[key],
                                              "signature": thumbnails[key]}
                   for key in range(len(values))]
    descriptions = [None if key % 11 == 0 else [] if key < 17 or key % 7 == 0 else [None, captions[key], ""]
                    for key in range(len(values))]
    auxiliary = [None if key % 13 == 0 else [] if key < 17 or key % 7 == 0 else
                 [("preview", thumbnails[key]), ("secondary", b"")]
                 for key in range(len(values))]
    frames = [None if key % 13 == 0 else [] if key < 17 or key % 7 == 0 else [thumbnails[key], None, b""]
              for key in range(len(values))]
    wide_paths = [root / "physical-wide-0.arrow", root / "physical-wide-1.arrow"]
    for ordinal, path in enumerate(wide_paths):
        first = ordinal * 66
        logical = pa.Table.from_arrays([
            *table(first, values[first:first + 66]).columns,
            pa.array(captions[first:first + 66], type=pa.large_string()),
            pa.array(thumbnails[first:first + 66], type=pa.large_binary()),
            pa.array(annotations[first:first + 66], type=logical_annotations),
            pa.array(descriptions[first:first + 66], type=descriptions_type),
            pa.array(auxiliary[first:first + 66], type=auxiliary_type),
            pa.array(frames[first:first + 66], type=frames_type),
        ], schema=wide_schema)
        with pa.OSFile(str(path), "wb") as sink, pa.ipc.new_stream(sink, physical_schema) as writer:
            writer.write_table(logical.cast(physical_schema), max_chunksize=66)
    schema_path = root / "wide-schema.arrow"
    with pa.OSFile(str(schema_path), "wb") as sink, pa.ipc.new_stream(sink, wide_schema):
        pass
    def wide_reader(scratch: Path) -> pa.RecordBatchReader:
        # Match the standalone production Native process: Arrow C++ imports
        # the frozen metadata without PyArrow's registered Python BlobType.
        # Then read the actual spooled originals from the official Python SDK.
        subprocess.run([sys.executable, "-c", """
import ctypes, sys
stage = ctypes.CDLL(sys.argv[1]).stage_ordinary_wide_blob
stage.argtypes = [ctypes.c_char_p] * 4
stage.restype = ctypes.c_int
raise SystemExit(stage(*(value.encode() for value in sys.argv[2:])) != 0)
""", str(library.resolve()), *(str(path) for path in wide_paths),
            str(schema_path), str(scratch)], check=True)
        stream = ArrowArrayStream()
        restored_paths = [scratch / f"input-{index}" / "segment-0.arrow" for index in range(2)]
        assert open_blob(*(str(path).encode() for path in restored_paths), ctypes.byref(stream)) == 0
        reader = pa.RecordBatchReader._import_from_c(ctypes.addressof(stream))
        assert reader.schema.equals(wide_schema, check_metadata=True)
        return reader

    with wide_reader(root / "wide-read-spool") as reader:
        restored = reader.read_all()
        assert restored.column("key").to_pylist() == list(range(len(values)))
        assert restored.column("caption").to_pylist() == captions
        assert restored.column("thumbnail").to_pylist() == thumbnails
        assert restored.column("annotations").to_pylist() == annotations
        assert restored.column("descriptions").to_pylist() == descriptions
        assert restored.column("auxiliary").to_pylist() == auxiliary
        assert restored.column("frames").to_pylist() == frames
    with wide_reader(root / "wide-write-spool") as reader:
        wide_dataset = lance.write_dataset(reader, root / "wide-dataset", data_storage_version="2.2",
                                          enable_stable_row_ids=True, max_rows_per_file=32)
    assert wide_dataset.version == 1
    wide_reopened = lance.dataset(root / "wide-dataset", version=1)
    verify_media(wide_reopened, dict(enumerate(values)))
    for column in ("caption", "thumbnail", "annotations", "descriptions", "auxiliary", "frames"):
        assert wide_reopened.schema.field(column).equals(wide_schema.field(column), check_metadata=True)
    ordinary = wide_reopened.to_table(columns=["key", "caption", "thumbnail", "annotations",
                                               "descriptions", "auxiliary", "frames"])
    assert ordinary.column("key").to_pylist() == list(range(len(values)))
    assert ordinary.column("caption").to_pylist() == captions
    assert ordinary.column("thumbnail").to_pylist() == thumbnails
    assert ordinary.column("annotations").to_pylist() == annotations
    assert ordinary.column("descriptions").to_pylist() == descriptions
    assert ordinary.column("auxiliary").to_pylist() == auxiliary
    assert ordinary.column("frames").to_pylist() == frames
    print("Production Native physical spool → exact logical LargeString/LargeBinary + ROW/LIST/MAP + Blob → "
          "official Lance15 version1: 132 stable ordinary values, NULL/empty/Unicode, "
          "metadata, media SHA-256 and ordinary seek ranges")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
