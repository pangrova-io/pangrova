"""Produce and independently verify the scalar external-registration receipt fixture with PyLance 14."""
import argparse
import base64
import json
import tempfile
from importlib.metadata import version
from pathlib import Path

import lance
import pyarrow as pa


ORIGINAL_SCHEMA = pa.schema([pa.field("id", pa.int64(), nullable=True)])
ORIGINAL_ROWS = {1: [7], 2: [7, 9]}


def read_rows(root, selected):
    return lance.dataset(root, version=selected).to_table(columns=["id"])["id"].to_pylist()


def manifest(selected):
    return f"_versions/{(1 << 64) - 1 - selected}.manifest"


def generate(output):
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary) / "source.lance"
        lance.write_dataset(pa.table({"id": [7]}), root, enable_v2_manifest_paths=True)
        lance.write_dataset(pa.table({"id": [9]}), root, mode="append")
        files, snapshots = {}, {}
        for selected in (1, 2):
            ds = lance.dataset(root, version=selected)
            paths = sorted([manifest(selected)] + ["data/" + f.path for fragment
                           in ds.get_fragments() for f in fragment.data_files()])
            rows = read_rows(root, selected)
            assert rows == ([7] if selected == 1 else [7, 9])
            snapshots[selected] = {"manifest": manifest(selected), "paths": paths, "rows": rows}
            for path in paths:
                files[path] = base64.b64encode((root / path).read_bytes()).decode("ascii")
        fixture = {"pylance": version("pylance"), "pyarrow": pa.__version__,
                   "schema": base64.b64encode(ds.schema.serialize().to_pybytes()).decode("ascii"),
                   "snapshots": snapshots, "files": files}
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(fixture, sort_keys=True, indent=2) + "\n")


def verify_snapshot(root, selected, snapshot, originals, schema):
    expected = snapshot["paths"]
    assert len(expected) == len(set(expected))
    members = {p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()}
    assert members == set(expected)
    for path in expected:
        assert (root / path).read_bytes() == base64.b64decode(originals[path], validate=True)
    ds = lance.dataset(root, version=selected)
    assert ds.version == selected and ds.schema.equals(schema, check_metadata=True)
    # A receipt describes its own bytes. It is not the independent source
    # of the scalar type and values promised by this historical fixture.
    assert ds.schema.equals(ORIGINAL_SCHEMA, check_metadata=True), "expected original BIGINT id schema"
    data = ["data/" + file.path for frag in ds.get_fragments() for file in frag.data_files()]
    assert len(data) == len(set(data))
    assert snapshot["manifest"] == manifest(selected)
    assert set(data) | {snapshot["manifest"]} == members
    expected_rows = ORIGINAL_ROWS[selected]
    assert all(type(value) is int for value in snapshot["rows"]) and snapshot["rows"] == expected_rows, \
        "unexpected original id rows in snapshot description"
    assert ds.count_rows() == len(expected_rows)
    assert ds.to_table(columns=["id"])["id"].to_pylist() == expected_rows, "unexpected original SDK id rows"


def verify(fixture, restored):
    contents = json.loads(fixture.read_text())
    assert contents["pylance"] == version("pylance") and contents["pyarrow"] == pa.__version__
    schema = pa.ipc.read_schema(pa.BufferReader(base64.b64decode(contents["schema"], validate=True)))
    for selected in (1, 2):
        snapshot = contents["snapshots"][str(selected)]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "original.lance"
            for path in snapshot["paths"]:
                destination = root / path
                destination.parent.mkdir(parents=True, exist_ok=True)
                destination.write_bytes(base64.b64decode(contents["files"][path], validate=True))
            verify_snapshot(root, selected, snapshot, contents["files"], schema)
        if restored is not None:
            verify_snapshot(restored / str(selected), selected, snapshot, contents["files"], schema)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["generate", "verify"])
    parser.add_argument("fixture", type=Path)
    parser.add_argument("--restored", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("Fixture verification requires enabled assertions")
    assert version("pylance") == "14.0.3" and pa.__version__ == "20.0.0"
    if args.action == "generate":
        generate(args.fixture)
    else:
        verify(args.fixture, args.restored)
