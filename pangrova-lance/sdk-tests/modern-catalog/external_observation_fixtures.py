"""Produce and independently verify the scalar external-registration receipt fixture with PyLance 14."""
import argparse
import base64
import json
import tempfile
from importlib.metadata import version
from pathlib import Path

import lance
import pyarrow as pa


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


def verify(fixture, restored):
    contents = json.loads(fixture.read_text())
    assert contents["pylance"] == version("pylance") and contents["pyarrow"] == pa.__version__
    for selected in (1, 2):
        snapshot = contents["snapshots"][str(selected)]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "original.lance"
            for path in snapshot["paths"]:
                destination = root / path
                destination.parent.mkdir(parents=True, exist_ok=True)
                destination.write_bytes(base64.b64decode(contents["files"][path], validate=True))
            assert read_rows(root, selected) == snapshot["rows"]
        if restored is not None:
            assert read_rows(restored / str(selected), selected) == snapshot["rows"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["generate", "verify"])
    parser.add_argument("fixture", type=Path)
    parser.add_argument("--restored", type=Path)
    args = parser.parse_args()
    assert version("pylance") == "14.0.3" and pa.__version__ == "20.0.0"
    if args.action == "generate":
        generate(args.fixture)
    else:
        verify(args.fixture, args.restored)
