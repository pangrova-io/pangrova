"""Cross-check F29's CREATE/APPEND/OVERWRITE scalar values with the pinned public Lance 15 SDK."""
import argparse
import hashlib
import tempfile
from importlib.metadata import version
from pathlib import Path

import lance
import pyarrow as pa


def require(condition, message):
    if not condition:
        raise ValueError(message)


def readback(root, selected, expected, schema):
    dataset = lance.dataset(root, version=selected)
    require(dataset.version == selected, "wrong explicit version")
    require(dataset.schema.equals(schema, check_metadata=True), "changed native schema")
    table = dataset.to_table(columns=["id"])
    require(dataset.count_rows() == len(expected) and table.column("id").to_pylist() == expected,
            "different ids or incomplete original snapshot")
    members = {}
    for fragment in dataset.get_fragments():
        for data in fragment.data_files():
            path = root / "data" / data.path
            require(data.path not in members, "duplicate data member")
            members[data.path] = hashlib.sha256(path.read_bytes()).digest()
    manifest = root / "_versions" / f"{(1 << 64) - 1 - selected}.manifest"
    return table, members, hashlib.sha256(manifest.read_bytes()).digest()


def verify(output):
    require((version("pylance"), pa.__version__) == ("15.0.0", "20.0.0"), "wrong Lance/Arrow releases")
    output.mkdir(exist_ok=False)
    schema = pa.schema([pa.field("id", pa.int64(), nullable=False)])
    states = ([11, 12], [11, 12, 13], [99])
    with tempfile.TemporaryDirectory() as scratch:
        root = Path(scratch) / "original.lance"
        originals = []
        for selected, mode, values in [(1, "create", [11, 12]), (2, "append", [13]), (3, "overwrite", [99])]:
            incoming = pa.Table.from_arrays([pa.array(values, type=pa.int64())], schema=schema)
            options = {"enable_v2_manifest_paths": True} if selected == 1 else {}
            written = lance.write_dataset(incoming, root, mode=mode, **options)
            require(written.version == selected, "wrong SDK commit version")
            _, members, manifest = readback(root, selected, states[selected - 1], schema)
            originals.append((members, manifest))
        first, appended, replaced = (item[0] for item in originals)
        require(bool(first) and first.items() < appended.items(), "append lost/changed an original data member")
        require(bool(replaced) and set(replaced).isdisjoint(appended), "overwrite reused a visible data member")
        require(len({item[1] for item in originals}) == 3, "three original manifests required")
        for selected in (1, 2, 3, 1):
            table, members, manifest = readback(root, selected, states[selected - 1], schema)
            require((members, manifest) == originals[selected - 1], "historical bytes changed after publication")
            with pa.OSFile(str(output / f"v{selected}.arrow"), "wb") as sink:
                with pa.ipc.new_stream(sink, table.schema) as writer:
                    writer.write_table(table, max_chunksize=1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new directory for three independently reopened Arrow streams")
    verify(parser.parse_args().output)
