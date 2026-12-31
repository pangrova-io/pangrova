"""Cross-check F29's CREATE/APPEND/OVERWRITE scalar values with the pinned public Lance 15 SDK."""
import argparse
import hashlib
import multiprocessing
import tempfile
from collections import Counter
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


def check_restored(root, selected, manifest_sha256, id_type, expected):
    """Inspect a completed ExactLanceSdkOriginals local restore; never open a provider or select latest."""
    require((version("pylance"), pa.__version__) == ("15.0.0", "20.0.0"), "wrong Lance/Arrow releases")
    require(0 < selected < (1 << 63), "explicit positive version required")
    require(len(manifest_sha256) == 64 and all(c in "0123456789abcdef" for c in manifest_sha256),
            "expected the recorded SHA-256 of this manifest")
    root = root.resolve(strict=True)
    require(root.is_dir(), "original local restore directory required")
    relative = f"_versions/{(1 << 64) - 1 - selected:020d}.manifest"
    # Reopen only the one manifest/data view exported by the original fixture.
    files = {p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()}
    require(relative in files and all(p == relative or p.startswith("data/") for p in files),
            "unexpected or missing object in selected restore")
    require(hashlib.sha256((root / relative).read_bytes()).hexdigest() == manifest_sha256,
            "restored manifest differs from the published receipt")
    dataset = lance.dataset(root, version=selected)
    require(dataset.version == selected, "wrong explicit SDK version")
    require(dataset.schema.field("id").type == {"int32": pa.int32(), "int64": pa.int64()}[id_type],
            "wrong id type for this SQL projection")
    originals = ["data/" + member.path for frag in dataset.get_fragments() for member in frag.data_files()]
    require(len(originals) == len(set(originals)) and set(originals) == files - {relative},
            "restored data membership differs from the original SDK")
    actual = dataset.to_table(columns=["id"]).column("id").to_pylist()
    require(dataset.count_rows() == len(expected) and Counter(actual) == Counter(expected),
            "unexpected id values, multiplicities or row count")


def nested_fixture():
    # The pinned SDK retains this nullable Float32 item declaration. Required
    # items are not covered by this case.
    vector = pa.list_(pa.field("item", pa.float32(), nullable=True), 3)
    schema = pa.schema([
        pa.field("id", pa.int64(), nullable=False),
        pa.field("payload", pa.struct([
            pa.field("embedding", vector, nullable=False),
            pa.field("history", pa.list_(pa.field("item", vector, nullable=False)), nullable=False),
        ]), nullable=False),
    ])
    rows = [
        {"id": 7, "payload": {"embedding": [0.5, -2.25, 4.0],
                               "history": [[8.0, 0.0, -1.5], [2.25, 3.5, 4.0]]}},
        {"id": 3, "payload": {"embedding": [2.0, 3.0, 5.0], "history": []}},
        {"id": 7, "payload": {"embedding": [1.5, 0.0, -3.0], "history": [[4.0, 5.0, 6.0]]}},
    ]
    return schema, rows


def read_nested_history(root):
    schema, rows = nested_fixture()
    for selected in (1, 2, 1):
        dataset = lance.dataset(root, version=selected)
        expected = rows[:2] if selected == 1 else rows
        require(dataset.version == selected and dataset.schema.equals(schema, check_metadata=True),
                f"changed nested original schema in version {selected}")
        table = dataset.to_table()
        require(table.schema.equals(schema, check_metadata=True), "changed nested Arrow read schema")
        require(dataset.count_rows() == len(expected) and table.to_pylist() == expected,
                f"changed nested values or row order in version {selected}")


def verify_nested_history(root):
    schema, rows = nested_fixture()
    first = lance.write_dataset(pa.Table.from_pylist(rows[:2], schema=schema), root,
                                mode="create", data_storage_version="2.2",
                                max_rows_per_file=1, enable_v2_manifest_paths=True)
    appended = lance.write_dataset(pa.Table.from_pylist(rows[2:], schema=schema), root,
                                    mode="append", max_rows_per_file=1)
    require(first.version == 1 and appended.version == 2, "wrong nested SDK commit versions")
    # A spawned reader cannot accidentally reuse a writer dataset handle or its schema.
    child = multiprocessing.get_context("spawn").Process(target=read_nested_history, args=(root,))
    child.start()
    try:
        child.join(60)
        require(not child.is_alive() and child.exitcode == 0, "nested original SDK reopening failed")
    finally:
        if child.is_alive():
            child.terminate()
            child.join()
        child.close()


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
        verify_nested_history(Path(scratch) / "nested.lance")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", nargs="?", type=Path, help="new directory for the generated fixture's Arrow streams")
    parser.add_argument("--restored", type=Path, help="a local exact snapshot from the original S3 process fixture")
    parser.add_argument("--version", type=int)
    parser.add_argument("--manifest-sha256")
    parser.add_argument("--id-type", choices=["int32", "int64"])
    parser.add_argument("--ids", nargs="*", type=int, help="expected SQL id values, with multiplicity; empty is explicit")
    args = parser.parse_args()
    if args.restored is not None:
        if args.output is not None or any(x is None for x in (args.version, args.manifest_sha256, args.id_type, args.ids)):
            parser.error("--restored requires --version, --manifest-sha256, --id-type and --ids; omit output")
        check_restored(args.restored, args.version, args.manifest_sha256, args.id_type, args.ids)
    else:
        if args.output is None or any(x is not None for x in (args.version, args.manifest_sha256, args.id_type, args.ids)):
            parser.error("supply either an output directory or a fully specified restored snapshot")
        verify(args.output)
