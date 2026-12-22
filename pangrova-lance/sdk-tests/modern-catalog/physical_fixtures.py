#!/usr/bin/env python3
"""Generate actual legacy-file and modern Blob/stable-row fixtures with pinned official SDKs."""
from __future__ import annotations

import argparse
import hashlib
import json
import shutil
from importlib.metadata import version
from pathlib import Path
import sys

import lance
import pyarrow as pa

from fixture_receipt import receipt


def legacy(root: Path) -> None:
    assert version("pylance") == "0.20.0" and pa.__version__ == "20.0.0"
    schema = pa.schema([
        pa.field("id", pa.int64(), nullable=False),
        pa.field("label", pa.string(), nullable=True),
        pa.field("embedding", pa.list_(pa.field("item", pa.float32(), nullable=True), 3), nullable=True),
    ])
    table = pa.Table.from_arrays([
        pa.array([-(2**63), 7, 2**63 - 1], type=pa.int64()),
        pa.array(["café", None, "last"], type=pa.string()),
        pa.array([[1.0, -2.0, 3.5], None, [0.0, 4.0, -5.0]], type=schema.field("embedding").type),
    ], schema=schema)
    ds = lance.write_dataset(table, root / "legacy-dataset", data_storage_version="2.0")
    fragment = ds.get_fragments()[0]
    data_file = fragment.data_files()[0]
    path = (root / "legacy-dataset" / "data" / data_file.path())
    output = root / "legacy.lance"
    shutil.copyfile(path, output)
    with output.open("rb") as stream:
        stream.seek(-8, 2)
        assert stream.read() == bytes([0, 0, 3, 0]) + b"LANC"
    assert ds.to_table().to_pylist() == table.to_pylist()
    # A distinct genuine old SDK snapshot with one deleted physical row.
    # Keep the original DATA/manifest corpus untouched for both read paths.
    deleted_root = root / "legacy-deleted-dataset"
    deleted = lance.write_dataset(table, deleted_root, data_storage_version="2.0")
    deleted.delete("id = 7")
    deleted = lance.dataset(deleted_root)
    assert deleted.version == 2
    assert deleted.to_table(columns=["id"]).column("id").to_pylist() == [-(2**63), 2**63 - 1]
    print(json.dumps({"sdk": version("pylance"), "file": output.name,
                      **receipt(output)}))


def modern(root: Path) -> None:
    assert version("pylance") == "14.0.3" and pa.__version__ == "20.0.0"
    # Reuse the established official upstream oracle's semantic field and chunked payload reader.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from blob_v2_format_oracle import make_blob_table, selected_payloads
    from lance.blob import Blob

    sparse = root / "external-sparse.bin"
    offset = (5 << 30) + 17
    with sparse.open("wb") as output:
        output.seek(offset)
        output.write(b"sparse-tail")
    values = [None, Blob.empty(), Blob.from_bytes(b"abc"), Blob.from_bytes(bytes(range(128))),
              Blob.from_bytes(bytes(range(256)) * 16), Blob.from_uri(sparse.as_uri(), offset, 11),
              Blob.from_bytes(bytes(reversed(range(128))))]
    common = dict(data_storage_version="2.2", enable_stable_row_ids=True,
                  allow_external_blob_outside_bases=True)
    snapshots: list[dict] = []

    def snapshot(label: str, dataset, relative_root: str, bases: dict[int, str]) -> None:
        files = [{"fragment": frag.fragment_id, "rows": frag.metadata.physical_rows,
                  "files": [{"path": file.path, "base": file.base_id, "fields": file.fields}
                            for file in frag.data_files()]}
                 for frag in dataset.get_fragments()]
        data = dataset.to_table(columns=["key", "payload"], with_row_id=True,
                                with_row_address=True).to_pylist()
        result = selected_payloads(dataset, list(range(len(data))))
        rows = []
        for row, actual in zip(data, result):
            start = 0 if actual is None else min(7, len(actual) // 2)
            sample = b"" if actual is None else actual[start:start + 29]
            rows.append({"sample_start": start, "sample": list(sample), "key": row["key"], "row_id": row["_rowid"], "address": row["_rowaddr"],
                         "descriptor": row["payload"], "size": None if actual is None else len(actual),
                         "sha256": None if actual is None else hashlib.sha256(actual).hexdigest()})
        # Positive object references from the actual accepted fixture fragment
        # metadata and SDK descriptor rows. This is not a directory-list based
        # production inventory, and external sources are deliberately excluded.
        object_refs: set[tuple[int | None, str]] = set()
        file_by_fragment = {frag["fragment"]: frag["files"][0] for frag in files}
        for frag in files:
            assert len(frag["files"]) == 1
            file = frag["files"][0]
            object_refs.add((file["base"], "data/" + file["path"]))
        for row in rows:
            desc = row["descriptor"]
            if desc is None:
                continue
            file = file_by_fragment[row["address"] >> 32]
            kind = desc["kind"]
            if kind in (1, 2):
                # The official format reverses all 32 bits before using a
                # fixed-width binary sidecar name.
                reverse = int(f'{desc["blob_id"]:032b}'[::-1], 2)
                sidecar = Path("data") / Path(file["path"]).stem / f"{reverse:032b}.blob"
                object_refs.add((file["base"], sidecar.as_posix()))
            elif kind in (4, 5):
                base = desc["blob_id"] if kind == 5 else file["base"]
                object_refs.add((base, desc["blob_uri"]))
        objects = []
        for base, path in sorted(object_refs, key=lambda item: (str(item[0]), item[1])):
            base_root = relative_root if base is None else bases[base]
            full = root / base_root / path
            assert full.is_file(), full
            objects.append({"base": base, "path": path, **receipt(full)})
        # V2 manifest naming is the exact version, not latest-version discovery.
        manifest_path = f"_versions/{(2**64 - 1 - dataset.version):020d}.manifest"
        manifest = root / relative_root / manifest_path
        manifest_receipt = {"path": manifest_path, **receipt(manifest)}
        snapshots.append({"label": label, "version": dataset.version, "root": relative_root,
                          "manifest": manifest_receipt,
                          "bases": [{"id": i, "root": p} for i, p in bases.items()],
                          "files": files, "rows": rows, "objects": objects})

    default = lance.write_dataset(make_blob_table(values), root / "default", max_rows_per_file=64, **common)
    snapshot("default", default, "default", {})
    managed = lance.write_dataset(make_blob_table(values, managed=True), root / "managed",
                                  max_rows_per_file=2, **common)
    snapshot("managed-before", managed, "managed", {})
    old_version = managed.version
    # Exercise actual co-resident Blob projection and spilled stable IDs in
    # the very same data file, not independent synthetic schemas.
    managed.update_config({"lance.row_lineage.spill": "true", "lance.row_lineage.inline_max_bytes": "0"})
    managed.optimize.compact_files(target_rows_per_fragment=128, num_threads=1, compaction_mode="reencode")
    compacted = lance.dataset(root / "managed")
    snapshot("managed-after", compacted, "managed", {})
    assert compacted.version > old_version and len(compacted.get_fragments()) < len(snapshots[-2]["files"])
    assert all({-3, -4, -5}.issubset(set(fragment.metadata.files[0].fields))
               and fragment.metadata.to_json()["row_id_meta"] == "Column" for fragment in compacted.get_fragments())
    explicit_base = root / "explicit-base"
    explicit_base.mkdir()
    explicit = lance.write_dataset(
        make_blob_table(values, managed=True), root / "explicit", max_rows_per_file=64,
        initial_bases=[lance.DatasetBasePath(str(explicit_base), name="base", is_dataset_root=True, id=7)],
        target_bases=["base"], **common,
    )
    snapshot("explicit", explicit, "explicit", {7: "explicit-base"})
    (root / "blob-fixtures.json").write_text(json.dumps(snapshots, indent=2) + "\n")
    print(json.dumps({"sdk": version("pylance"), "snapshots": [snapshot["label"] for snapshot in snapshots]}))

    # Keep the existing four-snapshot corpus unchanged. This independent
    # layout puts the Blob before the ordinary key to prove the official raw
    # footer descriptor children do not shift physical column selection.
    blob_first = lance.write_dataset(
        make_blob_table(values, managed=True).select(["payload", "key"]),
        root / "managed-blob-first", max_rows_per_file=2, **common,
    )
    snapshot("managed-blob-first", blob_first, "managed-blob-first", {})
    (root / "blob-first-fixture.json").write_text(json.dumps(snapshots[-1], indent=2) + "\n")

    # Separate from the four historical layout fixtures. One surviving Blob is
    # larger than the metadata budget. Only fixture construction supplies the
    # SDK writer with bytes; both independent readers consume bounded ranges.
    from fixture_snapshot import snapshot_entry
    directory = root / "deleted-peer-large-blob"
    block = bytes(range(256)) * 256
    tail = b"lance-blob-eof"
    big = lance.write_dataset(
        make_blob_table([Blob.from_bytes(b"old"), Blob.from_bytes(block * 1024 + tail)], managed=True),
        directory, max_rows_per_file=2, **common,
    )
    big.delete("key = 0")
    [fragment] = big.get_fragments()
    assert fragment.metadata.physical_rows == 2 and fragment.metadata.deletion_file is not None
    item = snapshot_entry(root, "deleted-peer-large-blob", big, directory, ["key"],
                          expected_deletion=True, include_lineage=False, include_rows=False)
    [row] = big.to_table(columns=["key", "payload"], with_row_id=True, with_row_address=True).to_pylist()
    desc = row["payload"]
    assert row["key"] == 1 and desc["kind"] == 4
    item["objects"].append({"base": None, "path": desc["blob_uri"],
                            **receipt(directory / desc["blob_uri"])})
    digest, total = hashlib.sha256(), 0
    with big.take_blobs("payload", indices=[0], buffer_size=0)[0] as handle:
        while chunk := handle.read(65536):
            assert 0 < len(chunk) <= 65536
            total += len(chunk)
            digest.update(chunk)
        assert total == handle.size() == 64 * 1024 * 1024 + len(tail)
    item.update(row_id=row["_rowid"], address=row["_rowaddr"],
                payload_sha256=digest.hexdigest(), payload_bytes=total)
    (root / "deleted-peer-large-blob.json").write_text(json.dumps(item) + "\n")


def verify_reverse(root: Path) -> None:
    assert version("pylance") == "0.20.0" and pa.__version__ == "20.0.0"
    from lance.file import LanceFileReader
    output = root / "modern-legacy.lance"
    expected = LanceFileReader(str(root / "legacy.lance")).read_all().to_table()
    reader = LanceFileReader(str(output))
    actual = reader.read_all().to_table()
    assert actual.to_pylist() == expected.to_pylist()
    assert actual.schema == expected.schema
    print(json.dumps({"sdk": version("pylance"), "reverse_read": output.name,
                      **receipt(output)}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("legacy", "modern", "verify-reverse"))
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    args.root.mkdir(parents=True, exist_ok=True)
    {"legacy": legacy, "modern": modern, "verify-reverse": verify_reverse}[args.mode](args.root.resolve())
