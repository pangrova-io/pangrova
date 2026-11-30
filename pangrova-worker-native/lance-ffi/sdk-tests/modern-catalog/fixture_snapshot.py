"""Exact data/deletion/manifest receipts and SDK row oracle for local real fixtures."""
from pathlib import Path
from fixture_receipt import receipt


def snapshot_entry(root: Path, label: str, dataset, directory: Path, columns: list[str], *, expected_deletion: bool = False) -> dict:
    base_paths = dataset.base_paths()
    bases = [{"id": base_id, "root": Path(base.path).resolve().relative_to(root).as_posix(),
              "is_dataset_root": base.is_dataset_root} for base_id, base in sorted(base_paths.items())]
    roots = {None: (directory, True), **{base["id"]: (root / base["root"], base["is_dataset_root"]) for base in bases}}
    fragments = []
    objects: dict[tuple[int | None, str], dict] = {}
    for fragment in dataset.get_fragments():
        metadata = fragment.metadata
        raw = metadata.to_json()
        files = []
        for file in metadata.files:
            base_root, dataset_root = roots[file.base_id]
            key = (Path("data") / file.path if dataset_root else Path(file.path)).as_posix()
            actual = base_root / key
            exact = receipt(actual)
            assert file.file_size_bytes is None or file.file_size_bytes == exact["size"]
            files.append({"path": file.path, "base": file.base_id, "fields": file.fields,
                          "column_indices": file.column_indices, "major": file.file_major_version,
                          "minor": file.file_minor_version, **exact})
            objects[(file.base_id, key)] = {"base": file.base_id, "path": key, **exact}
        deletion = raw["deletion_file"]
        if deletion is not None:
            base_id = deletion.get("base_id")
            base_root, dataset_root = roots[base_id]
            assert dataset_root
            suffix = {"array": "arrow", "bitmap": "bin"}[deletion["file_type"]]
            key = f"_deletions/{fragment.fragment_id}-{deletion['read_version']}-{deletion['id']}.{suffix}"
            exact = receipt(base_root / key)
            deletion = {**deletion, "base": base_id, "path": key, **exact}
            objects[(base_id, key)] = {"base": base_id, "path": key, **exact}
        placement = [raw["row_id_meta"] == "Column",
                     raw["created_at_version_meta"] == {"column": {}},
                     raw["last_updated_at_version_meta"] == {"column": {}}]
        fragments.append({"id": fragment.fragment_id, "rows": metadata.physical_rows,
                          "deleted": metadata.deletion_file is not None, "deletion": deletion,
                          "overlays": bool(metadata.overlays), "spilled": placement, "files": files})
    assert any(fragment["deleted"] for fragment in fragments) == expected_deletion
    rows = dataset.to_table(columns=columns + ["_row_created_at_version", "_row_last_updated_at_version"],
                            with_row_id=True, with_row_address=True).to_pylist()
    manifest_key = f"_versions/{(2**64 - 1 - dataset.version):020d}.manifest"
    manifest = {"path": manifest_key, **receipt(directory / manifest_key)}
    entry = {"label": label, "root": directory.relative_to(root).as_posix(), "version": dataset.version,
             "manifest": manifest, "bases": bases, "fragments": fragments, "rows": rows,
             "objects": list(objects.values()), "has_deletion": expected_deletion}
    return entry
