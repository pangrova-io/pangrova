#!/usr/bin/env python3
"""Pinned official SDK normal stable-row UPDATE and MERGE transaction oracle.

All writes use one isolated local fixture dataset. This is format semantics
and immutable history evidence, not a credential, production publication,
Worker qualification, or substitute for the original Pangrova CAS.
"""
from __future__ import annotations

import argparse
import json
from importlib.metadata import version
from pathlib import Path

import lance
import pyarrow as pa

from fixture_receipt import receipt

CREATED = "_row_created_at_version"
UPDATED = "_row_last_updated_at_version"
MAX_MEMBERS = 128
MAX_BYTES = 16 * 1024 * 1024


def table(values: dict[int, int]) -> pa.Table:
    return pa.table({"id": pa.array(list(values), type=pa.int64()),
                     "value": pa.array(list(values.values()), type=pa.int64())})


def rows(dataset) -> dict[int, dict]:
    actual = dataset.to_table(columns=["id", "value", CREATED, UPDATED],
                              with_row_id=True, with_row_address=True).to_pylist()
    assert actual and len(actual) == len({row["id"] for row in actual})
    assert len(actual) == len({row["_rowid"] for row in actual})
    assert len(actual) == len({row["_rowaddr"] for row in actual})
    return {row["id"]: row for row in actual}


def exact_member(directory: Path, key: str) -> dict:
    relative = Path(key)
    assert not relative.is_absolute() and ".." not in relative.parts and relative.as_posix() == key
    path = directory / relative
    assert path.is_file() and not path.is_symlink(), key
    actual = receipt(path)
    assert 0 < actual["size"] <= MAX_BYTES, key
    return actual


def add_member(directory: Path, members: dict[str, dict], key: str) -> None:
    actual = exact_member(directory, key)
    if key in members:
        assert members[key] == actual, key
    else:
        members[key] = actual
    assert len(members) <= MAX_MEMBERS
    assert sum(member["size"] for member in members.values()) <= MAX_BYTES


def fragment_members(directory: Path, fragments) -> dict[str, dict]:
    # Only authoritative SDK metadata supplies an immutable path. Directory
    # entries used by the local commit handler can include mutable bookkeeping
    # that is not a member of any accepted or prepared snapshot.
    members = {}
    for metadata in fragments:
        assert not metadata.overlays
        for file in metadata.files:
            assert file.base_id is None
            key = (Path("data") / file.path).as_posix()
            add_member(directory, members, key)
            assert file.file_size_bytes is None or members[key]["size"] == file.file_size_bytes, key
        deletion = metadata.to_json()["deletion_file"]
        if deletion is not None and deletion.get("inline") is None:
            assert deletion.get("base_id") is None
            suffix = {"array": "arrow", "bitmap": "bin"}[deletion["file_type"]]
            key = f"_deletions/{metadata.id}-{deletion['read_version']}-{deletion['id']}.{suffix}"
            add_member(directory, members, key)
    return members


def require_unchanged(directory: Path, before: dict[str, dict]) -> None:
    # Reopen actual historical objects at their original immutable paths. A
    # missing or changed referenced member must identify the concrete path.
    changed = {}
    for key, expected in before.items():
        path = directory / key
        actual = exact_member(directory, key) if path.is_file() and not path.is_symlink() else None
        if actual != expected:
            changed[key] = {"expected": expected, "actual": actual}
    assert not changed, json.dumps(changed, sort_keys=True)


def snapshot(directory: Path, dataset) -> dict:
    manifest = f"_versions/{(2**64 - 1 - dataset.version):020d}.manifest"
    assert not dataset.base_paths()
    members = fragment_members(directory, [fragment.metadata for fragment in dataset.get_fragments()])
    add_member(directory, members, manifest)
    transaction = dataset.read_transaction(dataset.version)
    assert transaction is not None and transaction.read_version == dataset.version - 1
    # SDK versions may embed the original transaction in the immutable manifest.
    # When a separately stored canonical transaction exists, retain its exact bytes too.
    txn_path = f"_transactions/{transaction.read_version}-{transaction.uuid}.txn"
    if (directory / txn_path).exists():
        add_member(directory, members, txn_path)
    return {"version": dataset.version, "manifest": {"path": manifest, **members[manifest]},
            "transaction_uuid": str(transaction.uuid), "operation": type(transaction.operation).__name__,
            "rows": rows(dataset), "objects": members}


def require_history(directory: Path, old: dict) -> None:
    historical = lance.dataset(directory, version=old["version"])
    actual = snapshot(directory, historical)
    assert actual["rows"] == old["rows"] and actual["transaction_uuid"] == old["transaction_uuid"]
    require_unchanged(directory, old["objects"])
    assert actual["objects"] == old["objects"], json.dumps({
        "old": old["objects"], "reopened": actual["objects"]}, sort_keys=True)


def require_stable_updates(before: dict, after: dict, changes: dict[int, int],
                           inserts: dict[int, int]) -> None:
    original, actual = before["rows"], after["rows"]
    assert set(actual) == set(original) | set(inserts)
    assert not set(inserts) & set(original)
    for key, old in original.items():
        row = actual[key]
        assert row["_rowid"] == old["_rowid"] and row[CREATED] == old[CREATED]
        if key in changes:
            assert row["value"] == changes[key] and row[UPDATED] == after["version"]
        else:
            assert row["value"] == old["value"] and row[UPDATED] == old[UPDATED]
    old_ids = {row["_rowid"] for row in original.values()}
    for key, value in inserts.items():
        row = actual[key]
        assert row["_rowid"] not in old_ids and row["value"] == value
        assert row[CREATED] == row[UPDATED] == after["version"]


def generate(root: Path) -> None:
    assert version("pylance") == "15.0.0" and pa.__version__ == "20.0.0"
    directory = root / "stable-rows"
    assert not directory.exists()
    dataset = lance.write_dataset(table({i: i * 10 for i in range(12)}), directory,
                                  data_storage_version="2.0", enable_stable_row_ids=True,
                                  max_rows_per_file=4)
    dataset = lance.write_dataset(table({i: i * 10 for i in range(12, 16)}), directory,
                                  mode="append", max_rows_per_file=4)
    base = snapshot(directory, dataset)
    assert len(base["rows"]) == 16

    # The SDK UPDATE public API commits directly, so invoke it only in this
    # isolated fixture. The production retained-source owner must not do so.
    changes = {2: 1020, 9: 1090}
    result = dataset.update({"value": "value + 1000"}, where="id = 2 OR id = 9",
                            conflict_retries=0)
    assert result["num_rows_updated"] == len(changes)
    dataset = lance.dataset(directory)
    updated = snapshot(directory, dataset)
    assert updated["version"] == base["version"] + 1
    require_stable_updates(base, updated, changes, {})
    require_history(directory, base)

    # The SDK MERGE API also exposes an actual uncommitted transaction.
    # Verify the base still opens unchanged after generation, then commit
    # only into the same isolated fixture using the original read version.
    replacements = {2: 2020, 12: 2120}
    inserts = {20: 2200, 21: 2210}
    transaction, stats = (dataset.merge_insert("id").when_matched_update_all()
                          .when_not_matched_insert_all().execute_uncommitted(table(replacements | inserts)))
    assert transaction.read_version == updated["version"]
    assert stats["num_updated_rows"] == len(replacements)
    assert stats["num_inserted_rows"] == len(inserts) and stats["num_deleted_rows"] == 0
    still_current = lance.dataset(directory)
    assert still_current.version == updated["version"] and rows(still_current) == updated["rows"]
    assert isinstance(transaction.operation, lance.LanceOperation.Update)
    prepared_objects = fragment_members(directory,
        [*transaction.operation.new_fragments, *transaction.operation.updated_fragments])
    require_unchanged(directory, updated["objects"])
    assert any(key.startswith("data/") for key in prepared_objects.keys() - updated["objects"].keys())
    dataset = lance.LanceDataset.commit(directory, transaction, max_retries=0)
    merged = snapshot(directory, dataset)
    assert merged["version"] == updated["version"] + 1
    assert merged["transaction_uuid"] == str(transaction.uuid)
    require_stable_updates(updated, merged, replacements, inserts)
    require_history(directory, updated)
    require_history(directory, base)
    require_unchanged(directory, prepared_objects)
    assert all(merged["objects"].get(key) == value for key, value in prepared_objects.items()), (
        "Official committed manifest does not retain the prepared physical dependencies")

    evidence = {"sdk": version("pylance"), "update": result, "merge": stats,
                "uncommitted_created_objects": {key: prepared_objects[key]
                    for key in sorted(prepared_objects.keys() - updated["objects"].keys())},
                "snapshots": [base, updated, merged]}
    (root / "stable-row-mutations.json").write_text(json.dumps(evidence, indent=2) + "\n")
    print(json.dumps(evidence))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    args.root.mkdir(parents=True, exist_ok=True)
    generate(args.root.resolve())
