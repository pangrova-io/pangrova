#!/usr/bin/env python3
"""Actual pinned Lance vector and BM25 history on one bounded stable-row dataset.

This local SDK oracle qualifies format semantics, not Pangrova's original
catalog, Worker, provider receipt authority, or any public retrieval gate.
"""
from __future__ import annotations

import argparse
import json
import math
import shutil
from importlib.metadata import version
from pathlib import Path
from uuid import UUID

import lance
import pyarrow as pa

from fixture_receipt import receipt
from fixture_snapshot import snapshot_entry

ROWS = 512
COLUMNS = ["id", "embedding", "body"]
VECTOR_INDEX = "embedding_ivf_flat"
TEXT_INDEX = "body_inverted"
QUERY = [800.25, 0.0, 0.0, 0.0]
TOP_K = 4
TERM = "orchid"


def source_table(start: int, count: int) -> pa.Table:
    ids = range(start, start + count)
    tokens = {255: "garden orchid", 400: "orchid orchid garden", 511: "orchid maple"}
    return pa.table({
        "id": pa.array(ids, type=pa.int64()),
        "embedding": pa.array([[2.0 * i, 0.0, 0.0, 0.0] for i in ids],
                              type=pa.list_(pa.float32(), 4)),
        "body": pa.array([tokens.get(i, "garden maple") for i in ids], type=pa.string()),
    })


def original_rows(dataset) -> dict:
    rows = dataset.scanner(columns=COLUMNS, with_row_id=True, with_row_address=True,
                           batch_size=64).to_table().to_pylist()
    assert len(rows) == len({row["_rowid"] for row in rows}) == len({row["id"] for row in rows})
    return {row["id"]: row for row in rows}


def index_evidence(dataset, directory: Path, name: str, *, complete: bool) -> dict:
    selected = [entry for entry in dataset.describe_indices() if entry.name == name]
    assert len(selected) == 1
    entry = selected[0]
    assert len(entry.segments) == 1 and len(entry.fields) == 1
    segment = entry.segments[0]
    segment_id = str(UUID(segment.uuid))
    assert segment.base_id is None and not segment.covering_fields
    fragments = {fragment.fragment_id for fragment in dataset.get_fragments()}
    actual_coverage = set(segment.fragment_ids)
    if complete:
        assert actual_coverage == fragments
    else:
        assert actual_coverage < fragments
    assert entry.num_rows_indexed == ROWS

    # Python 15's description exposes exact segment identity and aggregate
    # size, not its per-file manifest inventory. Independently hash files in
    # this bounded test-owned local segment and require the declared total.
    # This is fixture-only evidence, not the production equivalent of exact
    # catalog member receipts or provider immutable versions.
    segment_root = directory / "_indices" / segment_id
    assert segment_root.is_dir()
    members = {}
    for path in sorted(segment_root.rglob("*")):
        if path.is_dir():
            continue
        assert path.is_file() and not path.is_symlink() and len(members) < 256
        key = path.relative_to(directory).as_posix()
        actual = receipt(path)
        assert actual["size"] > 0
        members[key] = actual
    assert members and sum(member["size"] for member in members.values()) == segment.size_bytes
    return {"name": name, "segment": segment_id, "field_id": entry.fields[0],
            "column": entry.field_names[0], "kind": entry.index_type,
            "fragments": sorted(actual_coverage), "members": members}


def vector_search(dataset, *, segment: str | None = None):
    scanner = dataset.scanner(
        columns=["id", "embedding", "_distance"], disable_scoring_autoprojection=True,
        nearest={"column": "embedding", "q": QUERY, "k": TOP_K,
                 "metric": "l2", "nprobes": 1, "use_index": segment is not None},
        index_segments=None if segment is None else [segment],
        fragments=dataset.get_fragments(), with_row_id=True,
        with_row_address=True, batch_size=64)
    table = scanner.to_table()
    assert table.column_names == ["id", "embedding", "_distance", "_rowid", "_rowaddr"]
    return table.to_pylist(), scanner.explain_plan()


def text_search(dataset):
    scanner = dataset.scanner(
        columns=["id", "body", "_score"], disable_scoring_autoprojection=True,
        full_text_query=TERM, limit=ROWS,
        with_row_id=True, with_row_address=True, batch_size=64)
    table = scanner.to_table()
    assert table.column_names == ["id", "body", "_score", "_rowid", "_rowaddr"]
    return table.to_pylist(), scanner.explain_plan()


def require_vector(rows: list, originals: dict) -> None:
    expected = sorted(originals.values(), key=lambda row: sum(
        (a - b) ** 2 for a, b in zip(row["embedding"], QUERY)))[:TOP_K]
    assert [row["id"] for row in rows] == [row["id"] for row in expected]
    for row, prior in zip(rows, expected):
        squared_distance = sum((a - b) ** 2 for a, b in zip(prior["embedding"], QUERY))
        assert math.isclose(row["_distance"], squared_distance, rel_tol=1e-6, abs_tol=1e-6)
        assert row["embedding"] == prior["embedding"]
        assert row["_rowid"] == prior["_rowid"] and row["_rowaddr"] == prior["_rowaddr"]


def require_text(rows: list, originals: dict) -> None:
    # Independent exact membership oracle for this deliberately ordinary
    # ASCII single-token query; no approximation or fuzzy matching expected.
    expected = {row["id"] for row in originals.values() if TERM in row["body"].split()}
    assert len(rows) == len(expected) and {row["id"] for row in rows} == expected
    scores = [row["_score"] for row in rows]
    assert all(math.isfinite(score) and score > 0.0 for score in scores)
    assert scores == sorted(scores, reverse=True)
    for row in rows:
        prior = originals[row["id"]]
        assert row["body"] == prior["body"]
        assert row["_rowid"] == prior["_rowid"] and row["_rowaddr"] == prior["_rowaddr"]


def generate(root: Path) -> dict:
    directory = root / "dataset"
    base = lance.write_dataset(source_table(0, ROWS), directory, data_storage_version="2.2",
                               enable_stable_row_ids=True, max_rows_per_file=256,
                               max_rows_per_group=64)
    assert len(base.get_fragments()) == 2
    original = original_rows(base)
    assert len(original) == ROWS
    assert any(row["_rowid"] != row["_rowaddr"] for row in original.values())
    before = snapshot_entry(root, "before-indices", base, directory, COLUMNS,
                            include_rows=False, include_lineage=False)
    assert not base.describe_indices()
    flat, flat_plan = vector_search(base)
    require_vector(flat, original)

    base.create_index("embedding", index_type="IVF_FLAT", name=VECTOR_INDEX,
                      metric="l2", num_partitions=1, replace=False)
    vector = lance.dataset(directory)
    vector_version = vector.version
    vector_snapshot = snapshot_entry(root, "vector", vector, directory, COLUMNS,
                                     include_rows=False, include_lineage=False)
    vector_evidence = index_evidence(vector, directory, VECTOR_INDEX, complete=True)
    hits, vector_plan = vector_search(vector, segment=vector_evidence["segment"])
    require_vector(hits, original)
    assert original_rows(vector) == original and vector_snapshot["objects"] == before["objects"]

    vector.create_scalar_index("body", "INVERTED", name=TEXT_INDEX, replace=False)
    both = lance.dataset(directory)
    both_version = both.version
    both_snapshot = snapshot_entry(root, "vector-and-text", both, directory, COLUMNS,
                                   include_rows=False, include_lineage=False)
    text_evidence = index_evidence(both, directory, TEXT_INDEX, complete=True)
    assert text_evidence["column"] == "body" and vector_evidence["column"] == "embedding"
    assert text_evidence["field_id"] != vector_evidence["field_id"]
    assert text_evidence["segment"] != vector_evidence["segment"]
    assert index_evidence(both, directory, VECTOR_INDEX, complete=True) == vector_evidence
    text, text_plan = text_search(both)
    require_text(text, original)
    both_hits, both_vector_plan = vector_search(both, segment=vector_evidence["segment"])
    require_vector(both_hits, original)
    assert original_rows(both) == original and both_snapshot["objects"] == before["objects"]

    # Isolate one SDK COMPACT from the separate append/history oracle.
    compact_dir = root / "compacted"
    shutil.copytree(directory, compact_dir)
    lance.dataset(compact_dir).optimize.compact_files(
        target_rows_per_fragment=ROWS, num_threads=1, compaction_mode="reencode",
        defer_index_remap=False,
    )
    compacted = lance.dataset(compact_dir)
    # The SDK first reserves fragment IDs; only the following Rewrite changes data coverage.
    reserved = lance.dataset(compact_dir, version=both_version + 1)
    assert compacted.version == reserved.version + 1
    assert original_rows(reserved) == original
    for name, prior in ((VECTOR_INDEX, vector_evidence), (TEXT_INDEX, text_evidence)):
        assert index_evidence(reserved, compact_dir, name, complete=True) == prior
    rewrite = compacted.read_transaction(compacted.version)
    assert rewrite.read_version == both_version
    assert isinstance(rewrite.operation, lance.LanceOperation.Rewrite)
    assert len(rewrite.operation.groups) == 1 and not rewrite.operation.rewritten_indices
    group = rewrite.operation.groups[0]
    assert {fragment.id for fragment in group.old_fragments} == {
        fragment.fragment_id for fragment in both.get_fragments()}
    assert {fragment.id for fragment in group.new_fragments} == {
        fragment.fragment_id for fragment in compacted.get_fragments()}
    assert len(compacted.get_fragments()) == 1
    compact_rows = original_rows(compacted)
    assert compact_rows.keys() == original.keys()
    assert any(compact_rows[key]["_rowaddr"] != old["_rowaddr"] for key, old in original.items())
    for key, row in compact_rows.items():
        assert {k: v for k, v in row.items() if k != "_rowaddr"} == {
            k: v for k, v in original[key].items() if k != "_rowaddr"}
    compact_snapshot = snapshot_entry(root, "compacted-vector-and-text", compacted,
                                      compact_dir, COLUMNS, include_rows=False, include_lineage=False)
    for name, prior in ((VECTOR_INDEX, vector_evidence), (TEXT_INDEX, text_evidence)):
        retained = index_evidence(compacted, compact_dir, name, complete=True)
        assert retained["fragments"] != prior["fragments"]
        assert {k: v for k, v in retained.items() if k != "fragments"} == {
            k: v for k, v in prior.items() if k != "fragments"}
        compact_snapshot["objects"].extend(
            {"base": None, "path": path, **member} for path, member in retained["members"].items())
    require_vector(vector_search(compacted, segment=vector_evidence["segment"])[0], compact_rows)
    require_text(text_search(compacted)[0], compact_rows)

    # An ordinary APPEND must not rewrite index coverage or the already
    # published immutable snapshots. This is why a qualified full-coverage
    # owner cannot blindly reuse the old segment on a newly appended version.
    appended = lance.write_dataset(source_table(ROWS, 4), directory, mode="append")
    assert len(original_rows(appended)) == ROWS + 4
    assert appended.version > both_version > vector_version > before["version"]
    for name, prior in ((VECTOR_INDEX, vector_evidence), (TEXT_INDEX, text_evidence)):
        assert index_evidence(appended, directory, name, complete=False) == prior

    old_base = lance.dataset(directory, version=before["version"])
    old_vector = lance.dataset(directory, version=vector_version)
    old_both = lance.dataset(directory, version=both_version)
    assert not old_base.describe_indices()
    for old, frozen in ((old_base, before), (old_vector, vector_snapshot), (old_both, both_snapshot)):
        assert original_rows(old) == original
        assert receipt(directory / frozen["manifest"]["path"]) == {
            key: frozen["manifest"][key] for key in ("size", "sha256")}
    assert index_evidence(old_vector, directory, VECTOR_INDEX, complete=True) == vector_evidence
    assert index_evidence(old_both, directory, VECTOR_INDEX, complete=True) == vector_evidence
    assert index_evidence(old_both, directory, TEXT_INDEX, complete=True) == text_evidence
    require_vector(vector_search(old_vector, segment=vector_evidence["segment"])[0], original)
    require_vector(vector_search(old_both, segment=vector_evidence["segment"])[0], original)
    reopened_text, reopened_plan = text_search(old_both)
    require_text(reopened_text, original)
    assert {row["id"]: row["_score"] for row in reopened_text} == {
        row["id"]: row["_score"] for row in text}

    result = {
        "sdk": version("pylance"), "rows": ROWS, "appended_rows": 4,
        "versions": [before["version"], vector_version, both_version, appended.version],
        "vector": vector_evidence, "full_text": text_evidence,
        "read_snapshots": [vector_snapshot, both_snapshot],
        "compacted_snapshot": compact_snapshot,
        "vector_hits": [{"id": row["id"], "score": row["_distance"]} for row in hits],
        "full_text_hits": [{"id": row["id"], "score": row["_score"]} for row in text],
        "vector_row_ids": [row["_rowid"] for row in hits],
        "full_text_row_ids": [row["_rowid"] for row in text],
        "plans": [flat_plan, vector_plan, text_plan, both_vector_plan, reopened_plan],
    }
    (root / "official-search-source.json").write_text(json.dumps(before, indent=2) + "\n")
    (root / "official-search-evidence.json").write_text(json.dumps(result, indent=2) + "\n")
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    assert version("pylance") == "15.0.0" and pa.__version__ == "20.0.0"
    args.root.mkdir(parents=True, exist_ok=False)
    result = generate(args.root.resolve())
    print(json.dumps(result))
