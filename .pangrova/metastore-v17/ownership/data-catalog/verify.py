#!/usr/bin/env python3
"""Verify the scoped data-catalog contract against the frozen S01/S02 evidence.

No database or provider access; rejects omissions, duplicate rows, invented
fields and changed preserved schema facts. Not a target-backend qualification.
"""
import argparse
from collections import Counter
import csv
import hashlib
from pathlib import Path

HERE = Path(__file__).resolve().parent


def read(path):
    with path.open(newline="", encoding="utf-8") as source:
        return list(csv.DictReader(source, delimiter="\t"))


def exact(label, observed, expected):
    actual = Counter(tuple(sorted(row.items())) for row in observed)
    wanted = Counter(tuple(sorted(row.items())) for row in expected)
    if actual != wanted:
        raise ValueError(
            f"{label}: {sum((wanted - actual).values())} missing, "
            f"{sum((actual - wanted).values())} extra or changed facts"
        )


def verify(base):
    rels = {
        row["relation"]: row for row in read(base / "ownership/relation-ownership-draft.tsv")
        if row["original_owner"] == "data-catalog"
    }
    scoped = read(HERE / "relations.tsv")
    keys = [row["relation"] for row in scoped]
    if len(rels) != 23 or len(keys) != len(set(keys)) or set(keys) != set(rels):
        raise ValueError("data-catalog relation roster differs from original 23")
    for relation in scoped:
        source = rels[relation["relation"]]
        for key in ("kind", "columns", "outbound_fk_targets", "migration_mentions"):
            if relation[key] != source["fk_targets" if key == "outbound_fk_targets" else key]:
                raise ValueError(f"relation fact differs: {relation['relation']} {key}")
        for key in ("target_owner", "decision", "atomic_gate"):
            if not relation[key]:
                raise ValueError(f"classification absent: {relation['relation']} {key}")
    original = [
        row for row in read(base / "ownership/field-placement-draft.tsv")
        if row["relation"] in rels
    ]
    mapped = read(HERE / "fields.tsv")
    identity_fields = ("relation", "ordinal", "column", "type", "not_null", "default_expr",
                       "pk_candidate", "fk_candidate")
    if len(original) != 358 or len(mapped) != 358:
        raise ValueError("data-catalog field count differs from original 358")
    exact("field identity", [{k: row[k] for k in identity_fields} for row in mapped],
          [{k: row[k] for k in identity_fields} for row in original])
    for row in mapped:
        for key in ("active_plane", "terminal_plane"):
            if not row[key] or any(part not in {"M", "N", "I", "A", "O"} for part in row[key].split("/")):
                raise ValueError("unknown field plane: " + row[key])
        for key in ("target_owner", "reason", "atomic_gate"):
            if not row[key]:
                raise ValueError("unclassified field: " + row["relation"] + "." + row["column"])
    for name in ("constraints", "indexes", "triggers", "view-references"):
        expected = [
            row for row in read(base / "installed-schema" / (name + ".tsv"))
            if row["schema"] + "." + row["relation"] in rels
            or row.get("referenced_schema", "") + "." + row.get("referenced_relation", "") in rels
        ]
        exact(name, read(HERE / (name + ".tsv")), expected)
    for name, source in (
        ("function-reference-evidence", "db-function-reference-evidence"),
        ("dao-reference-evidence", "dao-sql-reference-evidence"),
        ("dynamic-writer-evidence", "dynamic-sql-writer-evidence"),
    ):
        expected = [
            row for row in read(base / "ownership" / (source + ".tsv"))
            if row["relation"] in rels
        ]
        exact(name, read(HERE / (name + ".tsv")), expected)
    manifest = read(HERE / "manifest.tsv")
    files = sorted(path.name for path in HERE.iterdir() if path.is_file() and path.name != "manifest.tsv")
    names = [row["file"] for row in manifest]
    if sorted(names) != files or len(names) != len(set(names)):
        raise ValueError("scoped evidence manifest file roster differs")
    for row in manifest:
        content = (HERE / row["file"]).read_bytes()
        if len(content) != int(row["bytes"]) or hashlib.sha256(content).hexdigest() != row["sha256"]:
            raise ValueError("scoped evidence hash differs: " + row["file"])
    print(f"PASS: {len(rels)} relations, {len(mapped)} exact classified fields, "
          f"{len(manifest)} evidence files; schema and source-reference parity")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, default=HERE.parents[1])
    verify(parser.parse_args().baseline)
