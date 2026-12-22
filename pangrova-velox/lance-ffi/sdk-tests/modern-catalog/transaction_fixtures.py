#!/usr/bin/env python3
"""Actual ordinary SDK transaction sidecars for the stable-cohort wire oracle."""
from __future__ import annotations

import argparse
import hashlib
import json
from importlib.metadata import version
from pathlib import Path

import lance
import pyarrow as pa


def generate(root: Path, expected_sdk: str) -> None:
    assert version("pylance") == expected_sdk
    assert pa.__version__ == "20.0.0"
    root.mkdir(parents=True, exist_ok=True)
    path = root / "ordinary"
    assert not path.exists(), "Use a new isolated fixture root"
    first = pa.table({"key": pa.array([1, 2, 3], type=pa.int64())})
    second = pa.table({"key": pa.array([4, 5], type=pa.int64())})
    created = lance.write_dataset(first, path, data_storage_version="2.0")
    assert created.version == 1 and created.to_table().to_pylist() == first.to_pylist()
    appended = lance.write_dataset(second, path, mode="append")
    assert appended.version == 2
    assert appended.to_table().to_pylist() == first.to_pylist() + second.to_pylist()
    files = sorted((path / "_transactions").glob("*.txn"))
    assert len(files) == 2
    entries = []
    for read_version, operation, rows in ((0, "overwrite", 3), (1, "append", 2)):
        matches = [file for file in files if file.name.startswith(f"{read_version}-")]
        assert len(matches) == 1
        data = matches[0].read_bytes()
        assert 0 < len(data) <= 1024 * 1024
        entries.append({"file": str(matches[0].relative_to(root)), "size": len(data),
                        "sha256": hashlib.sha256(data).hexdigest(), "read_version": read_version,
                        "operation": operation, "rows": rows})
    (root / "transactions.json").write_text(json.dumps({"sdk": expected_sdk, "entries": entries},
                                                       indent=2) + "\n")
    print(json.dumps({"sdk": expected_sdk, "entries": entries}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("sdk", choices=("0.20.0", "14.0.3"))
    parser.add_argument("root", type=Path)
    arguments = parser.parse_args()
    generate(arguments.root.resolve(), arguments.sdk)
