"""Opt-in exact bounded materialized fixture qualification through Daft.

The trusted fixture module returns (selection, factory, expected Arrow, key).
Keys are independent explicit immutable application identifiers, not invented
Daft ordinals. This accepts a small independent oracle, not a production
driver-wide materialization or a multi-host performance claim.
"""
from __future__ import annotations

import argparse
import importlib
from importlib.metadata import version
from pathlib import Path
import sys

import daft
import pyarrow as pa
from pangrova.integrations import InputSelection, WorkerClientFactory
from pangrova_daft import read_dataset

for _oracle_path in (Path(__file__).resolve().parent,
                     Path(__file__).resolve().parents[2] / "pangrova-client-python" / "tests"):
    if (_oracle_path / "ecosystem_arrow_oracle.py").is_file():
        sys.path.insert(0, str(_oracle_path))
        break
from ecosystem_arrow_oracle import canonical_ipc_digest


def digest(table):
    return canonical_ipc_digest(table)


def run(selection, factory, expected, key, *, partitions=2):
    if version("daft") != "0.7.26":
        raise RuntimeError("Unqualified Daft version")
    if (not isinstance(selection, InputSelection) or selection.mode != "MATERIALIZED"
            or not isinstance(factory, WorkerClientFactory)
            or not isinstance(expected, pa.Table) or expected.column_names != list(selection.projection)
            or expected.num_rows != selection.stop - selection.start
            or not 0 < expected.num_rows <= 1024 or expected.get_total_buffer_size() > 1024 * 1024
            or type(key) is not str or key not in expected.column_names or expected[key].type != pa.int64()
            or expected[key].null_count or len(set(expected[key].to_pylist())) != expected.num_rows):
        raise ValueError("Expected a small exact materialized fixture with unique original INT64 sample IDs")
    if type(partitions) is not int or not 1 <= partitions <= min(32, selection.budget.max_concurrency):
        raise ValueError("Explicit bounded Daft partition count required")
    if selection.budget.max_bytes * partitions > 8 * 1024 * 1024:
        raise ValueError("Bounded fixture task bytes exceed 8 MiB")
    frame = read_dataset(selection, factory, expected.schema, partitions=partitions)
    observed = frame.select(*expected.column_names).to_arrow()
    ordered_expected = expected.sort_by([(key, "ascending")]).combine_chunks()
    if (not observed.schema.equals(expected.schema, check_metadata=True)
            or observed.num_rows != expected.num_rows
            or observed.get_total_buffer_size() > 1024 * 1024):
        raise ValueError("Daft fixture schema, result size or memory bound differs")
    ordered_observed = observed.sort_by([(key, "ascending")]).combine_chunks()
    if not ordered_observed.equals(ordered_expected, check_metadata=True):
        raise ValueError("Daft result differs from independent exact fixture values")
    if digest(ordered_observed) != digest(ordered_expected):
        raise ValueError("Daft exact canonical Arrow oracle digest differs")
    return digest(ordered_observed)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixture", help="Installed trusted module exporting build()")
    parser.add_argument("--runner", choices=("native", "ray"), default="native")
    parser.add_argument("--address", help="Existing approved Ray cluster; omitted starts local runner")
    parser.add_argument("--partitions", type=int, default=2)
    args = parser.parse_args()
    if args.runner == "native":
        if args.address is not None:
            parser.error("--address requires --runner ray")
        daft.set_runner_native()
    else:
        if version("ray") != "2.59.0":
            raise RuntimeError("Pinned Daft 0.7.26 Ray runner qualification uses official Ray 2.59.0")
        daft.set_runner_ray(address=args.address)
    if daft.get_or_infer_runner_type() != args.runner:
        raise RuntimeError("Requested Daft runner is not active")
    selection, factory, expected, key = importlib.import_module(args.fixture).build()
    result = run(selection, factory, expected, key, partitions=args.partitions)
    print(f"Daft {args.runner} exact bounded fixture rows={expected.num_rows} digest={result}")
    # No remote deployment is owned or shut down by this acceptance command.


if __name__ == "__main__":
    main()
