"""Opt-in pinned Ray/SDK qualification with an actual externally supplied fixture.

A trusted fixture module's build() returns (RayReadPlan, expected Arrow Table).
The selection must reference an already published small authorized materialized
Dataset and expected must come from the independent fixture source, NOT a query
made by this adapter. Worker-local factory module must be installed on every Ray
node and obtain credentials locally. This script does not start any services,
write an object or publish a Dataset. It reads at most the fixture's fixed bound.
"""
from __future__ import annotations

import argparse
import importlib

import pyarrow as pa
import ray
import ray.data

from pangrova_ray import ORDINAL, RayReadPlan, datasource, read_dataset


def run(plan: RayReadPlan, expected: pa.Table):
    if (not isinstance(plan, RayReadPlan) or plan.selection.mode != "MATERIALIZED"
            or not isinstance(expected, pa.Table) or expected.num_rows > 1024
            or expected.num_rows != plan.selection.stop - plan.selection.start
            or not expected.schema.equals(plan.output_schema, check_metadata=True)):
        raise ValueError("Provide a bounded independent original materialized fixture")
    src = datasource(plan)
    a = src.get_read_tasks(1)
    b = src.get_read_tasks(73)
    assert len(a) == len(b) == len(plan.shards)
    assert [task.metadata.num_rows for task in a] == [task.metadata.num_rows for task in b]
    assert all(task.metadata.size_bytes is None for task in a + b)
    assert all(task.schema.equals(plan.output_schema, check_metadata=True) for task in a + b)
    limited = src.get_read_tasks(2, per_task_row_limit=1)
    assert all(task.per_task_row_limit == 1 and task.metadata.num_rows == 1 for task in limited)

    def read_once():
        blocks = []
        rows = 0
        size = 0
        for block in read_dataset(plan, concurrency=min(2, plan.selection.budget.max_concurrency)).iter_batches(
                batch_size=None, batch_format="pyarrow"):
            assert block.schema.equals(plan.output_schema, check_metadata=True)
            rows += block.num_rows
            size += block.get_total_buffer_size()
            assert rows <= expected.num_rows
            assert size <= 16 * 1024 * 1024
            blocks.append(block)
        actual = pa.concat_tables(blocks) if blocks else pa.Table.from_batches([], schema=plan.output_schema)
        actual = actual.sort_by([(ORDINAL, "ascending")]).combine_chunks()
        assert actual.equals(expected.sort_by([(ORDINAL, "ascending")]).combine_chunks(),
                             check_metadata=True)
        return rows

    # A separate Ray read reconstructs original logical task identities; this
    # verifies deterministic read replay, NOT duplicate-free external commits.
    assert read_once() == read_once() == expected.num_rows
    print(f"Ray {ray.__version__}: exact source, {len(plan.shards)} logical shards, "
          f"{expected.num_rows} ordered rows, two independent reads; not production/Train qualification")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("fixture", help="trusted, installed fixture module exporting build()")
    parser.add_argument("--address", default=None, help="existing Ray cluster address; local Ray otherwise")
    args = parser.parse_args()
    if ray.__version__ != "2.60.1":
        raise RuntimeError("Exact Ray 2.60.1 required for this qualification")
    plan, expected = importlib.import_module(args.fixture).build()
    ray.init(address=args.address, num_cpus=None if args.address else 2)
    try:
        run(plan, expected)
    finally:
        ray.shutdown()


if __name__ == "__main__":
    main()
