#!/usr/bin/env python3
"""Pool two independent one-fork JMH throughput sweeps per role."""

import json
import math
from pathlib import Path
from statistics import fmean
import sys


def sweep(path, expected_count=36):
    rows = json.loads(Path(path).read_text())
    if not isinstance(rows, list) or len(rows) != expected_count:
        raise ValueError(f"{path}: expected all {expected_count} JMH cases")
    keyed = {}
    for row in rows:
        key = row["benchmark"], tuple(sorted(row.get("params", {}).items())), row["mode"]
        metric = row["primaryMetric"]
        forks = metric["rawData"]
        if key in keyed or row["mode"] != "thrpt" or row["forks"] != 1:
            raise ValueError(f"{path}: duplicate or unexpected case/settings: {key}")
        if len(forks) != 1 or len(forks[0]) != 3 or not all(
                type(value) in (int, float) and math.isfinite(value) and value > 0 for value in forks[0]):
            raise ValueError(f"{path}: expected three real measurements per fork: {key}")
        keyed[key] = row
    return keyed


def pool(first, second, expected_count=36):
    left, right = sweep(first, expected_count), sweep(second, expected_count)
    if left.keys() != right.keys():
        raise ValueError("paired JMH sweeps contain different cases")
    output = []
    for key, row in left.items():
        other = right[key]
        # Workload/runtime settings must match independently measured sweeps.
        settings = {k: v for k, v in row.items() if k not in ("primaryMetric", "secondaryMetrics")}
        if settings != {k: v for k, v in other.items() if k not in ("primaryMetric", "secondaryMetrics")}:
            raise ValueError(f"paired JMH settings differ for {key}")
        a, b = row["primaryMetric"], other["primaryMetric"]
        if a["scoreUnit"] != b["scoreUnit"]:
            raise ValueError(f"paired JMH units differ for {key}")
        data = a["rawData"] + b["rawData"]
        # Equal fork/iteration counts preserve the existing arithmetic point estimate.
        metric = {"score": fmean(value for fork in data for value in fork),
                  "scoreUnit": a["scoreUnit"], "rawData": data}
        output.append(dict(settings, forks=2, primaryMetric=metric))
    return output


if __name__ == "__main__":
    first, second, output = sys.argv[1:]
    Path(output).write_text(json.dumps(pool(first, second), allow_nan=False) + "\n")
