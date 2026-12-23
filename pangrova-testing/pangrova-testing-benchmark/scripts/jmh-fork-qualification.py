#!/usr/bin/env python3
"""Audit four existing JMH forks without selecting samples or changing the original gate."""

import argparse
from decimal import Decimal
import importlib.util
import json
from pathlib import Path
import re
import sys


SPEC = importlib.util.spec_from_file_location(
    "jmh_regression_compare", Path(__file__).with_name("jmh-regression-compare.py"))
GATE = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = GATE
SPEC.loader.exec_module(GATE)

TARGET = Decimal("0.05")
LIMIT = Decimal("0.10")
CASE_COUNT = 36


def ratio(new, old):
    return new / old - 1


def average(values):
    return sum(values) / len(values)


def fork_scores(path):
    rows = json.loads(path.read_text(encoding="utf-8"), parse_float=Decimal,
                      object_pairs_hook=GATE.unique_object)
    scores = {}
    for row in rows:
        key = row["benchmark"], tuple(sorted(row.get("params", {}).items())), row["mode"]
        metric = row["primaryMetric"]
        raw = metric.get("rawData")
        if row["forks"] != 2 or row["measurementIterations"] != 3 or not isinstance(raw, list) \
                or len(raw) != 2 or any(not isinstance(fork, list) or len(fork) != 3 for fork in raw):
            raise ValueError(f"{path.name}: {key!r}: expected two independent forks with three readings each")
        forks = tuple(average([GATE.positive_number(v, f"{key!r} rawData") for v in fork]) for fork in raw)
        score = GATE.positive_number(metric["score"], f"{key!r} score")
        if abs(ratio(average(forks), score)) > Decimal("1e-12"):
            raise ValueError(f"{path.name}: {key!r}: pooled score differs from original fork means")
        scores[key] = forks
    return scores


def classify(base, current, same_jar):
    old = GATE.load_measurements(base, "baseline")
    new = GATE.load_measurements(current, "candidate")
    comparisons = GATE.compare(new, old, LIMIT)
    if len(comparisons) != CASE_COUNT or any(key[2] != "thrpt" for key, *_ in comparisons):
        raise ValueError(f"expected {CASE_COUNT} complete throughput cases")
    raw_old, raw_new = fork_scores(base), fork_scores(current)
    result = []
    for key, prev, now, _, regressed in comparisons:
        a1, a2 = raw_old[key]
        b1, b2 = raw_new[key]
        delta = ratio(now.score, prev.score)
        a_drift, b_drift = ratio(a2, a1), ratio(b2, b1)
        observed_a_a = [abs(a_drift), abs(b_drift)]
        if same_jar:
            observed_a_a.append(abs(delta))
        spread = max(observed_a_a)
        # Descriptive range, not a confidence interval; two forks per role cannot
        # establish an inferential interval without strong distribution assumptions.
        cross = [ratio(b, a) for b in (b1, b2) for a in (a1, a2)]
        boundary_uncertain = (not same_jar and min(cross) < -LIMIT <= max(cross))
        qualification = ("MEASUREMENT_UNQUALIFIED" if spread > LIMIT
                         else "MEASUREMENT_REVIEW_REQUIRED" if spread > TARGET or boundary_uncertain
                         else "PASS")
        result.append({
            "benchmark": key[0], "params": dict(key[1]), "unit": prev.unit,
            "base_fork_means": (a1, a2), "candidate_fork_means": (b1, b2),
            "pooled_delta": delta, "directional_regression": bool(regressed and not same_jar),
            "base_fork_drift": a_drift, "candidate_fork_drift": b_drift,
            "common_direction_over_10_percent": abs(a_drift) > LIMIT and abs(b_drift) > LIMIT
            and ((a_drift > 0) == (b_drift > 0)),
            "cross_fork_delta_range_not_ci": [min(cross), max(cross)],
            "cross_fork_boundary_uncertain": boundary_uncertain,
            "qualification": qualification,
        })
    regression = sum(row["directional_regression"] for row in result)
    unqualified = sum(row["qualification"] == "MEASUREMENT_UNQUALIFIED" for row in result)
    review = sum(row["qualification"] == "MEASUREMENT_REVIEW_REQUIRED" for row in result)
    qualification = ("MEASUREMENT_UNQUALIFIED" if unqualified
                     else "MEASUREMENT_REVIEW_REQUIRED" if review else "PASS")
    outcome = "REGRESSION" if regression else qualification
    return {"outcome": outcome, "qualification": qualification, "compared": len(result),
            "byte_identical_jar_sha256": same_jar, "regressions": regression,
            "unqualified": unqualified, "review_required": review, "cases": result}


def jar_hash(value):
    if not re.fullmatch(r"[a-f0-9]{64}", value):
        raise argparse.ArgumentTypeError("expected lowercase SHA-256")
    return value


def associated_hashes(directory):
    expected = {"base.jar", "candidate.jar"}
    seen = {}
    for line in (directory / "harness-sha256.txt").read_text(encoding="utf-8").splitlines():
        raw, name = line.split()
        if name not in expected or name in seen:
            raise ValueError("incomplete or ambiguous harness SHA-256 receipt")
        seen[name] = jar_hash(raw)
    if seen.keys() != expected:
        raise ValueError("incomplete harness SHA-256 receipt")
    cpus = set()
    for index, role in enumerate(("base", "candidate", "candidate", "base"), start=1):
        label = f"phase{index}-{role}"
        phase = (directory / f"{label}.resources.jsonl").read_text(encoding="utf-8").splitlines()
        if len(phase) < 3:
            raise ValueError(f"{label}: incomplete phase receipt")
        metadata = json.loads(phase[0], object_pairs_hook=GATE.unique_object)["metadata"]
        summary = json.loads(phase[-1], object_pairs_hook=GATE.unique_object)["summary"]
        if metadata["phase"] != label or metadata["jar_sha256"] != seen[f"{role}.jar"] or summary["status"] != 0:
            raise ValueError(f"{label}: invalid phase executable or completion receipt")
        cpu = metadata["expected_cpu"]
        if type(cpu) is not int or cpu < 0 or cpu not in metadata["collector_affinity"]:
            raise ValueError(f"{label}: invalid CPU affinity evidence")
        cpus.add(cpu)
        count = summary["sample_count"]
        if type(count) is not int or count < 2 or any(
                summary["available_samples"].get(field) != count for field in ("cpu_ticks", "throttled_usec")):
            raise ValueError(f"{label}: unavailable CPU or cgroup telemetry")
    if len(cpus) != 1:
        raise ValueError("the four JMH phases used different logical CPUs")
    return seen["base.jar"], seen["candidate.jar"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--evidence-dir", required=True, type=Path)
    args = parser.parse_args()
    try:
        base_hash, candidate_hash = associated_hashes(args.evidence_dir)
        report = classify(args.base, args.candidate, base_hash == candidate_hash)
    except (ValueError, KeyError, TypeError, ArithmeticError, OSError, argparse.ArgumentTypeError) as error:
        print(f"INVALID_EVIDENCE: {error}", file=sys.stderr)
        return 2
    print(json.dumps(report, default=str, indent=2, allow_nan=False))
    return {"PASS": 0, "REGRESSION": 1}.get(report["outcome"], 2)


if __name__ == "__main__":
    sys.exit(main())
