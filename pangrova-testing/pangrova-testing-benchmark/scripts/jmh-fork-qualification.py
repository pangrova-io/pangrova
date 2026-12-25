#!/usr/bin/env python3
"""Audit four existing JMH forks without selecting samples or changing the original gate."""

import argparse
from decimal import Decimal
import importlib.util
import json
from pathlib import Path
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


def classify(base, current, same_jar, *, expected_count=CASE_COUNT):
    old = GATE.load_measurements(base, "baseline")
    new = GATE.load_measurements(current, "candidate")
    comparisons = GATE.compare(new, old, LIMIT)
    if len(comparisons) != expected_count or any(key[2] != "thrpt" for key, *_ in comparisons):
        raise ValueError(f"expected {expected_count} complete throughput cases")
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


def associated_hashes(directory, base, candidate, *, require_campaign=False):
    """Qualification requires the complete predeclared paired cohort."""
    spec = importlib.util.spec_from_file_location(
        "paired_jmh", Path(__file__).with_name("run-jmh-paired.py"))
    paired = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(paired)
    return paired.validate(directory, base, candidate, require_campaign=require_campaign)


def diagnostic_shard_report(directory, campaign_dir, shard_index, base, candidate, *, archived=False):
    """Never supplies a qualification result; used for independent original-harness A/A diagnosis only."""
    spec = importlib.util.spec_from_file_location(
        "paired_jmh", Path(__file__).with_name("run-jmh-paired.py"))
    paired = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(paired)
    campaign = paired.campaign_identity(campaign_dir)
    runner = paired.verify_shard_receipt(directory, campaign, shard_index)
    if not archived and runner != paired.runner_identity():
        raise ValueError("diagnostic runner differs from original measurement")
    identity, _ = campaign
    hashes, grouped = paired.reconstruct(directory, campaign=campaign, shard=shard_index)
    for phase, rows in grouped.items():
        if paired.read_json(directory / (phase + ".json")) != rows:
            raise ValueError("shard diagnostic phase differs from original paired forks")
    count = CASE_COUNT // identity["shards"]
    for output, first, second in ((base, "phase1-base", "phase4-base"),
                                  (candidate, "phase2-candidate", "phase3-candidate")):
        value = paired.POOL.pool(directory / (first + ".json"), directory / (second + ".json"),
                                 expected_count=count)
        if output.exists():
            if paired.read_json(output) != value:
                raise ValueError("shard diagnostic scores differ from original pooled forks")
        elif archived:
            raise ValueError("archived original pooled evidence absent")
        else:
            paired.write_json(output, value)
    report = classify(base, candidate, hashes["base.jar"] == hashes["candidate.jar"],
                      expected_count=count)
    report.update(purpose="diagnostic_only", campaign_sha256=campaign[1], shard=shard_index,
                  schedule_sha256=paired.digest(directory / "paired-schedule.json"),
                  measurement_runner_sha256=runner,
                  jdk_file_sha256=identity["jdk"])
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--evidence-dir", required=True, type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--require-campaign", action="store_true")
    mode.add_argument("--diagnostic-shard", action="store_true")
    parser.add_argument("--archived-measurement", action="store_true",
                        help="recompute diagnostic-only evidence from verified archived shard")
    parser.add_argument("--campaign-dir", type=Path)
    parser.add_argument("--shard-index", type=int)
    args = parser.parse_args()
    try:
        if args.archived_measurement and not args.diagnostic_shard:
            raise ValueError("archived mode is diagnostic-only")
        if args.diagnostic_shard:
            if args.campaign_dir is None or args.shard_index is None:
                raise ValueError("missing exact campaign/shard for diagnostic-only report")
            report = diagnostic_shard_report(args.evidence_dir, args.campaign_dir, args.shard_index,
                                               args.base, args.candidate, archived=args.archived_measurement)
        else:
            base_hash, candidate_hash = associated_hashes(args.evidence_dir, args.base, args.candidate,
                                                          require_campaign=args.require_campaign)
            report = classify(args.base, args.candidate, base_hash == candidate_hash)
    except (ValueError, KeyError, TypeError, ArithmeticError, OSError, argparse.ArgumentTypeError) as error:
        print(f"INVALID_EVIDENCE: {error}", file=sys.stderr)
        return 2
    print(json.dumps(report, default=str, indent=2, allow_nan=False))
    if args.diagnostic_shard:
        return 0  # separately labelled report, not a qualification decision
    return {"PASS": 0, "REGRESSION": 1}.get(report["outcome"], 2)


if __name__ == "__main__":
    sys.exit(main())
