#!/usr/bin/env python3
"""Fixed, diagnostic-only follow-up for same-JAR benchmark instability.

Never supplies scores to the qualification gate. Run only after the original
qualification has failed on an exact byte-identical harness, with a frozen
three-case roster and predeclared warmup configurations.
"""

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import re
import signal
import shutil
import subprocess
import sys

PREFIX = "org.pangrova.testing.benchmark.jmh.MemoryAllocationBenchmark."
ROSTER = (
    (PREFIX + "allocateAndFillIntVector", "batchSize", "4096", (2, 6)),
    (PREFIX + "allocateAndFillVarCharVector", "batchSize", "1024", (6, 2)),
    ("org.pangrova.testing.benchmark.jmh.HashComputationBenchmark.bloomFilterSerializeRoundTrip",
     "filterSize", "100000", (2, 6)),
)
QUALIFICATION = "MEASUREMENT_UNQUALIFIED"
TIMEOUT_SECONDS = 100


def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2, allow_nan=False)
        stream.write("\n")


def case_key(case):
    params = case.get("params", {})
    if not isinstance(params, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in params.items()):
        raise ValueError("invalid case parameters")
    return case["benchmark"], tuple(sorted(params.items()))


def exact_roster(report, schedule):
    report_rows = report["cases"]
    schedule_rows = schedule["cases"]
    report_keys = {case_key(row) for row in report_rows}
    schedule_keys = {case_key(row) for row in schedule_rows}
    if schedule.get("schema") == 2:
        index, count = schedule.get("shard"), schedule.get("shards")
        if (type(count) is not int or count < 1 or 36 % count or type(index) is not int
                or not 0 <= index < count or report.get("purpose") != "diagnostic_only"):
            raise ValueError("invalid diagnostic-only shard roster")
        expected_keys = {case_key(row) for i, row in enumerate(schedule_rows) if i % count == index}
    else:
        expected_keys = schedule_keys
    if (len(schedule_rows) != 36 or len(schedule_keys) != 36 or len(report_rows) != len(expected_keys)
            or len(report_keys) != len(expected_keys) or report_keys != expected_keys
            or sum(row.get("qualification") == QUALIFICATION for row in report_rows) != report.get("unqualified")):
        raise ValueError("original qualification and schedule roster do not match")
    return schedule_keys


def selected(report, base, candidate, schedule):
    """Return frozen roster only for the actual failed same-executable case."""
    schema = schedule.get("schema")
    count = schedule.get("shards")
    expected_count = 36 if schema == 1 else (36 // count if type(count) is int and count > 0 and 36 % count == 0 else 0)
    if (report.get("outcome") != QUALIFICATION
            or report.get("byte_identical_jar_sha256") is not True
            or report.get("compared") != expected_count
            or report.get("regressions") != 0
            or schema not in (1, 2)
            or (schema == 2 and report.get("purpose") != "diagnostic_only")
            or schedule.get("jars") != {"base.jar": digest(base), "candidate.jar": digest(candidate)}
            or digest(base) != digest(candidate)):
        return ()
    roster = exact_roster(report, schedule)
    if not all((name, ((param, value),)) in roster for name, param, value, _ in ROSTER):
        raise ValueError("fixed diagnostic cases missing from original cohort")
    bad = {case_key(case) for case in report["cases"] if case.get("qualification") == QUALIFICATION}
    keys = {(name, ((param, value),)) for name, param, value, _ in ROSTER}
    if schema == 2:
        local_keys = {case_key(row) for row in report["cases"]}
        local_roster = tuple(item for item in ROSTER if (item[0], ((item[1], item[2]),)) in local_keys)
        return local_roster if bad & keys else ()
    return ROSTER if bad & keys else ()


def command(java, jar, cpu, name, param, value, warmup, result):
    # The benchmark code, executable, heap, measurement time, single-thread and
    # affinity are fixed. Only the explicitly declared diagnostic warmup varies.
    return ["taskset", "-c", str(cpu), java, "--add-opens=java.base/java.nio=ALL-UNNAMED",
            "-jar", str(jar), "-f", "2", "-wi", str(warmup), "-w", "2s",
            "-i", "3", "-r", "3s", "-t", "1", "-foe", "true",
            "-jvmArgsAppend", "-Xms512m -Xmx512m", "-prof", "gc", "-prof", "comp",
            "-rf", "json", "-rff", str(result), "^" + re.escape(name) + "$",
            "-p", param + "=" + value]


def check_result(result, name, param, value, warmup):
    rows = read_json(result)
    if not isinstance(rows, list) or len(rows) != 1:
        raise ValueError("diagnostic must contain exactly one original case")
    row = rows[0]
    if (row.get("benchmark") != name or row.get("params") != {param: value}
            or row.get("forks") != 2 or row.get("threads") != 1
            or row.get("warmupIterations") != warmup or row.get("measurementIterations") != 3
            or row.get("warmupTime") != "2 s" or row.get("measurementTime") != "3 s"
            or row.get("jmhVersion") != "1.37" or row.get("mode") != "thrpt"
            or row.get("jvmArgs") != ["--add-opens=java.base/java.nio=ALL-UNNAMED", "-Xms512m", "-Xmx512m"]):
        raise ValueError("diagnostic did not execute the frozen settings")
    data = row["primaryMetric"]["rawData"]
    if (row["primaryMetric"].get("scoreUnit") != "ops/us" or len(data) != 2
            or any(len(fork) != 3 for fork in data)
            or not all(type(x) in (float, int) and math.isfinite(x) and x > 0 for fork in data for x in fork)):
        raise ValueError("diagnostic fork roster incomplete")
    secondary = row["secondaryMetrics"]
    for name, unit in (("gc.alloc.rate.norm", "B/op"), ("compiler.time.profiled", "ms")):
        metric = secondary.get(name, {})
        raw = metric.get("rawData", [])
        if (metric.get("scoreUnit") != unit or len(raw) != 2 or any(not fork for fork in raw)
                or not all(type(x) in (float, int) and math.isfinite(x) and x >= 0 for fork in raw for x in fork)):
            raise ValueError("required diagnostic profiler metrics absent or invalid")


def java_identity(java, original):
    path = Path(shutil.which(java) or java).resolve(strict=True)
    root = path.parent.parent
    hashes = {name: digest(root / name) for name in
              ("release", "bin/java", "lib/server/libjvm.so", "lib/modules")}
    if original.get("jdk_file_sha256") != hashes:
        raise ValueError("original measurement JDK identity differs")
    version = subprocess.check_output([str(path), "-version"], stderr=subprocess.STDOUT, text=True, timeout=10)
    return path, hashes, version.strip()


def kill_group(proc):
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    proc.wait()


def run(base, candidate, report_path, schedule_path, identity_path, output, cpu, java="java"):
    report = read_json(report_path)
    schedule = read_json(schedule_path)
    roster = selected(report, base, candidate, schedule)
    if not roster:
        print("No matching failed same-JAR case: diagnostic not applicable")
        return
    if schedule.get("cpu") != cpu or cpu not in os.sched_getaffinity(0):
        raise ValueError("original measurement CPU unavailable")
    if output.exists():
        raise ValueError("diagnostic already attempted; no repeat")
    identity = read_json(identity_path)
    java_path, jdk_hashes, java_version = java_identity(java, identity)
    output.mkdir(parents=True)
    before = digest(report_path)
    schedule_hash = digest(schedule_path)
    identity_hash = digest(identity_path)
    jar_hash = digest(candidate)
    plan = [{"benchmark": name, "params": {param: value}, "warmup_iterations": warm}
            for name, param, value, order in roster for warm in order]
    write_json(output / "plan.json", {"purpose": "diagnostic_only", "gate_report_sha256": before,
                                      "schedule_sha256": schedule_hash, "identity_sha256": identity_hash,
                                      "jar_sha256": jar_hash, "cpu": cpu, "jdk_files": jdk_hashes,
                                      "java_version": java_version, "plan": plan})
    entries = []
    try:
        for item in plan:
            name, warm = item["benchmark"], item["warmup_iterations"]
            param, value = next(iter(item["params"].items()))
            stem = name.rsplit(".", 1)[-1] + "-w" + str(warm)
            result = output / (stem + ".json")
            log = output / (stem + ".log")
            if (digest(candidate) != jar_hash or digest(base) != jar_hash
                    or digest(report_path) != before or digest(schedule_path) != schedule_hash
                    or digest(identity_path) != identity_hash):
                raise ValueError("original executable or qualification report changed")
            argv = command(str(java_path), candidate, cpu, name, param, value, warm, result)
            with log.open("xb") as stream:
                proc = subprocess.Popen(argv, stdout=stream, stderr=subprocess.STDOUT, start_new_session=True)
                try:
                    status = proc.wait(timeout=TIMEOUT_SECONDS)
                except subprocess.TimeoutExpired:
                    kill_group(proc)
                    status = 124
                except BaseException:
                    kill_group(proc)
                    raise
            entry = {**item, "status": status, "log_sha256": digest(log)}
            entries.append(entry)
            if status == 0:
                try:
                    check_result(result, name, param, value, warm)
                except (OSError, ValueError, KeyError, TypeError) as exc:
                    entry["status"] = 1
                    entry["error"] = str(exc)
                    raise
                entry["result_sha256"] = digest(result)
            if status:
                # Preserve failed diagnostics, never keep retrying for a preferred result.
                break
    finally:
        unchanged = (digest(report_path) == before and digest(schedule_path) == schedule_hash
                     and digest(identity_path) == identity_hash
                     and digest(candidate) == jar_hash and digest(base) == jar_hash)
        write_json(output / "diagnostic-summary.json",
                   {"purpose": "diagnostic_only", "gate_unchanged": unchanged,
                    "complete": unchanged and len(entries) == len(plan) and all(e["status"] == 0 for e in entries),
                    "entries": entries})
        if not unchanged:
            raise ValueError("qualification report or harness modified")
    if len(entries) != len(plan) or any(e["status"] != 0 for e in entries):
        raise ValueError("diagnostic incomplete; original qualification unchanged")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--schedule", type=Path, required=True)
    parser.add_argument("--identity", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--cpu", type=int, required=True)
    args = parser.parse_args()
    try:
        run(args.base, args.candidate, args.report, args.schedule, args.identity, args.output, args.cpu)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        print(f"Diagnostic failed without changing formal qualification: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
