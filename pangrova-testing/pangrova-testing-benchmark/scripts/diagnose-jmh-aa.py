#!/usr/bin/env python3
"""Bounded diagnostic-only independent A/A follow-up for original fork instability.

Never supplies scores to the qualification gate. Run only after the original
qualification identified unstable cases in the verified original shard. Each
original executable is measured against its own bytes, never against the other.
"""

import argparse
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import signal
import shutil
import subprocess
import sys
import time
import xml.etree.ElementTree as ET

QUALIFICATION = "MEASUREMENT_UNQUALIFIED"
REVIEW = "MEASUREMENT_REVIEW_REQUIRED"
MAX_CASES = 4
TIMEOUT_SECONDS = 100
TOTAL_SECONDS = 650
MAX_JIT_LOG_BYTES = 64 * 1024 * 1024


def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def read_json(path):
    def unique(pairs):
        value = {}
        for key, item in pairs:
            if key in value:
                raise ValueError("duplicate JSON key")
            value[key] = item
        return value
    return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique)


def write_json(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2, allow_nan=False)
        stream.write("\n")


def case_key(case):
    params = case.get("params", {})
    if not isinstance(params, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in params.items()):
        raise ValueError("invalid case parameters")
    return case["benchmark"], tuple(sorted(params.items()))


def selected(report, base, candidate, schedule, schedule_sha):
    """Use only flagged original cases, in severity then original schedule order."""
    index, count = schedule.get("shard"), schedule.get("shards")
    if (schedule.get("schema") != 2 or report.get("purpose") != "diagnostic_only"
            or type(count) is not int or count < 1 or 36 % count
            or type(index) is not int or not 0 <= index < count
            or report.get("campaign_sha256") != schedule.get("campaign_sha256")
            or not re.fullmatch(r"[a-f0-9]{64}", schedule.get("campaign_sha256", ""))
            or report.get("shard") != index or report.get("schedule_sha256") != schedule_sha):
        raise ValueError("diagnostic report is not the verified original shard")
    jars = {"base.jar": digest(base), "candidate.jar": digest(candidate)}
    if schedule.get("jars") != jars or report.get("byte_identical_jar_sha256") is not (jars["base.jar"] == jars["candidate.jar"]):
        raise ValueError("original harness identity differs")
    rows = schedule["cases"]
    keys = [case_key(row) for row in rows]
    original = report["cases"]
    report_keys = [case_key(row) for row in original]
    expected = set(keys[index::count])
    if (len(keys) != 36 or len(set(keys)) != 36 or any(row.get("mode") != "thrpt" for row in rows)
            or len(report_keys) != len(expected) or set(report_keys) != expected
            or report.get("compared") != len(expected)):
        raise ValueError("original qualification and schedule roster do not match")
    flags = {key: row for key, row in zip(report_keys, original)}
    counts = {flag: sum(row.get("qualification") == flag for row in original)
              for flag in (QUALIFICATION, REVIEW, "PASS")}
    if (sum(counts.values()) != len(expected) or counts[QUALIFICATION] != report.get("unqualified")
            or counts[REVIEW] != report.get("review_required")
            or any(type(row.get("directional_regression")) is not bool for row in original)):
        raise ValueError("original qualification counts differ")
    regressions = sum(row["directional_regression"] for row in original)
    qualification = QUALIFICATION if counts[QUALIFICATION] else REVIEW if counts[REVIEW] else "PASS"
    outcome = "REGRESSION" if regressions else qualification
    if (regressions != report.get("regressions") or outcome != report.get("outcome")
            or qualification != report.get("qualification")):
        raise ValueError("original outcome differs")
    # An unstable directional regression also needs diagnosis. Its original
    # failure is immutable; no diagnostic score may reinterpret it as a pass.
    # Qualified directional regressions are not a measurement-instability case.
    candidates = []
    for flag in (QUALIFICATION, REVIEW):
        for ordinal, key in enumerate(keys):
            row = flags.get(key)
            if row and row["qualification"] == flag:
                unit = row["unit"]
                if not isinstance(unit, str) or not re.fullmatch(r"ops/(?:ns|us|ms|s|min|hr)", unit):
                    raise ValueError("invalid original throughput unit")
                candidates.append({**rows[ordinal], "ordinal": ordinal, "qualification": flag, "unit": unit,
                                   "directional_regression": row["directional_regression"]})
    return candidates[:MAX_CASES], candidates[MAX_CASES:]


def jit_file_pattern(result):
    pattern = str(result.resolve().with_suffix(".jit-%p.xml"))
    if any(char.isspace() for char in pattern):
        raise ValueError("JIT evidence path must not contain whitespace")
    return pattern


def expected_jvm_args(result):
    return ["--add-opens=java.base/java.nio=ALL-UNNAMED", "-Xms512m", "-Xmx512m",
            "-XX:+UnlockDiagnosticVMOptions", "-XX:+LogCompilation", "-XX:LogFile=" + jit_file_pattern(result)]


def jit_receipts(result, *, require_complete):
    prefix = result.stem + ".jit-pid"
    files = sorted(result.parent.glob(prefix + "*.xml"))
    receipts = []
    for file in files:
        if file.is_symlink() or not file.is_file() or not re.fullmatch(re.escape(prefix) + r"[1-9][0-9]*\.xml", file.name):
            if require_complete:
                raise ValueError("unexpected JIT evidence path")
            receipts.append({"file": file.name, "invalid_path": True})
            continue
        size = file.stat().st_size
        receipt = {"file": file.name, "bytes": size}
        if size > MAX_JIT_LOG_BYTES:
            if require_complete:
                raise ValueError("JIT evidence exceeds per-fork bound")
            receipt["oversized"] = True
            receipts.append(receipt)
            continue
        receipt["sha256"] = digest(file)
        if require_complete:
            pid = file.name[len(prefix):-4]
            counts = {"nmethod": 0, "task": 0, "eliminate_allocation": 0, "uncommon_trap": 0}
            try:
                context = ET.iterparse(file, events=("start", "end"))
                first_event, root = next(context)
                if first_event != "start" or root.tag != "hotspot_log" or root.get("process") != pid:
                    raise ValueError("JIT evidence is not from the selected fork PID")
                for event, element in context:
                    if event == "end":
                        if element.tag in counts:
                            counts[element.tag] += 1
                        element.clear()
            except (ET.ParseError, StopIteration) as exc:
                raise ValueError("incomplete JIT compilation log") from exc
            if not counts["nmethod"] or not counts["task"]:
                raise ValueError("JIT compilation evidence is missing")
            receipt.update(pid=pid, events=counts)
        receipts.append(receipt)
    if require_complete and len(receipts) != 2:
        raise ValueError("expected one complete compilation log per independent fork")
    return receipts


def wait_with_jit_bound(proc, result, timeout):
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise subprocess.TimeoutExpired(proc.args, timeout)
        try:
            return proc.wait(timeout=min(1.0, remaining))
        except subprocess.TimeoutExpired:
            files = list(result.parent.glob(result.stem + ".jit-pid*.xml"))
            if len(files) > 2:
                kill_group(proc)
                return 125
            for file in files:
                if file.is_symlink() or not file.is_file() or file.stat().st_size > MAX_JIT_LOG_BYTES:
                    kill_group(proc)
                    return 125


def command(java, jar, cpu, case, warmup, result):
    argv = ["taskset", "-c", str(cpu), java, "--add-opens=java.base/java.nio=ALL-UNNAMED",
            "-jar", str(jar), "-f", "2", "-wi", str(warmup), "-w", "2s",
            "-i", "3", "-r", "3s", "-t", "1", "-foe", "true",
            "-jvmArgsAppend", " ".join(expected_jvm_args(result)[1:]), "-prof", "gc", "-prof", "comp",
            "-rf", "json", "-rff", str(result), "^" + re.escape(case["benchmark"]) + "$"]
    for name, value in sorted(case["params"].items()):
        argv.extend(("-p", name + "=" + value))
    return argv


def check_result(result, case, warmup):
    rows = read_json(result)
    if not isinstance(rows, list) or len(rows) != 1:
        raise ValueError("diagnostic must contain exactly one original case")
    row = rows[0]
    if (row.get("benchmark") != case["benchmark"] or row.get("params", {}) != case["params"]
            or row.get("forks") != 2 or row.get("threads") != 1
            or row.get("warmupIterations") != warmup or row.get("measurementIterations") != 3
            or row.get("warmupTime") != "2 s" or row.get("measurementTime") != "3 s"
            or row.get("jmhVersion") != "1.37" or row.get("mode") != "thrpt"
            or row.get("jvmArgs") != expected_jvm_args(result)):
        raise ValueError("diagnostic did not execute the frozen settings")
    data = row["primaryMetric"]["rawData"]
    if (row["primaryMetric"].get("scoreUnit") != case["unit"] or len(data) != 2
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
    hashes = jdk_hashes(path)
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


def jdk_hashes(java_path):
    root = java_path.parent.parent
    return {name: digest(root / name) for name in
            ("release", "bin/java", "lib/server/libjvm.so", "lib/modules")}


def guest_runner_identity():
    spec = importlib.util.spec_from_file_location(
        "paired_jmh", Path(__file__).with_name("run-jmh-paired.py"))
    paired = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(paired)
    return paired.runner_identity()


def verify_diagnostic_guest(report, schedule, original, current, cpu, jars, runner):
    original_runner = report.get("measurement_runner_sha256")
    if (not re.fullmatch(r"[a-f0-9]{64}", original_runner or "")
            or not re.fullmatch(r"[a-f0-9]{64}", runner)
            or runner == original_runner):
        raise ValueError("independent guest identity not established")
    if (original["host"].get("selected_measurement_cpu") != schedule.get("cpu")
            or current.get("purpose") != "diagnostic_only"
            or current["host"].get("selected_measurement_cpu") != cpu
            or cpu not in current["host"].get("collector_affinity", [])
            or current.get("jdk_file_sha256") != report.get("jdk_file_sha256")
            or any(current["jars"].get(role + "_sha256") != sha for role, sha in jars.items())):
        raise ValueError("independent guest input receipt differs")
    return {"mode": "independent_new_guest", "measurement_runner_sha256": original_runner,
            "diagnostic_runner_sha256": runner, "measurement_cpu": schedule["cpu"],
            "diagnostic_cpu": cpu}


def run(base, candidate, report_path, schedule_path, identity_path, output, cpu, java="java",
        *, current_identity_path=None):
    before = digest(report_path)
    schedule_hash = digest(schedule_path)
    identity_hash = digest(identity_path)
    report = read_json(report_path)
    schedule = read_json(schedule_path)
    roster, omitted = selected(report, base, candidate, schedule, schedule_hash)
    if cpu not in os.sched_getaffinity(0):
        raise ValueError("diagnostic CPU unavailable")
    if current_identity_path is None and schedule.get("cpu") != cpu:
        raise ValueError("original measurement CPU unavailable")
    if output.exists():
        raise ValueError("diagnostic already attempted; no repeat")
    identity = read_json(identity_path)
    jar_hashes = {"base": digest(base), "candidate": digest(candidate)}
    if (identity.get("purpose") != "diagnostic_only"
            or any(identity["jars"].get(role + "_sha256") != sha for role, sha in jar_hashes.items())
            or identity["host"].get("selected_measurement_cpu") != schedule.get("cpu")
            or identity.get("jdk_file_sha256") != report.get("jdk_file_sha256")):
        raise ValueError("original input receipt differs")
    current_identity_hash = None
    guest = {"mode": "original_guest", "measurement_cpu": schedule["cpu"], "diagnostic_cpu": cpu}
    if current_identity_path is not None:
        current_identity_hash = digest(current_identity_path)
        guest = verify_diagnostic_guest(report, schedule, identity, read_json(current_identity_path),
                                        cpu, jar_hashes, guest_runner_identity())
    java_path, original_jdk, java_version = java_identity(java, identity)
    paths = {"base": base, "candidate": candidate}
    roles = ["base"] if jar_hashes["base"] == jar_hashes["candidate"] else ["base", "candidate"]
    plan = []
    for case in roster:
        ordinal = case["ordinal"]
        role_order = roles if ordinal % 2 == 0 else roles[::-1]
        for role in role_order:
            order = (2, 6) if (ordinal + (role == "candidate")) % 2 == 0 else (6, 2)
            for warm in order:
                plan.append({**case, "harness": role, "jar_sha256": jar_hashes[role],
                             "warmup_iterations": warm})
    output.mkdir(parents=True)
    write_json(output / "plan.json", {"purpose": "diagnostic_only", "jit_instrumented": True, "gate_report_sha256": before,
                                      "schedule_sha256": schedule_hash, "identity_sha256": identity_hash,
                                      "current_identity_sha256": current_identity_hash, "guest": guest,
                                      "campaign_sha256": schedule["campaign_sha256"], "shard": schedule["shard"],
                                      "jar_sha256": jar_hashes, "cpu": cpu, "jdk_files": original_jdk,
                                      "java_version": java_version, "plan": plan, "omitted": omitted,
                                      "max_cases": MAX_CASES, "total_seconds": TOTAL_SECONDS,
                                      "directional_regressions_held": [row for row in report["cases"]
                                                                       if row["directional_regression"]],
                                      "excluded_qualified_directional_regressions": [row for row in report["cases"]
                                        if row["directional_regression"] and row["qualification"] == "PASS"]})
    entries = []
    start = time.monotonic()

    def unchanged():
        try:
            return (digest(report_path) == before and digest(schedule_path) == schedule_hash
                    and digest(identity_path) == identity_hash
                    and (current_identity_path is None or
                         (digest(current_identity_path) == current_identity_hash
                          and guest_runner_identity() == guest["diagnostic_runner_sha256"]))
                    and all(digest(paths[role]) == sha for role, sha in jar_hashes.items())
                    and jdk_hashes(java_path) == original_jdk)
        except OSError:
            return False

    try:
        for item in plan:
            warm, role = item["warmup_iterations"], item["harness"]
            stem = f"case-{item['ordinal']:02d}-{role}-w{warm}"
            result = output / (stem + ".json")
            log = output / (stem + ".log")
            if not unchanged():
                raise ValueError("original executable, JDK or qualification report changed")
            remaining = TOTAL_SECONDS - (time.monotonic() - start)
            if remaining <= 0:
                break
            argv = command(str(java_path), paths[role], cpu, item, warm, result)
            entry = {**item, "status": "interrupted"}
            entries.append(entry)
            with log.open("xb") as stream:
                blocked = {signal.SIGTERM, signal.SIGINT}
                previous_mask = signal.pthread_sigmask(signal.SIG_BLOCK, blocked)
                proc = None
                try:
                    proc = subprocess.Popen(argv, stdout=stream, stderr=subprocess.STDOUT, start_new_session=True)
                    signal.pthread_sigmask(signal.SIG_SETMASK, previous_mask)
                    status = wait_with_jit_bound(proc, result, min(TIMEOUT_SECONDS, remaining))
                    if status:
                        # A failed launcher may leave a live fork in its own
                        # group even though the launcher itself was reaped.
                        kill_group(proc)
                except subprocess.TimeoutExpired:
                    kill_group(proc)
                    status = 124
                except BaseException:
                    if proc is not None:
                        kill_group(proc)
                    raise
                finally:
                    signal.pthread_sigmask(signal.SIG_SETMASK, previous_mask)
            entry.update(status=status, log_sha256=digest(log))
            if status == 0:
                try:
                    check_result(result, item, warm)
                    entry["jit_logs"] = jit_receipts(result, require_complete=True)
                except (OSError, ValueError, KeyError, TypeError) as exc:
                    entry.update(status=1, error=str(exc))
                    raise
                entry["result_sha256"] = digest(result)
            if status:
                break
    finally:
        for entry in entries:
            if entry["status"] != 0:
                stem = f"case-{entry['ordinal']:02d}-{entry['harness']}-w{entry['warmup_iterations']}"
                for kind in ("log", "result"):
                    file = output / (stem + (".log" if kind == "log" else ".json"))
                    if file.is_file():
                        entry["partial_" + kind + "_sha256"] = digest(file)
                entry["partial_jit_logs"] = jit_receipts(output / (stem + ".json"), require_complete=False)
        preserved = unchanged()
        write_json(output / "diagnostic-summary.json",
                   {"purpose": "diagnostic_only", "jit_instrumented": True, "gate_unchanged": preserved,
                    "complete": preserved and not omitted and len(entries) == len(plan)
                    and all(e["status"] == 0 for e in entries),
                    "scheduled_complete": preserved and len(entries) == len(plan)
                    and all(e["status"] == 0 for e in entries),
                    "omitted": omitted, "unattempted": plan[len(entries):], "entries": entries})
        if not preserved:
            raise ValueError("qualification report, JDK or harness modified")
    if omitted or len(entries) != len(plan) or any(e["status"] != 0 for e in entries):
        raise ValueError("diagnostic incomplete; original qualification unchanged")
    if not plan:
        print("No eligible original unstable case: diagnostic not applicable")


def cancelled(_signum, _frame):
    raise InterruptedError("diagnostic cancelled")

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--schedule", type=Path, required=True)
    parser.add_argument("--identity", type=Path, required=True)
    parser.add_argument("--current-identity", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--cpu", type=int, required=True)
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, cancelled)
    signal.signal(signal.SIGINT, cancelled)
    try:
        run(args.base, args.candidate, args.report, args.schedule, args.identity, args.output, args.cpu,
            current_identity_path=args.current_identity)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        print(f"Diagnostic failed without changing formal qualification: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
