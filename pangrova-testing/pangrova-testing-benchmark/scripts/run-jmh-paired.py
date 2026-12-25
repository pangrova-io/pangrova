#!/usr/bin/env python3
"""Schedule the complete original one-fork JMH cohort in paired temporal blocks."""

import argparse
import hashlib
import importlib.util
import itertools
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

SCRIPT = Path(__file__).resolve().parent
CASE_COUNT = 36
PHASES = ("phase1-base", "phase2-candidate", "phase3-candidate", "phase4-base")
SETTINGS = ("-f", "1", "-wi", "2", "-i", "3", "-t", "1", "-foe", "true",
            "-jvmArgsAppend", "-Xms512m -Xmx512m")


def load_module(filename):
    spec = importlib.util.spec_from_file_location(filename, SCRIPT / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


POOL = load_module("pool-jmh-sweeps.py")
GATE = load_module("jmh-regression-compare.py")


def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=GATE.unique_object)


def write_json(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, allow_nan=False)
        stream.write("\n")


def parse_listing(listing):
    # JMH 1.37 -lp enumerates each benchmark and its parameter domains.
    # Only the unambiguous identifier/value alphabet used by this suite is
    # admitted; future changes require explicit cohort review.
    lines = listing.splitlines()
    if not lines or lines[0].strip() != "Benchmarks:":
        raise ValueError("missing JMH benchmark listing")
    domains = {}
    name = None
    for line in lines[1:]:
        match = re.fullmatch(r'  param "([A-Za-z_][A-Za-z0-9_]*)" = \{([A-Za-z0-9_.+,-]+(?:, [A-Za-z0-9_.+,-]+)*)\}', line)
        if match:
            if name is None or match[1] in domains[name]:
                raise ValueError("duplicate or orphan JMH parameter")
            values = match[2].split(", ")
            if len(set(values)) != len(values) or any("," in value for value in values):
                raise ValueError("ambiguous JMH parameter values")
            domains[name][match[1]] = values
        elif re.fullmatch(r"[A-Za-z_$][A-Za-z0-9_$.]*\.[A-Za-z_$][A-Za-z0-9_$]*", line):
            if line in domains:
                raise ValueError("duplicate benchmark or unsupported multiple modes")
            name = line
            domains[name] = {}
        else:
            raise ValueError(f"unrecognized JMH listing row: {line!r}")
    cases = []
    for name, params in sorted(domains.items()):
        keys = sorted(params)
        # This is a single, explicitly bounded cohort, never an unbounded grid.
        size = 1
        for key in keys:
            size *= len(params[key])
            if size > CASE_COUNT:
                raise ValueError("JMH parameter grid exceeds complete cohort")
        for values in itertools.product(*(params[key] for key in keys)):
            cases.append({"benchmark": name, "params": dict(zip(keys, values)), "mode": "thrpt"})
            if len(cases) > CASE_COUNT:
                raise ValueError("JMH case listing exceeds complete cohort")
    return cases


def schedule(cases):
    entries = []
    for index in range(len(cases)):
        phases = PHASES if index % 2 == 0 else (PHASES[1], PHASES[0], PHASES[3], PHASES[2])
        for slot, phase in enumerate(phases, 1):
            entries.append({"id": f"case-{index:02d}-slot-{slot}", "case": index, "phase": phase})
    return entries


def command_prefix(java, jar):
    return [java, "--add-opens=java.base/java.nio=ALL-UNNAMED", "-jar", str(jar)]


def case_command(java, jar, case, result):
    command = command_prefix(java, jar) + list(SETTINGS) + ["-rf", "json", "-rff", str(result),
                                                          "^" + re.escape(case["benchmark"]) + "$"]
    for name, value in sorted(case["params"].items()):
        command.extend(("-p", name + "=" + value))
    return command


def exact_row(path, case):
    rows = read_json(path)
    if type(rows) is not list or len(rows) != 1:
        raise ValueError(f"{path.name}: expected exactly one original case")
    row = rows[0]
    if ({key: row.get(key, {} if key == "params" else None) for key in case} != case
            or row.get("forks") != 1 or row.get("threads") != 1
            or row.get("warmupIterations") != 2 or row.get("measurementIterations") != 3
            or row.get("jmhVersion") != "1.37"
            or row.get("jvmArgs") != ["--add-opens=java.base/java.nio=ALL-UNNAMED", "-Xms512m", "-Xmx512m"]):
        raise ValueError(f"{path.name}: wrong case or original fork settings")
    GATE.load_measurements(path, "single fork")
    data = row["primaryMetric"]["rawData"]
    if type(data) is not list or len(data) != 1 or type(data[0]) is not list or len(data[0]) != 3:
        raise ValueError(f"{path.name}: expected exactly three independent iteration readings")
    from statistics import fmean
    import math
    if not all(type(value) in (float, int) and math.isfinite(value) and value > 0 for value in data[0]):
        raise ValueError(f"{path.name}: invalid raw iteration")
    if abs(fmean(data[0]) / row["primaryMetric"]["score"] - 1) > 1e-12:
        raise ValueError(f"{path.name}: mean differs from actual original raw readings")
    return row


def read_lines(path):
    return [json.loads(line, object_pairs_hook=GATE.unique_object)
            for line in path.read_text(encoding="utf-8").splitlines()]


def validate_receipt(path, entry, expected_hash, cpu, begin, end, *, qualify):
    rows = read_lines(path)
    if len(rows) < 4:
        raise ValueError(f"{path.name}: incomplete resource evidence")
    metadata, summary = rows[0]["metadata"], rows[-1]["summary"]
    if (metadata["phase"] != entry["phase"] or metadata["case_id"] != entry["id"]
            or metadata["jar_sha256"] != expected_hash or summary["status"] != 0):
        raise ValueError(f"{path.name}: invalid phase, executable or completion")
    if metadata.get("schema") != 2 or metadata.get("expected_cpu") != cpu:
        raise ValueError(f"{path.name}: different or invalid logical CPU")
    def cpu_set(field):
        values = metadata.get(field)
        if (type(values) is not list or not values
                or any(type(value) is not int or value < 0 for value in values)
                or values != sorted(set(values))):
            raise ValueError(f"{path.name}: invalid {field} CPU evidence")
        return set(values)
    allowed = cpu_set("launcher_allowed_affinity")
    siblings = cpu_set("measurement_thread_siblings")
    collector = cpu_set("collector_affinity")
    spare = allowed - siblings
    if cpu not in allowed or cpu not in siblings or not spare or collector != {min(spare)}:
        raise ValueError(f"{path.name}: collector overlaps measurement core or differs from its isolated CPU set")
    samples = [row["sample"] for row in rows[1:-1]]
    count = len(samples)
    if count < 2 or summary["sample_count"] != count:
        raise ValueError(f"{path.name}: incomplete resource sample roster")
    for field in ("cpu_ticks", "throttled_usec"):
        available = sum(sample.get(field) is not None for sample in samples)
        if summary["available_samples"].get(field) != available:
            raise ValueError(f"{path.name}: inconsistent resource sample roster")
        if qualify and available != count:
            raise ValueError(f"{path.name}: unavailable CPU or cgroup telemetry")
    times = [sample["time_ns"] for sample in samples]
    if any(type(value) is not int or not begin <= value <= end for value in times) or times != sorted(times):
        raise ValueError(f"{path.name}: impossible resource chronology")
    return (tuple(sorted(allowed)), tuple(sorted(siblings)), tuple(sorted(collector)))


def read_harness_hashes(directory):
    expected = {"base.jar", "candidate.jar"}
    seen = {}
    for line in (directory / "harness-sha256.txt").read_text().splitlines():
        value, name = line.split()
        if name not in expected or name in seen or not re.fullmatch(r"[a-f0-9]{64}", value):
            raise ValueError("ambiguous original harness SHA-256 evidence")
        seen[name] = value
    if seen.keys() != expected:
        raise ValueError("incomplete harness SHA-256 evidence")
    return seen


def partition(entries, shard_count, shard_index):
    """Partition by the original global case index, never by individual fork."""
    if (type(shard_count) is not int or not 1 <= shard_count <= CASE_COUNT
            or type(shard_index) is not int or not 0 <= shard_index < shard_count
            or CASE_COUNT % shard_count):
        raise ValueError("invalid equal whole-case shard partition")
    return [entry for entry in entries if entry["case"] % shard_count == shard_index]


def campaign_identity(directory):
    """One immutable same-run producer receipt; consumers must recheck it."""
    path = directory / "campaign.json"
    value = read_json(path)
    keys = {"schema", "run_id", "run_attempt", "candidate_sha", "base_sha", "event_head_sha",
            "event_base_sha", "shards", "jars", "jdk", "cases"}
    if type(value) is not dict or set(value) != keys or type(value["schema"]) is not int or value["schema"] != 1:
        raise ValueError("invalid JMH campaign identity")
    for key in ("run_id", "run_attempt"):
        if type(value[key]) is not str or not re.fullmatch(r"[1-9][0-9]*", value[key]):
            raise ValueError("invalid same-run campaign identity")
    for key in ("candidate_sha", "base_sha", "event_head_sha", "event_base_sha"):
        if type(value[key]) is not str or not re.fullmatch(r"[a-f0-9]{40}", value[key]):
            raise ValueError("invalid campaign source revision")
    if value["jars"] != read_harness_hashes(directory):
        raise ValueError("campaign harness hash mismatch")
    expected_jdk = {"release", "bin/java", "lib/server/libjvm.so", "lib/modules"}
    if (type(value["jdk"]) is not dict or set(value["jdk"]) != expected_jdk
            or any(type(x) is not str or not re.fullmatch(r"[a-f0-9]{64}", x) for x in value["jdk"].values())):
        raise ValueError("invalid campaign JDK identity")
    cases = parse_listing((directory / "base.cases.txt").read_text())
    if (cases != parse_listing((directory / "candidate.cases.txt").read_text())
            or cases != value["cases"] or len(cases) != CASE_COUNT):
        raise ValueError("campaign differs from complete original cohort")
    partition(schedule(cases), value["shards"], 0)
    return value, digest(path)


def jdk_hashes(java_home):
    root = Path(java_home)
    return {name: digest(root / name) for name in ("release", "bin/java", "lib/server/libjvm.so", "lib/modules")}


def runner_identity():
    """Guest runner identity, not a claim about the physical host."""
    import socket
    fields = {"runner_name": os.environ.get("RUNNER_NAME"),
              "runner_os": os.environ.get("RUNNER_OS"), "runner_arch": os.environ.get("RUNNER_ARCH"),
              "hostname": socket.gethostname(),
              "boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip()}
    if any(type(value) is not str or not 1 <= len(value) <= 256 for value in fields.values()):
        raise ValueError("missing original measurement runner identity")
    return hashlib.sha256(json.dumps(fields, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def shard_receipt(directory, campaign, shard, runner):
    identity, campaign_sha = campaign
    return {"schema": 1, "campaign_sha256": campaign_sha, "shard": shard,
            "runner_sha256_before": runner, "runner_sha256_after": runner,
            "jdk_before": identity["jdk"], "jdk_after": identity["jdk"],
            "jars_before": identity["jars"], "jars_after": identity["jars"],
            "schedule_sha256": digest(directory / "paired-schedule.json"),
            "execution_sha256": digest(directory / "paired-executions.jsonl")}


def verify_shard_receipt(directory, campaign, shard):
    receipt = read_json(directory / "shard-receipt.json")
    token = receipt.get("runner_sha256_before")
    if (type(token) is not str or not re.fullmatch(r"[a-f0-9]{64}", token)
            or receipt != shard_receipt(directory, campaign, shard, token)):
        raise ValueError("shard JDK, executable, runner or execution receipt differs")
    return token


def prepare_campaign(base, candidate, directory, *, java_home, run_id, run_attempt,
                     candidate_sha, base_sha, event_head_sha, event_base_sha, shards):
    """Seal the exact pair of once-built executable JARs and full case roster."""
    hashes = read_harness_hashes(directory)
    java = str(Path(java_home) / "bin/java")
    cases = []
    for role, jar in (("base", base), ("candidate", candidate)):
        if digest(jar) != hashes[role + ".jar"]:
            raise ValueError("original executable differs from published SHA-256")
        listing = subprocess.check_output(command_prefix(java, jar) + ["-lp"], text=True, timeout=30)
        with (directory / (role + ".cases.txt")).open("x") as stream:
            stream.write(listing)
        cases.append(parse_listing(listing))
    if cases[0] != cases[1] or len(cases[0]) != CASE_COUNT:
        raise ValueError("base and candidate do not share the exact complete original cases")
    partition(schedule(cases[0]), shards, 0)
    write_json(directory / "campaign.json", {"schema": 1, "run_id": run_id, "run_attempt": run_attempt,
        "candidate_sha": candidate_sha, "base_sha": base_sha, "event_head_sha": event_head_sha,
        "event_base_sha": event_base_sha, "shards": shards, "jars": hashes,
        "jdk": jdk_hashes(java_home), "cases": cases[0]})
    return campaign_identity(directory)


def reconstruct(directory, expected_count=CASE_COUNT, *, qualify=True, campaign=None, shard=None):
    manifest = read_json(directory / "paired-schedule.json")
    cases = parse_listing((directory / "base.cases.txt").read_text())
    other = parse_listing((directory / "candidate.cases.txt").read_text())
    hashes = read_harness_hashes(directory)
    cpu = manifest["cpu"]
    entries = schedule(cases)
    expected = {"schema": 1, "cpu": cpu, "jars": hashes, "cases": cases, "schedule": entries}
    if campaign is not None:
        identity, campaign_sha = campaign
        entries = partition(entries, identity["shards"], shard)
        expected = {"schema": 2, "campaign_sha256": campaign_sha, "shard": shard,
                    "shards": identity["shards"], "cpu": cpu, "jars": hashes,
                    "cases": cases, "schedule": entries}
        if cases != identity["cases"] or hashes != identity["jars"]:
            raise ValueError("shard campaign roster or executable differs")
    if (cases != other or len(cases) != expected_count or type(cpu) is not int or cpu < 0
            or manifest != expected):
        raise ValueError("paired JMH schedule differs from the complete original cohort")
    completed = read_lines(directory / "paired-executions.jsonl")
    if len(completed) != len(entries):
        raise ValueError("incomplete or repeated paired JMH fork execution")
    grouped = {phase: [] for phase in PHASES}
    previous_end = 0
    placement = None
    forks = directory / "forks"
    expected_files = set()
    for entry, receipt in zip(entries, completed, strict=True):
        stem = entry["id"]
        role = entry["phase"].split("-", 1)[1]
        result = forks / (stem + ".json")
        evidence = forks / (stem + ".resources.jsonl")
        expected_files.update((result.name, evidence.name))
        begin, end = receipt["begin_ns"], receipt["end_ns"]
        if (receipt["id"] != stem or receipt["status"] != 0 or type(begin) is not int or type(end) is not int
                or not previous_end <= begin < end or receipt["result_sha256"] != digest(result)
                or receipt["receipt_sha256"] != digest(evidence)):
            raise ValueError("wrong, duplicate, failed or incomplete paired JMH receipt")
        previous_end = end
        observed_placement = validate_receipt(evidence, entry, hashes[role + ".jar"], cpu, begin, end, qualify=qualify)
        if placement is not None and observed_placement != placement:
            raise ValueError("paired JMH collector or measurement topology changed during the campaign")
        placement = observed_placement
        grouped[entry["phase"]].append(exact_row(result, cases[entry["case"]]))
    if {item.name for item in forks.iterdir()} != expected_files:
        raise ValueError("unexpected or unrecorded JMH fork file")
    return hashes, grouped


def reconstruct_campaign(directory, *, qualify=True):
    """Validate independent per-runner chronology, then restore original global order."""
    campaign = campaign_identity(directory)
    identity, _ = campaign
    root = directory / "shards"
    names = {f"shard-{index}" for index in range(identity["shards"])}
    if {item.name for item in root.iterdir()} != names or any((root / name).is_symlink() or not (root / name).is_dir() for name in names):
        raise ValueError("missing, extra or duplicate JMH shard")
    grouped = {phase: {} for phase in PHASES}
    runners = set()
    for index in range(identity["shards"]):
        shard = root / f"shard-{index}"
        runner = verify_shard_receipt(shard, campaign, index)
        if runner in runners:
            raise ValueError("two JMH shards used the same observed guest runner")
        runners.add(runner)
        hashes, local = reconstruct(shard, qualify=qualify, campaign=campaign, shard=index)
        if hashes != identity["jars"]:
            raise ValueError("wrong JMH shard executable")
        case_indices = range(index, CASE_COUNT, identity["shards"])
        for phase, rows in local.items():
            for case_index, row in zip(case_indices, rows, strict=True):
                if case_index in grouped[phase]:
                    raise ValueError("duplicate original global case")
                grouped[phase][case_index] = row
    expected = set(range(CASE_COUNT))
    if any(set(rows) != expected for rows in grouped.values()):
        raise ValueError("missing original global case")
    return identity["jars"], {phase: [rows[i] for i in range(CASE_COUNT)] for phase, rows in grouped.items()}


def aggregate(directory):
    # Preserve ability to record point estimates with incomplete telemetry;
    # strict qualification independently applies qualify=True to every shard.
    _, grouped = reconstruct_campaign(directory, qualify=False)
    for phase, rows in grouped.items():
        write_json(directory / (phase + ".json"), rows)
    write_json(directory / "base.json", POOL.pool(directory / "phase1-base.json", directory / "phase4-base.json"))
    write_json(directory / "candidate.json", POOL.pool(directory / "phase2-candidate.json", directory / "phase3-candidate.json"))


def validate(directory, base, candidate, *, require_campaign=False):
    if require_campaign and not (directory / "campaign.json").is_file():
        raise ValueError("mandatory exact sharded campaign receipt missing")
    hashes, grouped = (reconstruct_campaign(directory) if (directory / "campaign.json").is_file()
                       else reconstruct(directory))
    for phase, rows in grouped.items():
        if read_json(directory / (phase + ".json")) != rows:
            raise ValueError("pooled phase differs from complete original paired forks")
    if (read_json(base) != POOL.pool(directory / "phase1-base.json", directory / "phase4-base.json")
            or read_json(candidate) != POOL.pool(directory / "phase2-candidate.json",
                                                directory / "phase3-candidate.json")):
        raise ValueError("comparison scores differ from complete paired original forks")
    return hashes["base.jar"], hashes["candidate.jar"]


def run(base, candidate, directory, cpu, java="java", expected_count=CASE_COUNT, *, campaign=None, shard=None):
    if cpu not in os.sched_getaffinity(0):
        raise ValueError("measurement CPU unavailable")
    hashes = read_harness_hashes(directory)
    jars = {"base": base, "candidate": candidate}
    listings = {}
    for role, jar in jars.items():
        if digest(jar) != hashes[role + ".jar"]:
            raise ValueError("original executable differs from published SHA-256")
        listing = subprocess.check_output(command_prefix(java, jar) + ["-lp"], text=True, timeout=30)
        with (directory / (role + ".cases.txt")).open("x") as stream:
            stream.write(listing)
        listings[role] = parse_listing(listing)
    cases = listings["base"]
    if cases != listings["candidate"] or len(cases) != expected_count:
        raise ValueError("base and candidate do not share the exact complete original cases")
    entries = schedule(cases)
    manifest = {"schema": 1, "cpu": cpu, "jars": hashes, "cases": cases, "schedule": entries}
    if campaign is not None:
        identity, campaign_sha = campaign
        if cases != identity["cases"] or hashes != identity["jars"]:
            raise ValueError("shard differs from exact producer case roster or jars")
        entries = partition(entries, identity["shards"], shard)
        manifest = {"schema": 2, "campaign_sha256": campaign_sha, "shard": shard,
                    "shards": identity["shards"], "cpu": cpu, "jars": hashes,
                    "cases": cases, "schedule": entries}
    write_json(directory / "paired-schedule.json", manifest)
    forks = directory / "forks"
    forks.mkdir()
    with (directory / "paired-executions.jsonl").open("x") as journal:
        for entry in entries:
            role = entry["phase"].split("-", 1)[1]
            stem = entry["id"]
            jar = jars[role]
            result = forks / (stem + ".json")
            receipt = forks / (stem + ".resources.jsonl")
            command = [sys.executable, "-B", str(SCRIPT / "record-jmh-resources.py"),
                       "--phase", entry["phase"], "--case-id", stem, "--cpu", str(cpu),
                       "--jar", str(jar), "--receipt", str(receipt), "--"]
            begin = time.monotonic_ns()
            status = subprocess.run(command + case_command(java, jar, cases[entry["case"]], result)).returncode
            end = time.monotonic_ns()
            event = {"id": stem, "status": status, "begin_ns": begin, "end_ns": end,
                     "result_sha256": digest(result) if result.is_file() else None,
                     "receipt_sha256": digest(receipt) if receipt.is_file() else None}
            print(json.dumps(event), file=journal, flush=True)
            if status:
                raise ValueError(f"{stem}: original JMH fork failed; no repeat")
            exact_row(result, cases[entry["case"]])
    # Preserve the original regression comparison even with missing guest
    # telemetry. Qualification independently reconstructs with qualify=True.
    _, grouped = reconstruct(directory, expected_count, qualify=False, campaign=campaign, shard=shard)
    for phase, rows in grouped.items():
        write_json(directory / (phase + ".json"), rows)


def require_campaign_run(identity, args):
    checks = {"run_id": args.run_id, "run_attempt": args.run_attempt,
              "candidate_sha": args.candidate_sha, "base_sha": args.base_sha,
              "event_head_sha": args.event_head_sha, "event_base_sha": args.event_base_sha}
    if any(value is None or identity[key] != value for key, value in checks.items()):
        raise ValueError("campaign differs from exact current run or source revision")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--prepare-campaign", action="store_true")
    mode.add_argument("--aggregate-campaign", action="store_true")
    mode.add_argument("--campaign-dir", type=Path)
    p.add_argument("--base", type=Path)
    p.add_argument("--candidate", type=Path)
    p.add_argument("--evidence-dir", type=Path, required=True)
    p.add_argument("--cpu", type=int)
    p.add_argument("--shards", type=int)
    p.add_argument("--shard-index", type=int)
    p.add_argument("--java-home", type=Path)
    for key in ("run-id", "run-attempt", "candidate-sha", "base-sha", "event-head-sha", "event-base-sha"):
        p.add_argument("--" + key)
    args = p.parse_args()
    try:
        if args.prepare_campaign:
            if None in (args.base, args.candidate, args.java_home, args.shards):
                raise ValueError("missing original campaign producer input")
            identity, _ = prepare_campaign(args.base, args.candidate, args.evidence_dir,
                java_home=args.java_home, run_id=args.run_id, run_attempt=args.run_attempt,
                candidate_sha=args.candidate_sha, base_sha=args.base_sha,
                event_head_sha=args.event_head_sha, event_base_sha=args.event_base_sha, shards=args.shards)
            require_campaign_run(identity, args)
        elif args.aggregate_campaign:
            identity, _ = campaign_identity(args.evidence_dir)
            require_campaign_run(identity, args)
            aggregate(args.evidence_dir)
        elif args.campaign_dir:
            if None in (args.base, args.candidate, args.cpu, args.java_home, args.shard_index):
                raise ValueError("missing original campaign consumer input")
            campaign = campaign_identity(args.campaign_dir)
            identity, _ = campaign
            require_campaign_run(identity, args)
            original_runner = runner_identity()
            if jdk_hashes(args.java_home) != identity["jdk"]:
                raise ValueError("shard JDK bytes differ from exact producer")
            # Local evidence retains only the immutable producer hash receipt,
            # never a substitute executable. run verifies both actual bytes/listings.
            args.evidence_dir.mkdir(parents=True, exist_ok=True)
            with (args.evidence_dir / "harness-sha256.txt").open("xb") as output:
                output.write((args.campaign_dir / "harness-sha256.txt").read_bytes())
            run(args.base, args.candidate, args.evidence_dir, args.cpu,
                java=str(args.java_home / "bin/java"), campaign=campaign, shard=args.shard_index)
            if (runner_identity() != original_runner or jdk_hashes(args.java_home) != identity["jdk"]
                    or {role + ".jar": digest(jar) for role, jar in (("base", args.base), ("candidate", args.candidate))} != identity["jars"]):
                raise ValueError("shard original runner, JDK or executable changed")
            write_json(args.evidence_dir / "shard-receipt.json",
                       shard_receipt(args.evidence_dir, campaign, args.shard_index, original_runner))
        else:
            if None in (args.base, args.candidate, args.cpu):
                raise ValueError("missing original paired campaign inputs")
            run(args.base, args.candidate, args.evidence_dir, args.cpu)
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as failure:
        p.exit(2, f"Paired JMH cohort: {failure}\n")


if __name__ == "__main__":
    main()
