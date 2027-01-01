"""Roll up exact FILE receipts across bounded shards; this is not a production certificate."""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import tempfile

from compare_multimodal_file_benchmarks import _verify, _MAX_REPORT_BYTES
from multimodal_file_read_benchmark import (
    _MAX_MANIFEST_BYTES, _MAX_WINDOW_BYTES, parse_manifest, source_unchanged_digest, strict_object,
)

_TIERS = {"initial": (10**12, 10**6, 8), "expansion": (10**13, 10**7, 32),
          "target": (10**14, 10**8, 128), "petabyte": (10**15, None, None)}
_MAX_INDEX_LINE = 16 * 1024
_NS = 1_000_000_000
_OBSERVED_WINDOWS = {"24h": 24*3600, "72h": 72*3600, "7d-window": 7*24*3600}
_MAX_PLAN_BYTES = 64 * 1024


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _sha(value):
    return hashlib.sha256(value).hexdigest()


def _load(path, maximum):
    with path.open("rb") as stream:
        raw = stream.read(maximum + 1)
    if len(raw) > maximum:
        raise ValueError("Campaign shard exceeds bounded FILE input size")
    return json.loads(raw, object_pairs_hook=strict_object), _sha(raw)


def _shard_path(index, relative):
    root = index.parent.resolve()
    path = (root / relative).resolve()
    if not path.is_relative_to(root) or not path.is_file():
        raise ValueError("Campaign shards must remain beneath the private index directory")
    return path


def _observe(report):
    value = report.get("process_observation")
    if (type(value) is not dict or set(value) != {
            "run_id", "host_sha256", "pid", "started_wall_ns", "finished_wall_ns"}
            or type(value["run_id"]) is not str or not re.fullmatch("[0-9a-f]{32}", value["run_id"])
            or type(value["host_sha256"]) is not str or not re.fullmatch("[0-9a-f]{64}", value["host_sha256"])
            or any(type(value[name]) is not int or not 0 < value[name] < 2**63 for name in
                   ("pid", "started_wall_ns", "finished_wall_ns"))
            or value["finished_wall_ns"] - value["started_wall_ns"] < report["elapsed_ns"]):
        raise ValueError("Missing or inconsistent process observation")
    return value


def _coverage(db):
    # Count only covered logical byte intervals of a version. Full object size for
    # sparse or partial reads is not credited as verified storage, nor is overlap.
    rows = db.execute("SELECT object, total, start, stop FROM intervals JOIN objects USING(object) "
                      "ORDER BY object, start, stop")
    last = None
    size = covered = complete = complete_bytes = covered_bytes = end = 0
    for identity, total, start, stop in rows:
        if identity != last:
            if last is not None:
                complete += int(covered == size)
                complete_bytes += size if covered == size else 0
                covered_bytes += covered
            last, size, covered, end = identity, total, 0, 0
        covered += max(0, stop - max(start, end))
        end = max(end, stop)
    if last is not None:
        complete += int(covered == size)
        complete_bytes += size if covered == size else 0
        covered_bytes += covered
    return complete, complete_bytes, covered_bytes


def validate_plan(plan, *, tier, build_reference, cache_observation):
    """Require independent predeclared inputs; never certify physical production."""
    fields = {"contract", "profile", "tier", "build_reference", "cache_observation",
              "ordered_manifest_sha256", "window_bytes", "parallelism", "client_platform",
              "start_wall_ns", "stop_wall_ns",
              "maximum_under_target_ns", "maximum_completion_gap_ns", "minimum_host_fingerprints",
              "maximum_envelope_overhead_ns", "maximum_first_byte_p99_ns",
              "maximum_completion_p99_ns", "maximum_requests_per_sample",
              "minimum_samples_per_second", "minimum_mib_per_second"}
    if tier == "petabyte":
        fields |= {"minimum_distinct_samples", "minimum_concurrent_readers"}
    if (type(plan) is not dict or set(plan) != fields
            or plan["contract"] != "observed-file-campaign-plan-v1"
            or plan["tier"] != tier or plan["build_reference"] != build_reference
            or plan["cache_observation"] != cache_observation
            or plan["profile"] not in _OBSERVED_WINDOWS
            or type(plan["ordered_manifest_sha256"]) is not str
            or not re.fullmatch("[0-9a-f]{64}", plan["ordered_manifest_sha256"])):
        raise ValueError("Invalid or mismatched independent observation plan")
    if (type(plan["window_bytes"]) is not int or not 1 <= plan["window_bytes"] <= _MAX_WINDOW_BYTES
            or type(plan["parallelism"]) is not int or not 1 <= plan["parallelism"] <= 128
            or type(plan["client_platform"]) is not str
            or not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", plan["client_platform"])):
        raise ValueError("Invalid independently approved FILE read configuration")
    integers = ("start_wall_ns", "stop_wall_ns", "maximum_under_target_ns", "maximum_completion_gap_ns",
                "minimum_host_fingerprints", "maximum_envelope_overhead_ns",
                "maximum_first_byte_p99_ns", "maximum_completion_p99_ns")
    if any(type(plan[key]) is not int or not 0 <= plan[key] < 2**63 for key in integers):
        raise ValueError("Observation bounds must be exact nonnegative integers")
    duration = plan["stop_wall_ns"] - plan["start_wall_ns"]
    required_duration = _OBSERVED_WINDOWS[plan["profile"]] * _NS
    if (plan["start_wall_ns"] <= 0
            or not required_duration <= duration <= required_duration + plan["maximum_under_target_ns"]
            or plan["maximum_under_target_ns"] > 300*_NS
            or not 0 < plan["maximum_completion_gap_ns"] <= 300*_NS
            or plan["maximum_envelope_overhead_ns"] > 60*_NS
            or plan["minimum_host_fingerprints"] < 2
            or plan["maximum_first_byte_p99_ns"] <= 0 or plan["maximum_completion_p99_ns"] <= 0):
        raise ValueError("Observation window, host or latency bounds do not qualify")
    for key in ("maximum_requests_per_sample", "minimum_samples_per_second", "minimum_mib_per_second"):
        value = plan[key]
        if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
            raise ValueError("Observation rate limits must be finite and positive")
    if tier == "petabyte" and any(type(plan[key]) is not int or not 0 < plan[key] < 2**63
                                  for key in ("minimum_distinct_samples", "minimum_concurrent_readers")):
        raise ValueError("PB observation requires independent sample/readers targets")
    target = _TIERS[tier]
    if tier == "petabyte":
        target = (target[0], plan["minimum_distinct_samples"], plan["minimum_concurrent_readers"])
    if plan["minimum_host_fingerprints"] > target[2]:
        raise ValueError("Minimum host fingerprints exceed concurrent reader target")
    return target


def merge_active_reads(db):
    """One process counts once even when its verified reads overlap in threads."""
    db.execute("CREATE TABLE active_reads(run TEXT, start INTEGER, stop INTEGER)")
    db.execute("CREATE INDEX IF NOT EXISTS sample_intervals ON samples(run, observed_start_ns, observed_finish_ns)")
    current = None
    start = stop = 0
    for run, begin, end in db.execute(
            "SELECT run, observed_start_ns, observed_finish_ns FROM samples ORDER BY run, observed_start_ns, observed_finish_ns"):
        if begin is None or end is None or begin >= end:
            raise ValueError("Missing measured FILE read interval")
        if current != run or begin > stop:
            if current is not None:
                db.execute("INSERT INTO active_reads VALUES (?,?,?)", (current, start, stop))
            current, start, stop = run, begin, end
        else:
            stop = max(stop, end)
    if current is not None:
        db.execute("INSERT INTO active_reads VALUES (?,?,?)", (current, start, stop))


def envelope_coverage(db, *, start, stop, readers, hosts):
    """Coverage by measured FILE read intervals, not whole-process idle envelopes."""

    active = {}
    active_readers = covered = longest_gap = gap = 0
    cursor = start
    # Only intervals wholly inside the declared window are admitted.
    # Group by time and host: zero-length ties cannot create artificial overlap.
    events = db.execute("""
        SELECT stamp, host, SUM(delta) FROM (
            SELECT ar.start AS stamp, p.host, 1 AS delta FROM active_reads ar JOIN processes p USING(run)
            UNION ALL
            SELECT ar.stop, p.host, -1 FROM active_reads ar JOIN processes p USING(run)
        ) GROUP BY stamp, host ORDER BY stamp, host
    """)
    def account(end):
        nonlocal cursor, covered, longest_gap, gap
        span = end - cursor
        if span < 0:
            raise ValueError("Process observation outside predeclared window")
        if span:
            if active_readers >= readers and len(active) >= hosts:
                covered += span
                gap = 0
            else:
                gap += span
                longest_gap = max(longest_gap, gap)
        cursor = end
    for stamp, host, delta in events:
        if not start <= stamp <= stop:
            raise ValueError("Process observation outside predeclared window")
        account(stamp)
        active_readers += delta
        count = active.get(host, 0) + delta
        if count < 0 or active_readers < 0:
            raise ValueError("Invalid process observation envelope")
        if count:
            active[host] = count
        else:
            active.pop(host, None)
    account(stop)
    if active or active_readers:
        raise ValueError("Unclosed process observation")
    return {"target_active_read_interval_ns": covered, "under_target_ns": stop-start-covered,
            "longest_under_target_ns": longest_gap}


def observed_percentile(db, predicate, percentile, count):
    # Conservative nearest rank, never allocate all latency values in Python.
    if predicate not in ("first_byte_ns", "elapsed_ns") or not 1 <= percentile <= 100 or count <= 0:
        raise ValueError("Invalid latency observation")
    rank = (percentile*count+99)//100
    return db.execute(f"SELECT {predicate} FROM samples ORDER BY {predicate} LIMIT 1 OFFSET ?",
                      (rank-1,)).fetchone()[0]


def exact_measurement_times(report, observation):
    timing = report.get("measurement_timing")
    if (type(timing) is not dict or set(timing) != {"wall_origin_ns", "sample_time_offsets"}
            or type(timing["wall_origin_ns"]) is not int
            or timing["wall_origin_ns"] < observation["started_wall_ns"]
            or timing["wall_origin_ns"] + report["elapsed_ns"] > observation["finished_wall_ns"]
            or type(timing["sample_time_offsets"]) is not list
            or len(timing["sample_time_offsets"]) != len(report["samples"])):
        raise ValueError("Missing or inconsistent measured FILE read timing")
    origin = timing["wall_origin_ns"]
    times = []
    for sample, row in zip(report["samples"], timing["sample_time_offsets"]):
        if (type(row) is not dict or set(row) != {"id", "started_offset_ns", "finished_offset_ns"}
                or row["id"] != sample["id"]
                or type(row["started_offset_ns"]) is not int or type(row["finished_offset_ns"]) is not int
                or not 0 <= row["started_offset_ns"] < row["finished_offset_ns"] <= report["elapsed_ns"]
                or row["finished_offset_ns"] - row["started_offset_ns"] != sample["elapsed_ns"]):
            raise ValueError("Measured sample timing differs from exact read receipt")
        times.append((origin + row["started_offset_ns"], origin + row["finished_offset_ns"]))
    return times


def maximum_completion_gap(db, start, stop):
    cursor = start
    gap = 0
    for (stamp,) in db.execute("SELECT observed_finish_ns FROM samples ORDER BY observed_finish_ns"):
        if stamp is None or not cursor <= stamp <= stop:
            raise ValueError("Missing or out-of-window measured FILE completion timestamp")
        gap = max(gap, stamp-cursor)
        cursor = stamp
    return max(gap,stop-cursor)


def check_observed_plan(db, report, plan, target):
    if report["ordered_manifest_sha256"] != plan["ordered_manifest_sha256"]:
        raise ValueError("Campaign differs from the independent ordered manifest roster")
    target_bytes, target_samples, target_readers = target
    merge_active_reads(db)
    observed = envelope_coverage(db, start=plan["start_wall_ns"], stop=plan["stop_wall_ns"],
                                 readers=target_readers, hosts=plan["minimum_host_fingerprints"])
    db.execute("CREATE INDEX IF NOT EXISTS sample_finish ON samples(observed_finish_ns)")
    observed["maximum_completion_gap_ns"] = maximum_completion_gap(
        db, plan["start_wall_ns"], plan["stop_wall_ns"])
    duration_seconds = (plan["stop_wall_ns"] - plan["start_wall_ns"]) / _NS
    sample_count = report["distinct_sample_ids"]
    # Repeated aliases cannot inflate the qualified logical sample lower bound.
    distinct = min(sample_count, report["distinct_exact_ranges"])
    # SQL sorts the bounded persisted ledger using on-disk indices.
    db.execute("CREATE INDEX IF NOT EXISTS sample_elapsed ON samples(elapsed_ns)")
    db.execute("CREATE INDEX IF NOT EXISTS sample_first ON samples(first_byte_ns)")
    observed.update({
        "distinct_sample_lower_bound": distinct,
        "verified_samples_per_second": distinct / duration_seconds,
        "verified_mib_per_second": report["total_verified_read_bytes"] / (duration_seconds * 1024**2),
        "requests_per_sample": report["worker_requests"] / sample_count,
        "first_byte_latency_ns": {f"p{p}": observed_percentile(db, "first_byte_ns", p, sample_count)
                                  for p in (50,95,99)},
        "completion_latency_ns": {f"p{p}": observed_percentile(db, "elapsed_ns", p, sample_count)
                                  for p in (50,95,99)},
    })
    checks = {
        "fully_covered_logical_bytes": report["fully_covered_logical_bytes"] >= target_bytes,
        "distinct_sample_lower_bound": distinct >= target_samples,
        "maximum_under_target_ns": observed["under_target_ns"] <= plan["maximum_under_target_ns"],
        "minimum_active_read_duration": observed["target_active_read_interval_ns"]
                                        >= _OBSERVED_WINDOWS[plan["profile"]]*_NS,
        "maximum_completion_gap_ns": observed["maximum_completion_gap_ns"] <= plan["maximum_completion_gap_ns"],
        "first_byte_p99": observed["first_byte_latency_ns"]["p99"] <= plan["maximum_first_byte_p99_ns"],
        "completion_p99": observed["completion_latency_ns"]["p99"] <= plan["maximum_completion_p99_ns"],
        "requests_per_sample": observed["requests_per_sample"] <= plan["maximum_requests_per_sample"],
        "samples_per_second": observed["verified_samples_per_second"] >= plan["minimum_samples_per_second"],
        "mib_per_second": observed["verified_mib_per_second"] >= plan["minimum_mib_per_second"],
    }
    return {"status": "passed-observed-logical-plan" if all(checks.values())
                      else "failed-observed-logical-plan",
            "profile": plan["profile"], "plan": plan, "target": {
                "logical_bytes": target_bytes, "distinct_samples": target_samples,
                "concurrent_reader_processes": target_readers}, "checks": checks, "observed": observed,
            "scope": "logical FILE receipts and monotonic read intervals mapped to untrusted wall clocks only"}


def aggregate(index, *, build_reference, cache_observation, tier, scratch, observation_plan=None):
    if (not re.fullmatch("[0-9a-f]{40}", build_reference)
            or cache_observation not in ("initial", "repeated") or tier not in _TIERS):
        raise ValueError("Require exact revision, cache observation and plan tier")
    target = None if observation_plan is None else validate_plan(
        observation_plan, tier=tier, build_reference=build_reference, cache_observation=cache_observation)
    db = sqlite3.connect(scratch)
    try:
        db.execute("PRAGMA temp_store=FILE")
        db.executescript("""
            CREATE TABLE objects(object TEXT PRIMARY KEY, total INTEGER NOT NULL, metadata TEXT NOT NULL);
            CREATE TABLE intervals(object TEXT, start INTEGER, stop INTEGER, digest TEXT,
                PRIMARY KEY(object,start,stop));
            CREATE TABLE samples(id TEXT PRIMARY KEY, object TEXT NOT NULL, start INTEGER NOT NULL, stop INTEGER NOT NULL,
                first_byte_ns INTEGER NOT NULL, elapsed_ns INTEGER NOT NULL,
                run TEXT NOT NULL, observed_start_ns INTEGER, observed_finish_ns INTEGER);
            CREATE TABLE processes(run TEXT PRIMARY KEY, host TEXT, pid INTEGER, start INTEGER, stop INTEGER);
            CREATE TABLE shards(sequence INTEGER PRIMARY KEY, run TEXT NOT NULL UNIQUE,
                manifest_path TEXT NOT NULL, report_path TEXT NOT NULL,
                manifest_sha256 TEXT NOT NULL, report_sha256 TEXT NOT NULL, request_set_sha256 TEXT NOT NULL);
            CREATE INDEX process_pid_time ON processes(host,pid,start,stop);
        """)
        digest = hashlib.sha256()
        manifest_digest = hashlib.sha256()
        shards = read_bytes = requests = 0
        with index.open("rb") as stream, db:
            while line := stream.readline(_MAX_INDEX_LINE + 1):
                if len(line) > _MAX_INDEX_LINE:
                    raise ValueError("Campaign index line exceeds 16 KiB")
                entry = json.loads(line, object_pairs_hook=strict_object)
                if (type(entry) is not dict or set(entry) != {"manifest", "report"}
                        or any(type(x) is not str or not x or Path(x).is_absolute() or ".." in Path(x).parts
                               for x in entry.values())):
                    raise ValueError("Each campaign index row requires two relative shard paths")
                manifest, manifest_hash = _load(_shard_path(index, entry["manifest"]), _MAX_MANIFEST_BYTES)
                report, report_hash = _load(_shard_path(index, entry["report"]), _MAX_REPORT_BYTES)
                jobs, manifest_metadata = parse_manifest(manifest)
                declared = manifest_metadata.get("source_unchanged_sha256")
                if declared is not None and declared != source_unchanged_digest(jobs):
                    raise ValueError("Campaign manifest source-unchanged digest differs from its exact source roster")
                verified = _verify(jobs, report, cache_observation)
                if report["build_reference"] != build_reference:
                    raise ValueError("Campaign source revisions differ")
                observation = _observe(report)
                times = [(None,None)] * len(jobs)
                if observation_plan is not None:
                    if any(report[key] != observation_plan[key]
                           for key in ("window_bytes", "parallelism", "client_platform")):
                        raise ValueError("FILE report configuration differs from the independent observation plan")
                    times = exact_measurement_times(report, observation)
                    if (observation["started_wall_ns"] < observation_plan["start_wall_ns"]
                            or observation["finished_wall_ns"] > observation_plan["stop_wall_ns"]
                            or observation["finished_wall_ns"] - observation["started_wall_ns"]
                            - report["elapsed_ns"] > observation_plan["maximum_envelope_overhead_ns"]):
                        raise ValueError("Process envelope outside predeclared time/overhead bound")
                if db.execute("SELECT 1 FROM processes WHERE run=?", (observation["run_id"],)).fetchone():
                    raise ValueError("Duplicate sample ID or replayed process receipt")
                if db.execute("SELECT 1 FROM processes WHERE host=? AND pid=? AND start<? AND stop>? LIMIT 1",
                              (observation["host_sha256"], observation["pid"], observation["finished_wall_ns"],
                               observation["started_wall_ns"])).fetchone():
                    raise ValueError("Overlapping observation of the same host and process ID")
                try:
                    db.execute("INSERT INTO processes VALUES (?,?,?,?,?)", (observation["run_id"],
                        observation["host_sha256"], observation["pid"], observation["started_wall_ns"],
                        observation["finished_wall_ns"]))
                    db.execute("INSERT INTO shards VALUES (?,?,?,?,?,?,?)",
                               (shards, observation["run_id"], entry["manifest"], entry["report"],
                                manifest_hash, report_hash, report["request_set_sha256"]))
                    for (name, (checkpoint, expected_hash)), sample, timing in zip(jobs.items(), report["samples"], times):
                        version = checkpoint.version
                        canonical = version.to_dict()
                        identity = _sha(_canonical([canonical["location"], canonical["version"]]))
                        metadata = _sha(_canonical(canonical))
                        db.execute("INSERT OR IGNORE INTO objects VALUES (?,?,?)", (identity, version.size, metadata))
                        if db.execute("SELECT metadata FROM objects WHERE object=?", (identity,)).fetchone()[0] != metadata:
                            raise ValueError("Conflicting metadata for the same logical object version")
                        start, stop = checkpoint.start, checkpoint.stop
                        db.execute("INSERT INTO samples VALUES (?,?,?,?,?,?,?,?,?)",
                                   (name, identity, start, stop, sample["first_byte_ns"], sample["elapsed_ns"],
                                    observation["run_id"], *timing))
                        db.execute("INSERT OR IGNORE INTO intervals VALUES (?,?,?,?)",
                                   (identity, start, stop, expected_hash))
                        if db.execute("SELECT digest FROM intervals WHERE object=? AND start=? AND stop=?",
                                      (identity, start, stop)).fetchone()[0] != expected_hash:
                            raise ValueError("Conflicting independent digests for a repeated exact range")
                except sqlite3.IntegrityError as exc:
                    raise ValueError("Duplicate sample ID or replayed process receipt") from exc
                digest.update(_canonical([manifest_hash, report_hash]) + b"\n")
                manifest_digest.update(manifest_hash.encode("ascii") + b"\n")
                shards += 1
                read_bytes += verified["verified_bytes"]
                requests += verified["worker_requests"]
        if not shards:
            raise ValueError("Campaign requires at least one original verified shard")
        count = lambda table: db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        full_objects, full_bytes, covered = _coverage(db)
        host_count = db.execute("SELECT count(DISTINCT host) FROM processes").fetchone()[0]
        # Wall clocks are observational only. Ties close before they open.
        concurrent = maximum = 0
        for (delta, _) in db.execute("SELECT 1 AS delta,start AS stamp FROM processes UNION ALL "
                                   "SELECT -1,stop FROM processes ORDER BY stamp,delta"):
            concurrent += delta
            maximum = max(maximum, concurrent)
        target_bytes, target_samples, target_processes = _TIERS[tier]
        result = {"contract": "observed-file-campaign-v1", "status": "observed-file-evidence-only",
                "build_reference": build_reference, "cache_observation": cache_observation,
                "tier": tier, "target": {"bytes": target_bytes, "samples": target_samples,
                                         "concurrent_readers": target_processes},
                "ordered_input_sha256": digest.hexdigest(), "ordered_manifest_sha256": manifest_digest.hexdigest(), "shards": shards,
                "distinct_sample_ids": count("samples"), "distinct_exact_ranges": count("intervals"),
                "logical_object_versions": count("objects"), "fully_covered_logical_versions": full_objects,
                "fully_covered_logical_bytes": full_bytes, "distinct_covered_logical_bytes": covered,
                "total_verified_read_bytes": read_bytes, "worker_requests": requests,
                "observed_reader_processes": count("processes"), "observed_host_fingerprints": host_count,
                "maximum_wall_clock_overlap": maximum,
                "not_proved": ["physical storage bytes, representation aliasing and independent corpus membership",
                               "attested independent physical hosts, synchronized clocks or GPU consumer readiness",
                               "authentic host/process identity (untrusted reports may be forged)",
                               "real cloud backends, SQL/Flight, resource budgets and fault recovery",
                               "24h/72h soak, 7-day shadow, upgrade rollback or production acceptance"]}
        if observation_plan is not None:
            result["observation_plan_result"] = check_observed_plan(db, result, observation_plan, target)
        db.commit()
        return result
    finally:
        db.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--index", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--build-reference", required=True)
    parser.add_argument("--cache-observation", required=True, choices=("initial", "repeated"))
    parser.add_argument("--tier", required=True, choices=tuple(_TIERS))
    parser.add_argument("--observation-plan", type=Path,
                        help="Independent predeclared observed logical thresholds (not physical acceptance)")
    parser.add_argument("--ledger", type=Path,
                        help="New private persistent SQLite ledger; requires observation plan")
    args = parser.parse_args()
    plan = plan_digest = None
    if args.observation_plan is not None:
        plan, plan_digest = _load(args.observation_plan, _MAX_PLAN_BYTES)
        validate_plan(plan, tier=args.tier, build_reference=args.build_reference,
                      cache_observation=args.cache_observation)
    if args.ledger is not None:
        if args.observation_plan is None:
            parser.error("--ledger requires --observation-plan")
        if args.ledger.resolve() == args.report.resolve():
            parser.error("Ledger and report paths must be distinct")
    if args.report.exists() or args.report.is_symlink() or not args.report.parent.is_dir():
        parser.error("Use a new private report path")
    with tempfile.TemporaryDirectory(prefix="pangrova-file-campaign-") as directory:
        scratch = Path(directory) / "ledger.sqlite"
        if args.ledger is not None:
            fd = os.open(args.ledger, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            os.close(fd)
            scratch = args.ledger
        result = aggregate(args.index, build_reference=args.build_reference,
                           cache_observation=args.cache_observation, tier=args.tier,
                           scratch=scratch, observation_plan=plan)
        if plan_digest is not None:
            result["observation_plan_sha256"] = plan_digest
        if args.ledger is not None:
            digest = hashlib.sha256()
            with scratch.open("rb") as stream:
                while block := stream.read(1024*1024):
                    digest.update(block)
            result["persistent_ledger_sha256"] = digest.hexdigest()
    payload = _canonical(result) + b"\n"
    fd = os.open(args.report, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as stream:
        stream.write(payload)
        stream.flush()
        os.fsync(stream.fileno())
    print(f"Verified observed FILE campaign receipts (report SHA-256: {_sha(payload)}); "
          "production acceptance remains separate")
    if result.get("observation_plan_result", {}).get("status") == "failed-observed-logical-plan":
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
