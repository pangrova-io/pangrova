"""Roll up exact FILE receipts across bounded shards; this is not a production certificate."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import tempfile

from compare_multimodal_file_benchmarks import _verify, _MAX_REPORT_BYTES
from multimodal_file_read_benchmark import _MAX_MANIFEST_BYTES, _parse_request_items, strict_object

_TIERS = {"initial": (10**12, 10**6, 8), "expansion": (10**13, 10**7, 32),
          "target": (10**14, 10**8, 128), "petabyte": (10**15, None, None)}
_MAX_INDEX_LINE = 16 * 1024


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


def aggregate(index, *, build_reference, cache_observation, tier, scratch):
    if (not re.fullmatch("[0-9a-f]{40}", build_reference)
            or cache_observation not in ("initial", "repeated") or tier not in _TIERS):
        raise ValueError("Require exact revision, cache observation and plan tier")
    db = sqlite3.connect(scratch)
    try:
        db.executescript("""
            CREATE TABLE objects(object TEXT PRIMARY KEY, total INTEGER NOT NULL, metadata TEXT NOT NULL);
            CREATE TABLE intervals(object TEXT, start INTEGER, stop INTEGER, digest TEXT,
                PRIMARY KEY(object,start,stop));
            CREATE TABLE samples(id TEXT PRIMARY KEY, object TEXT NOT NULL, start INTEGER NOT NULL, stop INTEGER NOT NULL);
            CREATE TABLE processes(run TEXT PRIMARY KEY, host TEXT, pid INTEGER, start INTEGER, stop INTEGER);
            CREATE INDEX process_pid_time ON processes(host,pid,start,stop);
        """)
        digest = hashlib.sha256()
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
                jobs = _parse_request_items(manifest)
                verified = _verify(jobs, report, cache_observation)
                if report["build_reference"] != build_reference:
                    raise ValueError("Campaign source revisions differ")
                observation = _observe(report)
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
                    for name, (checkpoint, expected_hash) in jobs.items():
                        version = checkpoint.version
                        canonical = version.to_dict()
                        identity = _sha(_canonical([canonical["location"], canonical["version"]]))
                        metadata = _sha(_canonical(canonical))
                        db.execute("INSERT OR IGNORE INTO objects VALUES (?,?,?)", (identity, version.size, metadata))
                        if db.execute("SELECT metadata FROM objects WHERE object=?", (identity,)).fetchone()[0] != metadata:
                            raise ValueError("Conflicting metadata for the same logical object version")
                        start, stop = checkpoint.start, checkpoint.stop
                        db.execute("INSERT INTO samples VALUES (?,?,?,?)", (name, identity, start, stop))
                        db.execute("INSERT OR IGNORE INTO intervals VALUES (?,?,?,?)",
                                   (identity, start, stop, expected_hash))
                        if db.execute("SELECT digest FROM intervals WHERE object=? AND start=? AND stop=?",
                                      (identity, start, stop)).fetchone()[0] != expected_hash:
                            raise ValueError("Conflicting independent digests for a repeated exact range")
                except sqlite3.IntegrityError as exc:
                    raise ValueError("Duplicate sample ID or replayed process receipt") from exc
                digest.update(_canonical([manifest_hash, report_hash]) + b"\n")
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
        return {"contract": "observed-file-campaign-v1", "status": "observed-file-evidence-only",
                "build_reference": build_reference, "cache_observation": cache_observation,
                "tier": tier, "target": {"bytes": target_bytes, "samples": target_samples,
                                         "concurrent_readers": target_processes},
                "ordered_input_sha256": digest.hexdigest(), "shards": shards,
                "distinct_sample_ids": count("samples"), "distinct_exact_ranges": count("intervals"),
                "logical_object_versions": count("objects"), "fully_covered_logical_versions": full_objects,
                "fully_covered_logical_bytes": full_bytes, "distinct_covered_logical_bytes": covered,
                "total_verified_read_bytes": read_bytes, "worker_requests": requests,
                "observed_reader_processes": count("processes"), "observed_host_fingerprints": host_count,
                "maximum_wall_clock_overlap": maximum,
                "not_proved": ["physical storage bytes, representation aliasing and independent corpus membership",
                               "attested independent physical hosts, synchronized clocks or GPU consumer readiness",
                               "real cloud backends, SQL/Flight, resource budgets and fault recovery",
                               "24h/72h soak, 7-day shadow, upgrade rollback or production acceptance"]}
    finally:
        db.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--index", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--build-reference", required=True)
    parser.add_argument("--cache-observation", required=True, choices=("initial", "repeated"))
    parser.add_argument("--tier", required=True, choices=tuple(_TIERS))
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="pangrova-file-campaign-") as directory:
        result = aggregate(args.index, build_reference=args.build_reference,
                           cache_observation=args.cache_observation, tier=args.tier,
                           scratch=Path(directory) / "ledger.sqlite")
    payload = _canonical(result) + b"\n"
    fd = os.open(args.report, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as stream:
        stream.write(payload)
        stream.flush()
        os.fsync(stream.fileno())
    print(f"Verified observed FILE campaign receipts (report SHA-256: {_sha(payload)}); "
          "production acceptance remains separate")


if __name__ == "__main__":
    main()
