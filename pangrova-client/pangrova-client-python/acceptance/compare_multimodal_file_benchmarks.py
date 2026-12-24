"""Compare genuine read receipts for the same FILE workload; never certify production scale."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re

from multimodal_file_read_benchmark import (
    _MAX_WINDOW_BYTES, _mc_latency, _parse_requests, request_set_digest, strict_object,
)


_MAX_REPORT_BYTES = 8 * 1024 * 1024


def _read(path):
    with path.open("rb") as source:
        content = source.read(_MAX_REPORT_BYTES + 1)
    if len(content) > _MAX_REPORT_BYTES:
        raise ValueError("FILE receipt exceeds 8 MiB")
    return json.loads(content, object_pairs_hook=strict_object)


def _positive_integer(value):
    return type(value) is int and value > 0


def _verify(jobs, report, phase):
    if (type(report) is not dict or report.get("contract") != "current-version-file-verified-read-v1"
            or report.get("cache_observation") != phase or report.get("request_set_sha256") != request_set_digest(jobs)
            or not _positive_integer(report.get("window_bytes")) or report["window_bytes"] > _MAX_WINDOW_BYTES
            or not _positive_integer(report.get("parallelism")) or report["parallelism"] > 128
            or type(report.get("build_reference")) is not str
            or not re.fullmatch("[0-9a-f]{40}", report["build_reference"])
            or type(report.get("client_platform")) is not str or not report["client_platform"]
            or not _positive_integer(report.get("elapsed_ns"))):
        raise ValueError("FILE receipt differs from the exact observed workload")
    rows = report.get("samples")
    if type(rows) is not list or len(rows) != len(jobs):
        raise ValueError("FILE receipt does not cover the complete independent request set")
    expected_rows = iter(jobs.items())
    requests = total = 0
    for row in rows:
        name, (cursor, _) = next(expected_rows)
        size = cursor.stop - cursor.start
        expected_requests = (size + report["window_bytes"] - 1) // report["window_bytes"]
        if (type(row) is not dict or set(row) != {"id", "bytes", "worker_requests", "first_byte_ns", "elapsed_ns"}
                or row["id"] != name or type(row["bytes"]) is not int or row["bytes"] != size
                or type(row["worker_requests"]) is not int or row["worker_requests"] != expected_requests
                or type(row["first_byte_ns"]) is not int or row["first_byte_ns"] < 0
                or type(row["elapsed_ns"]) is not int
                or not row["first_byte_ns"] <= row["elapsed_ns"] <= report["elapsed_ns"]):
            raise ValueError("FILE receipt has incorrect range, request count or elapsed observations")
        requests += expected_requests
        total += size
    if any(type(report.get(key)) is not int or report[key] != value for key, value in
           (("verified_samples", len(jobs)), ("verified_bytes", total), ("worker_requests", requests))):
        raise ValueError("FILE receipt totals differ from the complete verified roster")
    return {"p99_ns": _mc_latency(rows, "elapsed_ns")["p99_ns"], "verified_samples": len(rows),
            "verified_bytes": total, "elapsed_ns": report["elapsed_ns"], "worker_requests": requests,
            "first_byte": _mc_latency(rows, "first_byte_ns"), "completion": _mc_latency(rows, "elapsed_ns")}


def compare(jobs, initial, repeated, *, initial_p99_ns, repeated_p99_ns):
    """Validate the original independently supplied inventory and matched measurements."""
    if (not jobs or not _positive_integer(initial_p99_ns) or not _positive_integer(repeated_p99_ns)):
        raise ValueError("A nonempty exact roster and both independently set p99 limits are required")
    before = _verify(jobs, initial, "initial")
    after = _verify(jobs, repeated, "repeated")
    for key in ("window_bytes", "parallelism", "client_platform", "build_reference"):
        if initial[key] != repeated[key]:
            raise ValueError("FILE run configurations differ; no warm comparison is valid")
    if before["p99_ns"] > initial_p99_ns or after["p99_ns"] > repeated_p99_ns:
        raise ValueError("Observed FILE p99 exceeds the predeclared workload threshold")
    return {"status": "passed-observed-file-cohort", "contract": "matched-file-read-cohort-v1",
            "build_reference": initial["build_reference"], "request_set_sha256": request_set_digest(jobs),
            "initial": before, "repeated": after,
            "throughput_ratio_repeated_to_initial": before["elapsed_ns"] / after["elapsed_ns"],
            "not_proved": ["physical platform equality or actual provider cache state",
                           "independent reader processes or hosts and dataset cardinality",
                           "SQL and Flight behavior, live provider comparisons, publication/WAL telemetry",
                           "continuous soak, fault recovery, rollback or production acceptance"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--initial", type=Path, required=True)
    parser.add_argument("--repeated", type=Path, required=True)
    parser.add_argument("--initial-p99-ns", type=int, required=True)
    parser.add_argument("--repeated-p99-ns", type=int, required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    result = compare(_parse_requests(args.manifest), _read(args.initial), _read(args.repeated),
                     initial_p99_ns=args.initial_p99_ns, repeated_p99_ns=args.repeated_p99_ns)
    fd = os.open(args.report, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as output:
        json.dump(result, output, sort_keys=True)
        output.write("\n")
        output.flush()
        os.fsync(output.fileno())
    print("Verified matched FILE cohort; production acceptance is separate")


if __name__ == "__main__":
    main()
