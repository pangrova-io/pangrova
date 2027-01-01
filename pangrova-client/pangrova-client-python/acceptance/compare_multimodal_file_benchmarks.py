"""Compare genuine read receipts for the same FILE workload; never certify production scale."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re

from multimodal_file_read_benchmark import (
    _MAX_WINDOW_BYTES, _mc_latency, _PLACEMENT, _PROVIDER, _SHA256,
    read_manifest, request_set_digest, source_unchanged_digest, strict_object,
)


_MAX_REPORT_BYTES = 8 * 1024 * 1024
_METADATA_FIELDS = ("provider", "placement", "source_unchanged_sha256", "cold_fill_ns", "cold_fill_samples")
_OBSERVED_PROVIDERS = frozenset({"NONE", "LOCAL", "JUICEFS", "ALLUXIO"})
_PROVIDER_LABELS = frozenset({"LOCAL", "JUICEFS", "ALLUXIO"})


def _read(path):
    with path.open("rb") as source:
        content = source.read(_MAX_REPORT_BYTES + 1)
    if len(content) > _MAX_REPORT_BYTES:
        raise ValueError("FILE receipt exceeds 8 MiB")
    return json.loads(content, object_pairs_hook=strict_object)


def _positive_integer(value):
    return type(value) is int and value > 0


def _verify_manifest_source(jobs, metadata):
    declared = metadata.get("source_unchanged_sha256")
    if declared is not None and declared != source_unchanged_digest(jobs):
        raise ValueError("Manifest source-unchanged digest differs from its exact source roster")


def _verify(jobs, report, phase, *, require_metadata=False):
    if (type(report) is not dict or report.get("contract") != "current-version-file-verified-read-v1"
            or report.get("cache_observation") != phase
            or report.get("request_set_sha256") != request_set_digest(jobs)
            or not _positive_integer(report.get("window_bytes")) or report["window_bytes"] > _MAX_WINDOW_BYTES
            or not _positive_integer(report.get("parallelism")) or report["parallelism"] > 128
            or type(report.get("build_reference")) is not str
            or not re.fullmatch("[0-9a-f]{40}", report["build_reference"])
            or type(report.get("client_platform")) is not str or not report["client_platform"]
            or not _positive_integer(report.get("elapsed_ns"))):
        raise ValueError("FILE receipt differs from the exact observed workload")
    present = {field for field in _METADATA_FIELDS if field in report}
    if present and present != set(_METADATA_FIELDS):
        raise ValueError("FILE receipt has incomplete provider, placement, source or cold-fill metadata")
    extended = bool(present)
    if require_metadata and not extended:
        raise ValueError("FILE receipt lacks required provider, placement, source-unchanged and cold-fill fields")
    expected_source = source_unchanged_digest(jobs)
    if extended:
        provider = report["provider"]
        placement = report["placement"]
        if type(provider) is not str or provider not in _OBSERVED_PROVIDERS or _PROVIDER.fullmatch(provider) is None:
            raise ValueError("FILE receipt provider label is not one canonical observed provider")
        if type(placement) is not str or _PLACEMENT.fullmatch(placement) is None:
            raise ValueError("FILE receipt placement label is not one canonical observed placement")
        if type(report["source_unchanged_sha256"]) is not str or _SHA256.fullmatch(report["source_unchanged_sha256"]) is None:
            raise ValueError("FILE receipt source-unchanged digest is malformed")
        if report["source_unchanged_sha256"] != expected_source:
            raise ValueError("FILE receipt source-unchanged digest differs from the exact source roster")
        if (type(report["cold_fill_ns"]) is not int or report["cold_fill_ns"] < 0
                or type(report["cold_fill_samples"]) is not int or report["cold_fill_samples"] < 0):
            raise ValueError("FILE receipt cold-fill timing must be nonnegative integers")
        if provider == "NONE" and (report["cold_fill_ns"] != 0 or report["cold_fill_samples"] != 0):
            raise ValueError("Provider NONE receipt cannot claim a provider cold fill")
    else:
        provider, placement = "NONE", "worker-direct"
    rows = report.get("samples")
    if type(rows) is not list or len(rows) != len(jobs):
        raise ValueError("FILE receipt does not cover the complete independent request set")
    expected_rows = iter(jobs.items())
    requests = total = cold_total = filled = hits = 0
    base_fields = {"id", "bytes", "worker_requests", "first_byte_ns", "elapsed_ns"}
    row_fields = base_fields | ({"cache_hit", "cold_fill_ns"} if extended else set())
    for row in rows:
        name, (cursor, _) = next(expected_rows)
        size = cursor.stop - cursor.start
        windows = (size + report["window_bytes"] - 1) // report["window_bytes"]
        if (type(row) is not dict or set(row) != row_fields
                or row["id"] != name or type(row["bytes"]) is not int or row["bytes"] != size
                or type(row["worker_requests"]) is not int
                or type(row["first_byte_ns"]) is not int or row["first_byte_ns"] < 0
                or type(row["elapsed_ns"]) is not int
                or not row["first_byte_ns"] <= row["elapsed_ns"] <= report["elapsed_ns"]):
            raise ValueError("FILE receipt has incorrect range, request count or elapsed observations")
        if extended:
            hit, fill = row["cache_hit"], row["cold_fill_ns"]
            if provider == "NONE":
                if hit is not None:
                    raise ValueError("Provider NONE sample cannot report a provider cache hit or miss")
            elif type(hit) is not bool:
                raise ValueError("Provider FILE receipt sample requires an explicit cache hit observation")
            if type(fill) is not int or fill < 0:
                raise ValueError("FILE receipt sample cold-fill timing must be a nonnegative integer")
            if hit is True and fill != 0:
                raise ValueError("A verified cache hit cannot report a cold fill")
            if provider == "NONE" and fill != 0:
                raise ValueError("Provider NONE sample cannot report a cold fill")
            expected_requests = 0 if hit is True else windows
            cold_total += fill
            filled += int(hit is False)
            hits += int(hit is True)
        else:
            expected_requests = windows
        if row["worker_requests"] != expected_requests:
            raise ValueError("FILE receipt has incorrect range, request count or elapsed observations")
        requests += expected_requests
        total += size
    if any(type(report.get(key)) is not int or report[key] != value for key, value in
           (("verified_samples", len(jobs)), ("verified_bytes", total), ("worker_requests", requests))):
        raise ValueError("FILE receipt totals differ from the complete verified roster")
    if extended:
        if report["cold_fill_ns"] != cold_total or report["cold_fill_samples"] != filled:
            raise ValueError("FILE receipt cold-fill totals differ from the verified sample observations")
        if provider != "NONE" and report["cold_fill_samples"] != (len(jobs) - hits):
            raise ValueError("FILE receipt cold-fill sample count differs from observed misses")
    return {"p99_ns": _mc_latency(rows, "elapsed_ns")["p99_ns"], "verified_samples": len(rows),
            "verified_bytes": total, "elapsed_ns": report["elapsed_ns"], "worker_requests": requests,
            "first_byte": _mc_latency(rows, "first_byte_ns"), "completion": _mc_latency(rows, "elapsed_ns"),
            "window_bytes": report["window_bytes"], "parallelism": report["parallelism"],
            "client_platform": report["client_platform"], "build_reference": report["build_reference"],
            "cache_observation": report["cache_observation"],
            "provider": provider, "placement": placement,
            "source_unchanged_sha256": expected_source,
            "cold_fill_ns": report.get("cold_fill_ns", 0),
            "cold_fill_samples": report.get("cold_fill_samples", 0),
            "cache_hits": hits, "cache_misses": filled}


def compare(jobs, initial, repeated, *, initial_p99_ns, repeated_p99_ns):
    """Validate the original independently supplied inventory and matched measurements."""
    if (not jobs or not _positive_integer(initial_p99_ns) or not _positive_integer(repeated_p99_ns)):
        raise ValueError("A nonempty exact roster and both independently set p99 limits are required")
    before = _verify(jobs, initial, "initial")
    after = _verify(jobs, repeated, "repeated")
    for key in ("window_bytes", "parallelism", "client_platform", "build_reference",
                "provider", "placement", "source_unchanged_sha256"):
        if before[key] != after[key]:
            raise ValueError("FILE run configurations differ; no warm comparison is valid")
    if before["p99_ns"] > initial_p99_ns or after["p99_ns"] > repeated_p99_ns:
        raise ValueError("Observed FILE p99 exceeds the predeclared workload threshold")
    return {"status": "passed-observed-file-cohort", "contract": "matched-file-read-cohort-v1",
            "build_reference": before["build_reference"], "request_set_sha256": request_set_digest(jobs),
            "source_unchanged_sha256": before["source_unchanged_sha256"],
            "provider": before["provider"], "placement": before["placement"],
            "initial": before, "repeated": after,
            "throughput_ratio_repeated_to_initial": before["elapsed_ns"] / after["elapsed_ns"],
            "not_proved": ["physical platform equality or actual provider cache state",
                           "independent reader processes or hosts and dataset cardinality",
                           "SQL and Flight behavior, live provider comparisons, publication/WAL telemetry",
                           "continuous soak, fault recovery, rollback or production acceptance"]}


def compare_baseline_provider(jobs, baseline, provider, *, baseline_p99_ns, provider_p99_ns):
    """Validate a matched unaccelerated baseline against one configured serving provider."""
    if (not jobs or not _positive_integer(baseline_p99_ns) or not _positive_integer(provider_p99_ns)):
        raise ValueError("A nonempty exact roster and both independently set p99 limits are required")
    for report in (baseline, provider):
        if type(report) is not dict or report.get("cache_observation") not in ("initial", "repeated"):
            raise ValueError("Baseline and provider receipts require an exact cache observation label")
    before = _verify(jobs, baseline, baseline["cache_observation"], require_metadata=True)
    after = _verify(jobs, provider, provider["cache_observation"], require_metadata=True)
    if before["provider"] != "NONE":
        raise ValueError("Baseline receipt must report provider NONE")
    if after["provider"] not in _PROVIDER_LABELS:
        raise ValueError("Provider receipt must name one configured non-baseline provider")
    for key in ("window_bytes", "parallelism", "client_platform", "build_reference",
                "placement", "source_unchanged_sha256", "cache_observation"):
        if before[key] != after[key]:
            raise ValueError("Baseline and provider run configurations differ; no provider comparison is valid")
    if (before["verified_samples"], before["verified_bytes"]) != (after["verified_samples"], after["verified_bytes"]):
        raise ValueError("Baseline and provider verified rosters differ")
    if after["cache_observation"] == "initial" and after["cold_fill_samples"] <= 0:
        raise ValueError("Provider initial receipt did not observe any cold fill")
    if after["cache_observation"] == "repeated" and (after["cold_fill_ns"] != 0 or after["cache_misses"] != 0):
        raise ValueError("Provider repeated receipt observed cold fill instead of verified cache hits")
    if before["p99_ns"] > baseline_p99_ns or after["p99_ns"] > provider_p99_ns:
        raise ValueError("Observed FILE p99 exceeds the predeclared workload threshold")
    return {"status": "passed-observed-baseline-provider-file-cohort",
            "contract": "baseline-vs-provider-file-read-v1",
            "build_reference": before["build_reference"], "request_set_sha256": request_set_digest(jobs),
            "source_unchanged_sha256": before["source_unchanged_sha256"],
            "provider": after["provider"], "placement": after["placement"],
            "cache_observation": after["cache_observation"],
            "baseline": before, "provider_cohort": after,
            "cold_fill_ns": after["cold_fill_ns"], "cold_fill_samples": after["cold_fill_samples"],
            "throughput_ratio_provider_to_baseline": before["elapsed_ns"] / after["elapsed_ns"],
            "not_proved": ["physical platform equality, real JuiceFS/Alluxio behavior or accelerator deployment",
                           "independent reader processes or hosts, dataset cardinality and synchronized clocks",
                           "SQL and Flight behavior, production publication/WAL or provider telemetry",
                           "provider revocation/fault/restart qualification, soak, rollback or production acceptance"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--initial", type=Path, help="Initial cold matched-run receipt")
    parser.add_argument("--repeated", type=Path, help="Repeated matched-run receipt")
    parser.add_argument("--initial-p99-ns", type=int, help="Predeclared initial p99 limit")
    parser.add_argument("--repeated-p99-ns", type=int, help="Predeclared repeated p99 limit")
    parser.add_argument("--baseline", type=Path, help="Unaccelerated provider NONE baseline receipt")
    parser.add_argument("--provider", type=Path, help="Configured serving-provider receipt")
    parser.add_argument("--baseline-p99-ns", type=int, help="Predeclared baseline p99 limit")
    parser.add_argument("--provider-p99-ns", type=int, help="Predeclared provider p99 limit")
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    legacy = (args.initial, args.repeated, args.initial_p99_ns, args.repeated_p99_ns)
    baseline = (args.baseline, args.provider, args.baseline_p99_ns, args.provider_p99_ns)
    if any(value is not None for value in legacy) and any(value is not None for value in baseline):
        parser.error("Choose either matched initial/repeated or baseline/provider comparison")
    if all(value is not None for value in baseline):
        jobs, metadata = read_manifest(args.manifest)
        _verify_manifest_source(jobs, metadata)
        result = compare_baseline_provider(jobs, _read(args.baseline), _read(args.provider),
                                           baseline_p99_ns=args.baseline_p99_ns,
                                           provider_p99_ns=args.provider_p99_ns)
        message = "Verified matched baseline/provider FILE cohort; production acceptance is separate"
    elif all(value is not None for value in legacy):
        jobs, metadata = read_manifest(args.manifest)
        _verify_manifest_source(jobs, metadata)
        result = compare(jobs, _read(args.initial), _read(args.repeated),
                         initial_p99_ns=args.initial_p99_ns, repeated_p99_ns=args.repeated_p99_ns)
        message = "Verified matched FILE cohort; production acceptance is separate"
    else:
        parser.error("Specify either --initial/--repeated/--initial-p99-ns/--repeated-p99-ns or "
                     "--baseline/--provider/--baseline-p99-ns/--provider-p99-ns")
    fd = os.open(args.report, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as output:
        json.dump(result, output, sort_keys=True)
        output.write("\n")
        output.flush()
        os.fsync(output.fileno())
    print(message)


if __name__ == "__main__":
    main()
