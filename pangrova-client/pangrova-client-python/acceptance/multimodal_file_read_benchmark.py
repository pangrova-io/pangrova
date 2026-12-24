"""Measure exact public FILE delivery without counting wrong bytes as throughput."""

from __future__ import annotations

import argparse
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import hashlib
import json
import os
from pathlib import Path
import platform
import re
from statistics import quantiles
from threading import Event
import time
import uuid

from pangrova import Client
from pangrova.files import FileClient, FileRangeCheckpoint, FileVersion


_MAX_JOBS = 4096
_MAX_MANIFEST_BYTES = 8 * 1024 * 1024
_MAX_WINDOW_BYTES = 64 * 1024 * 1024


def strict_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Ambiguous duplicate FILE benchmark field")
        result[key] = value
    return result


def _parse_requests(path):
    with path.open("rb") as source:
        raw = source.read(_MAX_MANIFEST_BYTES + 1)
    if len(raw) > _MAX_MANIFEST_BYTES:
        raise ValueError("Benchmark manifest exceeds 8 MiB")
    return _parse_request_items(json.loads(raw, object_pairs_hook=strict_object))


def _parse_request_items(items):
    if type(items) is not list or not 1 <= len(items) <= _MAX_JOBS:
        raise ValueError("Benchmark requires 1 to 4096 approved exact byte intervals")
    samples = {}
    for item in items:
        if type(item) is not dict or set(item) != {"id", "file", "start", "stop", "sha256"}:
            raise ValueError("Invalid benchmark request fields")
        identity, sha256 = item["id"], item["sha256"]
        if (type(identity) is not str or not re.fullmatch("[A-Za-z0-9_.:-]{1,128}", identity)
                or identity in samples or type(sha256) is not str or re.fullmatch("[0-9a-f]{64}", sha256) is None):
            raise ValueError("Benchmark requires distinct IDs and trusted SHA-256 digests")
        version = FileVersion.from_dict(item["file"])
        checkpoint = FileRangeCheckpoint.begin(version, start=item["start"], stop=item["stop"])
        if checkpoint.complete:
            raise ValueError("Benchmark samples must contain bytes")
        samples[identity] = checkpoint, sha256
    return samples


def _read_expected(files, checkpoint, expected_digest, window_bytes, clock, cancelled):
    started = clock()
    first = None
    expected_bytes = checkpoint.stop - checkpoint.start
    count = requests = 0
    digest = hashlib.sha256()
    while not checkpoint.complete:
        if cancelled.is_set():
            raise RuntimeError("Benchmark cancelled before its next Worker request")
        start, stop = checkpoint.next_window(window_bytes)
        requests += 1
        written = 0
        with files.open_checkpoint(checkpoint, max_bytes=window_bytes) as stream:
            for part in stream:
                if cancelled.is_set():
                    raise RuntimeError("Benchmark cancelled during a Worker stream")
                if first is None:
                    first = clock()
                digest.update(part)
                written += len(part)
        if written != stop - start:
            raise ValueError("Benchmark window returned an unexpected byte count")
        count += written
        checkpoint = checkpoint.advance(start, stop)
    if count != expected_bytes or digest.hexdigest() != expected_digest:
        raise ValueError("Invalid exact FILE integrity; result is not a useful sample")
    finished = clock()
    if first is None:
        raise ValueError("Benchmark interval returned no bytes")
    return {"bytes": count, "worker_requests": requests, "first_byte_ns": first - started,
            "elapsed_ns": finished - started, "_started_monotonic_ns": started,
            "_finished_monotonic_ns": finished}


def request_set_digest(jobs):
    canonical_requests = json.dumps(
        [[request_id, result.to_dict(), digest] for request_id, (result, digest) in jobs.items()],
        sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(canonical_requests).hexdigest()


def _mc_latency(sample_stats, field):
    values = [sample[field] for sample in sample_stats]
    bars = quantiles(values, n=100, method="inclusive") if len(values) > 1 else [values[0]] * 99
    return {"p50_ns": round(bars[49]), "p95_ns": round(bars[94]), "p99_ns": round(bars[98])}


def measure(jobs, factory, *, parallelism, window_bytes, cache_label, reference, clock=time.perf_counter_ns):
    if type(parallelism) is not int or not 1 <= parallelism <= 128:
        raise ValueError("Concurrency must be an integer between 1 and 128")
    if type(window_bytes) is not int or not 1 <= window_bytes <= _MAX_WINDOW_BYTES:
        raise ValueError("Window size must be between 1 byte and 64 MiB")
    if not jobs or cache_label not in ("initial", "repeated") or not re.fullmatch("[0-9a-f]{40}", reference):
        raise ValueError("Specify nonempty verified jobs and the exact build SHA/cache observation label")

    cancelled = Event()

    def run(item):
        identity, (checkpoint, digest) = item
        with factory() as files:
            evidence = _read_expected(files, checkpoint, digest, window_bytes, clock, cancelled)
            return {"id": identity, **evidence}

    # Relative timing is measured by the same monotonic clock as each FILE read.
    # The wall origin is only an observation, not synchronized-host attestation.
    wall_origin_ns = time.time_ns()
    started = clock()
    completed = {}
    items = iter(jobs.items())
    with ThreadPoolExecutor(max_workers=parallelism) as workers:
        active = {workers.submit(run, item) for _, item in zip(range(parallelism), items)}
        try:
            while active:
                done, active = wait(active, return_when=FIRST_COMPLETED)
                # Check every completed result before admitting any more jobs.
                for task in done:
                    result = task.result()
                    completed[result["id"]] = result
                active.update(workers.submit(run, item) for _, item in zip(range(len(done)), items))
        except BaseException:
            cancelled.set()
            for task in active:
                task.cancel()
            raise
    evidence = [completed[name] for name in jobs]
    elapsed_ns = clock() - started
    sample_time_offsets = [{"id": item["id"],
                            "started_offset_ns": item.pop("_started_monotonic_ns") - started,
                            "finished_offset_ns": item.pop("_finished_monotonic_ns") - started}
                           for item in evidence]
    if elapsed_ns <= 0:
        raise ValueError("Invalid benchmark duration")
    bytes_read = sum(item["bytes"] for item in evidence)
    requests = sum(item["worker_requests"] for item in evidence)
    return {"contract": "current-version-file-verified-read-v1", "build_reference": reference,
            "request_set_sha256": request_set_digest(jobs),
            "client_platform": f"{platform.system()}-{platform.machine()}",
            "cache_observation": cache_label, "parallelism": parallelism, "window_bytes": window_bytes,
            "verified_samples": len(evidence), "verified_bytes": bytes_read, "elapsed_ns": elapsed_ns,
            "verified_samples_per_s": len(evidence) * 1_000_000_000 / elapsed_ns,
            "verified_mib_per_s": bytes_read * 1_000_000_000 / (elapsed_ns * 1024**2),
            "worker_requests": requests, "worker_requests_per_sample": requests / len(evidence),
            "first_byte": _mc_latency(evidence, "first_byte_ns"), "completion": _mc_latency(evidence, "elapsed_ns"),
            "samples": evidence,
            "measurement_timing": {"wall_origin_ns": wall_origin_ns,
                                   "sample_time_offsets": sample_time_offsets}}


def main():
    from contextlib import contextmanager

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--worker-origin", action="append", required=True)
    parser.add_argument("--parallelism", type=int, default=1)
    parser.add_argument("--window-bytes", type=int, default=_MAX_WINDOW_BYTES)
    parser.add_argument("--cache-observation", required=True, choices=("initial", "repeated"))
    parser.add_argument("--build-reference", required=True)
    args = parser.parse_args()
    if args.report.exists() or args.report.is_symlink() or not args.report.parent.is_dir():
        parser.error("Use a new private report path under an existing directory")
    jobs = _parse_requests(args.manifest)

    @contextmanager
    def factory():
        with Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"],
                    ca_file=os.getenv("PANGROVA_REST_CA")) as client:
            yield FileClient(client, worker_origins=args.worker_origin, ca_file=os.getenv("PANGROVA_FILE_CA"))

    # Observations, not physical-host attestation. Never export raw machine ID.
    machine = Path("/etc/machine-id")
    host_material = machine.read_bytes().strip() if machine.is_file() else platform.node().encode("utf-8")
    host = hashlib.sha256(host_material).hexdigest()
    identity = uuid.uuid4().hex
    started = time.time_ns()
    result = measure(jobs, factory, parallelism=args.parallelism, window_bytes=args.window_bytes,
                     cache_label=args.cache_observation, reference=args.build_reference)
    result["process_observation"] = {
        "run_id": identity, "host_sha256": host, "pid": os.getpid(),
        "started_wall_ns": started, "finished_wall_ns": time.time_ns(),
    }
    fd = os.open(args.report, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as output:
        json.dump(result, output, sort_keys=True)
        output.write("\n")
        output.flush()
        os.fsync(output.fileno())
    print(f"Verified {result['verified_samples']} ranges and {result['verified_bytes']} bytes")


if __name__ == "__main__":
    main()
