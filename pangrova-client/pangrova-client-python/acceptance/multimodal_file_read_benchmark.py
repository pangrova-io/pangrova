"""Measure exact public FILE delivery without counting wrong bytes as throughput."""

from __future__ import annotations

import argparse
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import contextmanager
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
_MANIFEST_CONTRACT = "verified-file-benchmark-manifest-v1"
_SHA256 = re.compile(r"[0-9a-f]{64}")
_PROVIDER = re.compile(r"[A-Z0-9][A-Z0-9_.:-]{0,63}")
_PLACEMENT = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
_CACHE_IDENTITY_FIELDS = frozenset({
    "tenant", "store_incarnation", "schema_identity", "acl_generation", "retention_generation",
})
_EXECUTABLE_PROVIDERS = frozenset({"NONE", "LOCAL"})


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
    return parse_manifest(json.loads(raw, object_pairs_hook=strict_object))[0]


def read_manifest(path):
    """Read the legacy approved interval list or the v1 manifest envelope."""
    with path.open("rb") as source:
        raw = source.read(_MAX_MANIFEST_BYTES + 1)
    if len(raw) > _MAX_MANIFEST_BYTES:
        raise ValueError("Benchmark manifest exceeds 8 MiB")
    return parse_manifest(json.loads(raw, object_pairs_hook=strict_object))


def parse_manifest(payload):
    if type(payload) is list:
        return _parse_request_items(payload), {}
    if type(payload) is not dict or payload.get("contract") != _MANIFEST_CONTRACT:
        raise ValueError("Benchmark manifest requires the approved interval list or verified manifest envelope")
    allowed = {"contract", "requests", "source_unchanged_sha256", "cache_identity"}
    if not {"contract", "requests"} <= set(payload) or set(payload) - allowed:
        raise ValueError("Invalid benchmark manifest fields")
    jobs = _parse_request_items(payload["requests"])
    metadata = {}
    if "source_unchanged_sha256" in payload:
        value = payload["source_unchanged_sha256"]
        if type(value) is not str or _SHA256.fullmatch(value) is None:
            raise ValueError("Benchmark manifest source-unchanged digest must be one SHA-256")
        metadata["source_unchanged_sha256"] = value
    if "cache_identity" in payload:
        identity = payload["cache_identity"]
        if (type(identity) is not dict or set(identity) != _CACHE_IDENTITY_FIELDS
                or any(type(value) is not str or not value for value in identity.values())):
            raise ValueError("Benchmark manifest cache_identity requires exact nonempty identity context")
        metadata["cache_identity"] = dict(identity)
    return jobs, metadata


def _parse_request_items(items):
    if type(items) is not list or not 1 <= len(items) <= _MAX_JOBS:
        raise ValueError("Benchmark requires 1 to 4096 approved exact byte intervals")
    samples = {}
    for item in items:
        if type(item) is not dict or set(item) != {"id", "file", "start", "stop", "sha256"}:
            raise ValueError("Invalid benchmark request fields")
        identity, sha256 = item["id"], item["sha256"]
        if (type(identity) is not str or not re.fullmatch("[A-Za-z0-9_.:-]{1,128}", identity)
                or identity in samples or type(sha256) is not str or _SHA256.fullmatch(sha256) is None):
            raise ValueError("Benchmark requires distinct IDs and trusted SHA-256 digests")
        version = FileVersion.from_dict(item["file"])
        checkpoint = FileRangeCheckpoint.begin(version, start=item["start"], stop=item["stop"])
        if checkpoint.complete:
            raise ValueError("Benchmark samples must contain bytes")
        samples[identity] = checkpoint, sha256
    return samples


def _source_record(version):
    """Exact conditional-read identity; content_type is not a conditional read precondition."""
    location = version.location
    return {
        "location": {"kind": location.kind, "catalog": location.catalog, "schema": location.schema,
                     "space": location.space, "path": location.path},
        "version": version.version,
        "size": version.size,
        "etag": version.etag,
    }


def _source_records(jobs):
    records, locations = {}, {}
    for checkpoint, _ in jobs.values():
        version = checkpoint.version
        record = _source_record(version)
        location = json.dumps(record["location"], sort_keys=True, separators=(",", ":"))
        known = locations.get(location)
        if known is not None and known != record:
            raise ValueError("Benchmark manifest references multiple source identities for one FileLocation")
        locations[location] = record
        records[location] = record
    return [records[key] for key in sorted(records)]


def source_unchanged_digest(jobs):
    """Digest of the canonical exact source-version roster in the manifest.

    The benchmark observes this same roster through fresh authorized HEAD
    observations before and after every run. It proves source version identity
    did not change; exact slice digests prove the delivered bytes.
    """
    canonical = json.dumps(_source_records(jobs), sort_keys=True, separators=(",", ":"),
                           allow_nan=False).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def _observe_sources(factory, jobs, *, expected_digest):
    expected_records = {json.dumps(record["location"], sort_keys=True, separators=(",", ":")): record
                        for record in _source_records(jobs)}
    versions = {}
    for checkpoint, _ in jobs.values():
        version = checkpoint.version
        location = json.dumps(_source_record(version)["location"], sort_keys=True, separators=(",", ":"))
        versions[location] = version
    observed = {}
    with factory() as files:
        for location, version in versions.items():
            current = _source_record(files.stat(version.location))
            if current != expected_records[location]:
                raise ValueError("Source object identity changed from the exact benchmark manifest")
            observed[location] = current
    canonical = json.dumps([observed[key] for key in sorted(observed)], sort_keys=True,
                           separators=(",", ":"), allow_nan=False).encode("utf-8")
    digest = hashlib.sha256(canonical).hexdigest()
    if digest != expected_digest:
        raise ValueError("Observed source-version roster differs from the exact benchmark manifest")
    return digest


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


def _read_cache_miss(files, checkpoint, expected_digest, window_bytes, clock, cancelled, state):
    """Load one exact request range for a verified cache miss under fresh authorization."""
    local = FileRangeCheckpoint.begin(checkpoint.version, start=checkpoint.start, stop=checkpoint.stop)
    count = 0
    digest = hashlib.sha256()
    payload = bytearray()
    while not local.complete:
        if cancelled.is_set():
            raise RuntimeError("Benchmark cancelled before its next cache fill request")
        start, stop = local.next_window(window_bytes)
        state["worker_requests"] += 1
        written = 0
        with files.open_checkpoint(local, max_bytes=window_bytes) as stream:
            for part in stream:
                if cancelled.is_set():
                    raise RuntimeError("Benchmark cancelled during a cache fill Worker stream")
                digest.update(part)
                payload.extend(part)
                written += len(part)
        if written != stop - start:
            raise ValueError("Benchmark window returned an unexpected byte count")
        count += written
        local = local.advance(start, stop)
    if (count != checkpoint.stop - checkpoint.start or len(payload) != count
            or digest.hexdigest() != expected_digest):
        raise ValueError("Invalid exact FILE integrity; result is not a useful sample")
    state["filled"] = True
    return bytes(payload)


def _read_cached(files, checkpoint, expected_digest, window_bytes, clock, cancelled,
                 cache, cache_identity):
    from pangrova.integrations.cache import ExactFileIdentity

    identity = ExactFileIdentity(
        tenant=cache_identity["tenant"],
        store_incarnation=cache_identity["store_incarnation"],
        object_version=checkpoint.version.version,
        sha256=expected_digest,
        size=checkpoint.version.size,
        offset=checkpoint.start,
        length=checkpoint.stop - checkpoint.start,
        schema_identity=cache_identity["schema_identity"],
        acl_generation=cache_identity["acl_generation"],
        retention_generation=cache_identity["retention_generation"],
    )
    state = {"worker_requests": 0, "filled": False, "cold_fill_ns": 0}

    def authorize(candidate):
        if candidate != identity:
            raise ValueError("Verified cache identity differs from the exact benchmark request")
        current = _source_record(files.stat(checkpoint.version.location))
        if current != _source_record(checkpoint.version):
            raise ValueError("Source object identity changed during the benchmark")

    def loader(candidate):
        if candidate != identity:
            raise ValueError("Verified cache loader identity differs from the benchmark request")
        return _read_cache_miss(files, checkpoint, expected_digest, window_bytes, clock, cancelled, state)

    started = clock()
    handle = cache.read(identity, loader, authorize)
    if state["filled"]:
        # Cold fill spans authorization, exact loader reads, verification and publication.
        state["cold_fill_ns"] = clock() - started
    try:
        first = None
        payload = bytearray()
        position = 0
        while position < identity.length:
            if cancelled.is_set():
                raise RuntimeError("Benchmark cancelled before its next verified cache read")
            end = min(identity.length, position + window_bytes)
            part = handle.read_at(position, end - position)
            if first is None:
                first = clock()
            if type(part) is not bytes or len(part) != end - position:
                raise ValueError("Verified cache handle returned an unexpected byte count")
            payload.extend(part)
            position = end
        finished = clock()
    finally:
        handle.close()
    if (len(payload) != identity.length or hashlib.sha256(payload).hexdigest() != expected_digest):
        raise ValueError("Invalid exact FILE integrity; result is not a useful sample")
    if first is None:
        raise ValueError("Benchmark interval returned no bytes")
    return {"bytes": identity.length, "worker_requests": state["worker_requests"],
            "first_byte_ns": first - started, "elapsed_ns": finished - started,
            "_started_monotonic_ns": started, "_finished_monotonic_ns": finished,
            "cold_fill_ns": state["cold_fill_ns"], "cache_hit": not state["filled"]}


def request_set_digest(jobs):
    canonical_requests = json.dumps(
        [[request_id, result.to_dict(), digest] for request_id, (result, digest) in jobs.items()],
        sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(canonical_requests).hexdigest()


def _mc_latency(sample_stats, field):
    values = [sample[field] for sample in sample_stats]
    bars = quantiles(values, n=100, method="inclusive") if len(values) > 1 else [values[0]] * 99
    return {"p50_ns": round(bars[49]), "p95_ns": round(bars[94]), "p99_ns": round(bars[98])}


def _validate_provider(provider, placement):
    if type(provider) is not str or _PROVIDER.fullmatch(provider) is None:
        raise ValueError("Provider must be one canonical bounded observation label")
    if type(placement) is not str or _PLACEMENT.fullmatch(placement) is None:
        raise ValueError("Placement must be one canonical bounded observation label")
    if provider not in _EXECUTABLE_PROVIDERS:
        raise ValueError(f"Provider {provider} requires a qualified backend adapter; this harness executes "
                         "only NONE and the loopback LOCAL verified cache provider")


def _validate_cache_identity(jobs, cache_identity, cache):
    fields = _CACHE_IDENTITY_FIELDS
    if (type(cache_identity) is not dict or set(cache_identity) != fields
            or any(type(value) is not str or not value or len(value.encode("utf-8")) > 4096
                   or "\x00" in value or value.strip() != value for value in cache_identity.values())):
        raise ValueError("Provider LOCAL requires exact manifest cache_identity context")
    if getattr(cache, "kind", None) != "LOCAL" or getattr(cache, "available", False) is not True:
        raise ValueError("Provider LOCAL requires an available LocalVerifiedMediaCache")
    maximum = getattr(cache, "max_entry_bytes", None)
    if type(maximum) is int:
        for checkpoint, _ in jobs.values():
            if checkpoint.stop - checkpoint.start > maximum:
                raise ValueError("Requested range exceeds the LOCAL verified cache entry byte bound")


def measure(jobs, factory, *, parallelism, window_bytes, cache_label, reference,
            provider="NONE", placement="worker-direct", source_expected=None,
            cache=None, cache_identity=None, clock=time.perf_counter_ns):
    if type(parallelism) is not int or not 1 <= parallelism <= 128:
        raise ValueError("Concurrency must be an integer between 1 and 128")
    if type(window_bytes) is not int or not 1 <= window_bytes <= _MAX_WINDOW_BYTES:
        raise ValueError("Window size must be between 1 byte and 64 MiB")
    if not jobs or cache_label not in ("initial", "repeated") or not re.fullmatch("[0-9a-f]{40}", reference):
        raise ValueError("Specify nonempty verified jobs and the exact build SHA/cache observation label")
    _validate_provider(provider, placement)
    if source_expected is not None and (type(source_expected) is not str or _SHA256.fullmatch(source_expected) is None):
        raise ValueError("Manifest source-unchanged digest must be one SHA-256")
    expected_source = source_unchanged_digest(jobs)
    if source_expected is not None and source_expected != expected_source:
        raise ValueError("Manifest source-unchanged digest differs from its exact source roster")
    if provider == "LOCAL":
        _validate_cache_identity(jobs, cache_identity, cache)
    elif cache is not None:
        raise ValueError("Provider NONE accepts no verified cache instance")

    # Observe the exact source version roster with fresh authorization before any read.
    _observe_sources(factory, jobs, expected_digest=expected_source)
    cancelled = Event()

    def run(item):
        identity, (checkpoint, digest) = item
        with factory() as files:
            if provider == "LOCAL":
                evidence = _read_cached(files, checkpoint, digest, window_bytes, clock, cancelled,
                                        cache, cache_identity)
            else:
                evidence = _read_expected(files, checkpoint, digest, window_bytes, clock, cancelled)
                evidence.update(cold_fill_ns=0, cache_hit=None)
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
    # Re-observe the same exact source identities after the measured reads.
    after_source = _observe_sources(factory, jobs, expected_digest=expected_source)
    if after_source != expected_source:
        raise ValueError("Source-unchanged digest changed during the benchmark")
    bytes_read = sum(item["bytes"] for item in evidence)
    requests = sum(item["worker_requests"] for item in evidence)
    cold_fill_ns = sum(item["cold_fill_ns"] for item in evidence)
    cold_fill_samples = sum(1 for item in evidence if item["cache_hit"] is False)
    return {"contract": "current-version-file-verified-read-v1", "build_reference": reference,
            "request_set_sha256": request_set_digest(jobs),
            "source_unchanged_sha256": expected_source,
            "provider": provider, "placement": placement,
            "client_platform": f"{platform.system()}-{platform.machine()}",
            "cache_observation": cache_label, "parallelism": parallelism, "window_bytes": window_bytes,
            "verified_samples": len(evidence), "verified_bytes": bytes_read, "elapsed_ns": elapsed_ns,
            "cold_fill_ns": cold_fill_ns, "cold_fill_samples": cold_fill_samples,
            "verified_samples_per_s": len(evidence) * 1_000_000_000 / elapsed_ns,
            "verified_mib_per_s": bytes_read * 1_000_000_000 / (elapsed_ns * 1024**2),
            "worker_requests": requests, "worker_requests_per_sample": requests / len(evidence),
            "first_byte": _mc_latency(evidence, "first_byte_ns"), "completion": _mc_latency(evidence, "elapsed_ns"),
            "samples": evidence,
            "measurement_timing": {"wall_origin_ns": wall_origin_ns,
                                   "sample_time_offsets": sample_time_offsets}}


def main():
    from pangrova.integrations.cache import create_cache

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--worker-origin", action="append", required=True)
    parser.add_argument("--parallelism", type=int, default=1)
    parser.add_argument("--window-bytes", type=int, default=_MAX_WINDOW_BYTES)
    parser.add_argument("--cache-observation", required=True, choices=("initial", "repeated"))
    parser.add_argument("--build-reference", required=True)
    parser.add_argument("--provider", default="NONE", choices=("NONE", "LOCAL", "JUICEFS", "ALLUXIO"),
                        help="Observed serving provider label; JUICEFS/ALLUXIO require a qualified adapter")
    parser.add_argument("--placement", default="worker-direct",
                        help="Canonical observed placement label for the source/serving path")
    parser.add_argument("--cache-root", type=Path,
                        help="Absolute private cache root for provider LOCAL verified media cache")
    args = parser.parse_args()
    if args.report.exists() or args.report.is_symlink() or not args.report.parent.is_dir():
        parser.error("Use a new private report path under an existing directory")
    if args.provider not in _EXECUTABLE_PROVIDERS:
        parser.error(f"Provider {args.provider} requires a qualified backend adapter; "
                     "this harness executes only NONE and LOCAL")
    if args.provider == "LOCAL":
        if args.cache_root is None:
            parser.error("Provider LOCAL requires an explicit --cache-root")
    elif args.cache_root is not None:
        parser.error("--cache-root is only valid for provider LOCAL")
    jobs, metadata = read_manifest(args.manifest)
    cache = create_cache("LOCAL", root=args.cache_root) if args.provider == "LOCAL" else None
    source_expected = metadata.get("source_unchanged_sha256")
    cache_identity = metadata.get("cache_identity")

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
                     cache_label=args.cache_observation, reference=args.build_reference,
                     provider=args.provider, placement=args.placement,
                     source_expected=source_expected, cache=cache, cache_identity=cache_identity)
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
    print(f"Verified {result['verified_samples']} ranges and {result['verified_bytes']} bytes "
          f"via {result['provider']} placement {result['placement']}")


if __name__ == "__main__":
    main()
