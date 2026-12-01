"""Opt-in full-file consumption of one operator-observed current FILE version.

Reads only an explicitly provisioned object; creates no table, upload, load
fixture or training resource. Client byte/RSS evidence is not provider telemetry.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
from importlib.metadata import version as package_version
import json
import math
import os
from pathlib import Path
import re
import sys
from time import monotonic

from pangrova.files import FileClient, FileRangeCheckpoint, FileVersion
from consumer import rss_bytes
from live import connect, require, verify_deployment

MIN_FILE_BYTES = 100 * 1024 ** 3
MAX_I64 = (1 << 63) - 1
MAX_WINDOW_BYTES = 64 * 1024 ** 2
MAX_CHUNK_BYTES = 8 * 1024 ** 2
MAX_RECEIPT_BYTES = 1024 * 1024


def exact_digest(value):
    if type(value) is not str or re.fullmatch(r"[0-9a-f]{64}", value) is None:
        raise ValueError("An independently known canonical SHA-256 digest is required")
    return value


def _unique_fields(pairs):
    fields = {}
    for key, value in pairs:
        if key in fields:
            raise ValueError("Duplicate FILE receipt field")
        fields[key] = value
    return fields


def read_version_receipt(path):
    """Read the exact shared FileVersion identity, without a new stat or access grant."""
    with path.open("rb") as source:
        data = source.read(MAX_RECEIPT_BYTES + 1)
    require(0 < len(data) <= MAX_RECEIPT_BYTES, "FILE receipt exceeds its explicit byte bound")
    return FileVersion.from_dict(json.loads(data.decode("utf-8"), object_pairs_hook=_unique_fields))


def version_digest(version):
    data = json.dumps(version.to_dict(), ensure_ascii=False, sort_keys=True,
                      separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(data).hexdigest()


def validate_bounds(version, max_bytes, window_bytes, chunk_bytes):
    require(isinstance(version, FileVersion) and type(max_bytes) is int
            and MIN_FILE_BYTES <= version.size <= max_bytes <= MAX_I64,
            "Use an explicitly bounded observed FILE of at least 100 GiB")
    require_transfer_bounds(window_bytes, chunk_bytes)


def require_transfer_bounds(window_bytes, chunk_bytes):
    require(type(window_bytes) is int and type(chunk_bytes) is int
            and 0 < chunk_bytes <= min(window_bytes, MAX_CHUNK_BYTES)
            and window_bytes <= MAX_WINDOW_BYTES, "FILE window or chunk exceeds the SDK bounds")


def scan_file(files, version, expected_sha256, *, window_bytes, chunk_bytes, rss_limit, timeout_seconds):
    """Consume one complete version in bounded ordered windows; no local body output."""
    expected_sha256 = exact_digest(expected_sha256)
    require(isinstance(version, FileVersion) and version.size > 0, "Expected a nonempty observed FILE")
    require_transfer_bounds(window_bytes, chunk_bytes)
    require(type(rss_limit) is int and rss_limit > 0
            and type(timeout_seconds) in (int, float) and math.isfinite(timeout_seconds)
            and timeout_seconds > 0, "Invalid consumer RSS or deadline limit")
    started = monotonic()
    started_utc = datetime.now(timezone.utc).isoformat()
    deadline = started + timeout_seconds
    whole = hashlib.sha256()
    checkpoint = FileRangeCheckpoint.begin(version)
    windows = chunks_read = delivered = max_window = max_chunk = 0

    def check_budget():
        require(monotonic() < deadline, "FILE consumer deadline expired")
        require(rss_bytes() <= rss_limit, "FILE consumer exceeded operator RSS limit")

    check_budget()
    while not checkpoint.complete:
        start, stop = checkpoint.next_window(window_bytes)
        received = 0
        with files.open_checkpoint(checkpoint, max_bytes=window_bytes) as chunks:
            for chunk in chunks:
                size = len(chunk)
                require(type(chunk) is bytes and 0 < size <= chunk_bytes
                        and received + size <= stop - start, "FILE chunk exceeds its admitted window")
                whole.update(chunk)
                received += size
                delivered += size
                chunks_read += 1
                max_chunk = max(max_chunk, size)
                check_budget()
        require(received == stop - start, "FILE window ended before its exact byte count")
        checkpoint = checkpoint.advance(start, stop)
        windows += 1
        max_window = max(max_window, received)
        if windows == 1:
            # This deliberately proves in-process checkpoint codec identity, not
            # a durable job restart. SHA state is not portable in this gate.
            restored = FileRangeCheckpoint.from_dict(json.loads(json.dumps(checkpoint.to_dict())))
            require(restored == checkpoint, "FILE checkpoint lost exact version or range identity")
            checkpoint = restored
        check_budget()

    actual_sha256 = whole.hexdigest()
    require(delivered == version.size and actual_sha256 == expected_sha256
            and checkpoint.complete and checkpoint.next_window(window_bytes) is None,
            "Full current FILE count, digest or checkpoint differs")
    elapsed = monotonic() - started
    peak = rss_bytes()
    require(elapsed > 0 and peak <= rss_limit, "FILE consumer elapsed time or RSS evidence differs")
    return {"scope": "full-file-client-read-only", "file_version_receipt_sha256": version_digest(version),
            "expected_sha256": expected_sha256, "actual_sha256": actual_sha256,
            "client_delivered_bytes": delivered, "range_windows": windows,
            "transport_chunks": chunks_read, "max_window_bytes": max_window, "max_chunk_bytes": max_chunk,
            "client_peak_rss_bytes": peak, "rss_limit_bytes": rss_limit,
            "started_utc": started_utc, "finished_utc": datetime.now(timezone.utc).isoformat(),
            "elapsed_seconds": elapsed, "client_bytes_per_second_including_validation": delivered / elapsed,
            "provider_physical_read_bytes": None, "provider_network_bytes": None}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version-receipt", type=Path, required=True)
    parser.add_argument("--expected-sha256", required=True, type=exact_digest)
    parser.add_argument("--max-bytes", type=int, required=True,
                        help="Operator-approved upper bound of the existing object")
    parser.add_argument("--worker-origin", action="append", required=True)
    parser.add_argument("--window-bytes", type=int, default=MAX_WINDOW_BYTES)
    parser.add_argument("--chunk-bytes", type=int, default=1024 * 1024)
    parser.add_argument("--rss-limit-mib", type=int, required=True)
    parser.add_argument("--timeout-seconds", type=float, required=True)
    parser.add_argument("--request-timeout-seconds", type=float, default=30.0)
    parser.add_argument("--deployment-evidence", type=Path, required=True)
    parser.add_argument("--metrics", type=Path, required=True)
    args = parser.parse_args()
    require(sys.platform.startswith("linux"), "Resource evidence requires Linux")
    require(os.environ["PANGROVA_URL"].startswith("https://")
            and os.environ.get("PANGROVA_ALLOW_INSECURE") != "1",
            "Live full FILE qualification requires HTTPS")
    require(args.rss_limit_mib > 0 and math.isfinite(args.timeout_seconds) and args.timeout_seconds > 0
            and math.isfinite(args.request_timeout_seconds) and args.request_timeout_seconds > 0,
            "Invalid operator resource limits")
    require(not args.metrics.exists() and args.metrics.parent.is_dir(), "Metrics must use a new output path")
    require(Path(__file__).resolve().parents[3] not in args.metrics.resolve().parents, "Keep evidence outside checkout")
    observed = read_version_receipt(args.version_receipt)
    validate_bounds(observed, args.max_bytes, args.window_bytes, args.chunk_bytes)
    deployment = verify_deployment(args.deployment_evidence)
    wheel_digest = exact_digest(os.environ.get("PANGROVA_ACCEPTANCE_WHEEL_SHA"))
    with connect() as client:
        server = client.server_info()
        require(server.get("server_name") == "Pangrova" and server.get("api_version", 0) >= 2,
                "Expected authenticated Pangrova REST v2 service")
        files = FileClient(client, worker_origins=args.worker_origin, ca_file=os.environ.get("PANGROVA_FILE_CA"),
                           timeout=args.request_timeout_seconds, chunk_bytes=args.chunk_bytes)
        result = scan_file(files, observed, args.expected_sha256,
                           window_bytes=args.window_bytes, chunk_bytes=args.chunk_bytes,
                           rss_limit=args.rss_limit_mib * 1024 * 1024, timeout_seconds=args.timeout_seconds)
    result.update({"source_revision": os.environ["PANGROVA_ACCEPTANCE_REVISION"], "sdk_wheel_sha256": wheel_digest,
                   "sdk_version": package_version("pangrova"), "python_version": sys.version.split()[0],
                   "declared_deployment_image_digest": deployment.image_digest,
                   "declared_worker_count": len(deployment.worker_ids),
                   "operator_max_bytes": args.max_bytes})
    with args.metrics.open("x", encoding="utf-8") as output:
        json.dump(result, output, indent=2, allow_nan=False)
        output.write("\n")
    print("LIVE FULL FILE CLIENT CONSUMPTION PASSED", flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        detail = str(error) if type(error) is AssertionError else type(error).__name__
        print("LIVE FULL FILE CONSUMPTION FAILED: " + detail, file=sys.stderr)
        raise SystemExit(1)
