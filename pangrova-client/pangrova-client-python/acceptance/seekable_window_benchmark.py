"""Compare current FILE seekable windows using exact loopback HTTPS reads."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import platform
import random
import resource
import subprocess
import sys
import tempfile
import time
import wave

MIB = 1024**2
WINDOW_ORDERS = ((1, 2, 8, 4), (2, 4, 1, 8), (4, 8, 2, 1), (8, 1, 4, 2))
TRACES = ("sequential", "random", "hot", "wav_boundary")


def schedule(case, size):
    if case == "sequential":
        return [(offset, 256 * 1024) for offset in range(0, 24 * MIB, 256 * 1024)]
    if case == "random":
        generator = random.Random(438)
        return [(generator.randrange(size - 16384) // 4096 * 4096, 16384) for _ in range(36)]
    if case == "hot":
        generator = random.Random(901)
        return [
            (base * MIB + generator.randrange(MIB // 4) // 4096 * 4096, 16384)
            for base in [10] * 28 + [2, 18, 10, 2, 18, 10, 2, 10]
        ]
    return [
        (offset * MIB - 96 * 1024, 192 * 1024)
        for offset in (1, 3, 4, 5, 8, 10, 11, 12, 16, 18, 20, 23, 24, 27, 28, 31)
    ]


def run(directory, window, case):
    # Deliberately reuse the SDK contract fixture instead of another HTTP parser.
    from pangrova import Client
    from pangrova.files import FileClient
    from test_client import coordinator
    from test_seekable_file import SeekableFileTest, SparseRangeFixture

    source = directory / "payload.wav"
    fixture = SparseRangeFixture(source, SeekableFileTest.location)
    manifest = schedule(case, fixture.size)
    durations_ns = []
    grants_seen = {"metadata": 0, "read": 0}
    cpu_start = time.process_time_ns()
    with source.open("rb") as oracle, fixture.worker((directory / "cert.pem", directory / "key.pem")) as origin:
        grants = fixture.coordinator(origin)
        original = grants.override

        def audit(method, path, body):
            result = original(method, path, body)
            key = "read" if body["operation"] == "read" else "metadata"
            grants_seen[key] += 1
            return result

        grants.override = audit
        with coordinator(grants) as base, Client(base, allow_insecure=True, token="coordinator-only") as client:
            files = FileClient(client, worker_origins=[origin], ca_file=str(directory / "cert.pem"),
                               chunk_bytes=64 * 1024)
            version = files.stat(fixture.location)
            with files.open_seekable(version, window_bytes=window * MIB) as reader:
                for offset, count in manifest:
                    oracle.seek(offset)
                    expected = oracle.read(count)
                    start_ns = time.perf_counter_ns()
                    reader.seek(offset)
                    actual = reader.read(count)
                    durations_ns.append(time.perf_counter_ns() - start_ns)
                    if len(expected) != count or actual != expected:
                        raise RuntimeError("Returned bytes differ from the fixture at the requested interval")
    if (grants_seen != {"metadata": 1, "read": len(fixture.ranges)} or fixture.rejected
            or fixture.bytes_served != sum(end - start for start, end in fixture.ranges)
            or any(not 0 < end - start <= window * MIB for start, end in fixture.ranges)):
        raise RuntimeError("Observed FILE grant, byte count or range bounds did not match the contract")
    return {
        "trace": case,
        "window_mib": window,
        "logical_bytes": sum(count for _, count in manifest),
        "worker_ranges": len(fixture.ranges),
        "worker_payload_bytes": fixture.bytes_served,
        "read_latency_ns": durations_ns,
        "process_cpu_ns_including_fixture": time.process_time_ns() - cpu_start,
        "peak_process_rss_raw_including_fixture": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke", action="store_true", help="One row for a quick contract check")
    parser.add_argument("--sample", nargs=3, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.sample:
        directory, window, case = args.sample
        print(json.dumps(run(Path(directory), int(window), case), sort_keys=True))
        return

    with tempfile.TemporaryDirectory(prefix="pangrova-window-") as sandbox:
        work = Path(sandbox)
        source = work / "payload.wav"
        digest = hashlib.sha256()
        with wave.open(str(source), "wb") as stream:
            stream.setparams((2, 2, 48000, 32 * MIB // 4, "NONE", "not compressed"))
            generator = random.Random(909)
            for _ in range(32):
                block = generator.randbytes(MIB)
                digest.update(block)
                stream.writeframesraw(block)
        subprocess.run([
            "openssl", "req", "-x509", "-newkey", "rsa:2048", "-keyout", str(work / "key.pem"),
            "-out", str(work / "cert.pem"), "-days", "2", "-nodes", "-subj", "/CN=localhost",
            "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
        ], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=20)
        print(json.dumps({
            "contract": "loopback-seekable-file-window-v1",
            "mode": "smoke" if args.smoke else "balanced",
            "python": platform.python_version(),
            "system": platform.system(),
            "machine": platform.machine(),
            "payload_pcm_sha256": digest.hexdigest(),
            "transport": "loopback coordinator fixture HTTP; Worker HTTPS with certificate verification",
            "rss_units": {"Darwin": "bytes", "Linux": "KiB"}.get(platform.system(), "OS-native"),
        }, sort_keys=True), flush=True)
        orders = ((1,),) if args.smoke else WINDOW_ORDERS
        traces = ("random",) if args.smoke else TRACES
        for repeat, order in enumerate(orders, start=1):
            for window in order:
                for trace in traces:
                    output = subprocess.run(
                        [sys.executable, "-B", __file__, "--sample", sandbox, str(window), trace],
                        check=True, text=True, stdout=subprocess.PIPE, timeout=90,
                    ).stdout
                    row = json.loads(output)
                    print(json.dumps({"repeat": repeat, **row}, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
