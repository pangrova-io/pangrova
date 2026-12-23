#!/usr/bin/env python3
"""Record post-measurement JMH input identity; never qualify or score a run."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
from zipfile import ZipFile


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def jar_inventory(path):
    with ZipFile(path) as archive:
        entries = archive.infolist()
        if len(entries) != len({item.filename for item in entries}):
            raise ValueError(f"{path.name}: duplicate ZIP entries")
        result = {}
        for item in entries:
            with archive.open(item) as contents:
                result[item.filename] = {
                    "size": item.file_size,
                    "sha256": hashlib.file_digest(contents, "sha256").hexdigest(),
                }
    return digest(path), result


def optional_text(path):
    try:
        return Path(path).read_text(encoding="utf-8").strip()
    except (OSError, UnicodeError):
        return None


def host(cpu):
    cpu_root = Path("/sys/devices/system/cpu") / f"cpu{cpu}"
    topology = cpu_root / "topology"
    return {
        "observation": "post_measurement_guest_snapshot_not_physical_cpu_attestation",
        "machine": platform.machine(),
        "kernel": platform.release(),
        "collector_affinity": sorted(os.sched_getaffinity(0)),
        "selected_measurement_cpu": cpu,
        "core_sibling_list": optional_text(topology / "core_cpus_list"),
        "thread_sibling_list": optional_text(topology / "thread_siblings_list"),
        "scaling_governor": optional_text(cpu_root / "cpufreq/scaling_governor"),
        "frequency_khz_at_collection": optional_text(cpu_root / "cpufreq/scaling_cur_freq"),
    }


def collect(base, candidate, java_home, cpu):
    old_sha, old = jar_inventory(base)
    new_sha, new = jar_inventory(candidate)
    runtime = {}
    for relative in ("release", "bin/java", "lib/server/libjvm.so", "lib/modules"):
        path = java_home / relative
        runtime[relative] = digest(path) if path.is_file() else None
    different = [
        {"entry": name, "base": old.get(name), "candidate": new.get(name)}
        for name in sorted(old.keys() | new.keys())
        if old.get(name) != new.get(name)
    ]
    # No environment variable values or configuration-file contents are published.
    injection = ("JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS",
                 "CLASSPATH", "LD_PRELOAD", "LD_LIBRARY_PATH")
    return {
        "schema": 1,
        "purpose": "diagnostic_only",
        "jars": {"base_sha256": old_sha, "candidate_sha256": new_sha,
                 "base_entries": len(old), "candidate_entries": len(new),
                 "different_payloads": different},
        "jdk_file_sha256": runtime,
        "environment_variables_present": sorted(name for name in injection if name in os.environ),
        "host": host(cpu),
        "measurement_inputs": "See original phase JSON and resource JSONL in the same artifact.",
        "limitations": [
            "Equal entry payloads do not establish all runtime inputs or ZIP metadata are equal.",
            "No workload JVM flags are added. Per-fork GC causes and host frequency are not retrospectively available.",
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--java-home", type=Path, required=True)
    parser.add_argument("--cpu", type=int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        record = collect(args.base, args.candidate, args.java_home, args.cpu)
        with args.output.open("x", encoding="utf-8") as stream:
            json.dump(record, stream, ensure_ascii=True, indent=2)
            stream.write("\n")
    except (OSError, ValueError) as failure:
        parser.exit(2, f"JMH diagnostic inputs: {failure}\n")


if __name__ == "__main__":
    main()
