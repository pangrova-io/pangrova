#!/usr/bin/env python3
"""Sample macOS role processes launched by sql_process_comparison.py until its forks finish."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import csv
import ctypes
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time


# libproc's public proc_taskinfo layout from the macOS SDK <sys/proc_info.h>.
class TaskInfo(ctypes.Structure):
    _fields_ = [(name, ctypes.c_uint64) for name in (
        "virtual", "resident", "user", "system", "thread_user", "thread_system"
    )] + [(name, ctypes.c_int32) for name in (
        "policy", "faults", "pageins", "cow", "sent", "received", "mach_syscalls",
        "unix_syscalls", "context_switches", "threads", "running", "priority"
    )]


class Descriptor(ctypes.Structure):
    _fields_ = [("index", ctypes.c_int32), ("kind", ctypes.c_uint32)]


def role_targets(text):
    return re.findall(r"role=(coordinator|local-worker-[12]) pid=(\d+)", text)


def recording_name(fork, role, pid):
    return f"pangrova-{fork}-{role}-{pid}"


def run_jfr(jcmd, pid, action, name, path=None):
    command = [str(jcmd), str(pid), f"JFR.{action}", f"name={name}"]
    if path is not None:
        command.append(f"filename={path}")
    if action == "start":
        command.extend(["settings=profile", "dumponexit=true"])
    result = subprocess.run(command, text=True, capture_output=True, timeout=15, check=False)
    return {
        "action": action,
        "returncode": result.returncode,
        "stdout": result.stdout.strip(),
        "stderr": result.stderr.strip(),
    }


def observe(lib, mach_timebase, jstat, target):
    role, pid = target
    task = TaskInfo()
    if lib.proc_pidinfo(pid, 4, 0, ctypes.byref(task), ctypes.sizeof(task)) != ctypes.sizeof(task):
        return None
    count = lib.proc_pidinfo(pid, 1, 0, None, 0)
    if count <= 0:
        return None
    # The descriptor table may grow between the size query and the actual observation.
    descriptors = (Descriptor * (count // ctypes.sizeof(Descriptor) + 64))()
    size = lib.proc_pidinfo(pid, 1, 0, descriptors, ctypes.sizeof(descriptors))
    if size <= 0 or size >= ctypes.sizeof(descriptors):
        return None
    total = size // ctypes.sizeof(Descriptor)
    sockets = sum(descriptors[i].kind == 2 for i in range(total))
    heap = ""
    try:
        result = subprocess.run([jstat, "-gc", str(pid)], text=True, capture_output=True,
                                timeout=8, check=True).stdout.splitlines()
        values = dict(zip(result[0].split(), result[1].split()))
        heap = round(sum(float(values[k]) for k in ("S0U", "S1U", "EU", "OU")) * 1024)
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, IndexError):
        pass  # A disappearing JVM can still yield a valid OS sample; leave heap unobserved.
    numerator, denominator = mach_timebase
    cpu_time_ns = (task.user + task.system) * numerator // denominator
    return role, pid, task.resident, heap, task.threads, total, sockets, cpu_time_ns


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="Fork files named <fork>.log and <fork>.csv")
    parser.add_argument("--jfr", action="store_true", help="Capture per-role JFR recordings")
    args = parser.parse_args()
    if sys.platform != "darwin" or not os.environ.get("JAVA_HOME"):
        parser.error("Requires macOS and JAVA_HOME pointing to the JDK 17 used by the Workers")
    lib = ctypes.CDLL("/usr/lib/libproc.dylib")
    mach_timebase = (ctypes.c_uint32 * 2)()
    if ctypes.CDLL(None).mach_timebase_info(ctypes.byref(mach_timebase)) != 0 or mach_timebase[1] == 0:
        raise RuntimeError("Cannot read the Mach CPU timebase")
    jstat = Path(os.environ["JAVA_HOME"]) / "bin/jstat"
    jcmd = Path(os.environ["JAVA_HOME"]) / "bin/jcmd"
    root = args.directory
    recordings = {}
    try:
        with (root / "role-samples.csv").open("x") as out, ThreadPoolExecutor(max_workers=3) as executor:
            csvout = csv.writer(out)
            csvout.writerow(["fork", "timestamp_ns", "accepted_queries", "role", "pid", "rss_bytes",
                             "sampled_heap_used_bytes", "thread_count", "open_descriptors", "socket_descriptors",
                             "cpu_time_ns"])
            while not (root / "sampling-complete").exists():
                now = time.time_ns()
                for log in sorted(root.glob("*.log")):
                    matches = role_targets(log.read_text())
                    query_csv = log.with_suffix(".csv")
                    samples = max(0, len(query_csv.read_text().splitlines()) - 1) if query_csv.exists() else 0
                    targets = [(role, int(pid)) for role, pid in matches]
                    for record in executor.map(lambda t: observe(lib, mach_timebase, jstat, t), targets):
                        if record is not None:
                            csvout.writerow([log.stem, now, samples, *record])
                    if args.jfr:
                        for role, pid in targets:
                            key = (log.stem, role, pid)
                            recording = recordings.get(key)
                            if recording is None:
                                path = root / f"{log.stem}-{role}-{pid}.jfr"
                                name = recording_name(log.stem, role, pid)
                                result = run_jfr(jcmd, pid, "start", name, path)
                                recordings[key] = {
                                    "fork": log.stem,
                                    "role": role,
                                    "pid": pid,
                                    "name": name,
                                    "path": str(path),
                                    "started": result["returncode"] == 0,
                                    "last_dump_ns": now,
                                    "events": [result],
                                }
                            elif recording["started"] and now - recording["last_dump_ns"] >= 30_000_000_000:
                                result = run_jfr(jcmd, pid, "dump", recording["name"], recording["path"])
                                recording["events"].append(result)
                                recording["last_dump_ns"] = now
                out.flush()
                time.sleep(3)
    finally:
        if args.jfr:
            for recording in recordings.values():
                if not recording["started"]:
                    continue
                recording["events"].append(run_jfr(
                    jcmd, recording["pid"], "dump", recording["name"], recording["path"]))
                recording["events"].append(run_jfr(
                    jcmd, recording["pid"], "stop", recording["name"]))
            (root / "jfr-recordings.json").write_text(
                json.dumps(list(recordings.values()), indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
