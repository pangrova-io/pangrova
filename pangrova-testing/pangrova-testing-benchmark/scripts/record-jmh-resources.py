#!/usr/bin/env python3
"""Capture time-bound guest resource evidence without choosing benchmark samples."""
import argparse
import hashlib
from itertools import islice
import json
import os
from pathlib import Path
import re
import selectors
import subprocess
import sys
import time


def read(path):
    try:
        return Path(path).read_text()
    except OSError:
        return None


def cgroup_path():
    content = read("/proc/self/cgroup")
    if content is None:
        return None
    relative = next((line.removeprefix("0::/") for line in content.splitlines()
                     if line.startswith("0::/")), None)
    if relative is None or ".." in Path(relative).parts:
        return None
    return Path("/sys/fs/cgroup").joinpath(relative, "cpu.stat")


def cpu_ticks(cpu):
    stat = read("/proc/stat")
    if stat is None:
        return None
    prefix = f"cpu{cpu} "
    values = next((line.split()[1:] for line in stat.splitlines()
                   if line.startswith(prefix)), ())
    if len(values) < 8:
        return None
    try:
        return [int(v) for v in values[:8]]
    except ValueError:
        return None


def throttled(path):
    if path is None:
        return None
    stat = read(path)
    if stat is None:
        return None
    for line in stat.splitlines():
        name, _, value = line.partition(" ")
        if name == "throttled_usec":
            return int(value) if value.isdecimal() else None
    return None


def process_ticks(pid):
    """Read only our launcher/fork CPU evidence; never attach another JVM."""
    if pid is None:
        return None
    value = read(f"/proc/{pid}/stat")
    if value is None:
        return None
    fields = value.rpartition(")")[2].split()
    try:
        return {"pid": pid, "parent_pid": int(fields[1]), "user_ticks": int(fields[11]),
                "system_ticks": int(fields[12]), "start_ticks": int(fields[19]),
                "last_cpu": int(fields[36]), "rss_pages": int(fields[21])}
    except (IndexError, ValueError):
        return None


def process_observations(pid):
    launcher = process_ticks(pid)
    children = set()
    inventory_available = False
    if launcher is not None:
        try:
            tasks = list(islice(Path(f"/proc/{pid}/task").iterdir(), 129))
            inventory_available = 0 < len(tasks) <= 128
            for task in tasks[:128]:
                values = read(task / "children")
                if values is None:
                    inventory_available = False
                else:
                    children.update(int(value) for value in values.split() if value.isdecimal())
        except OSError:
            inventory_available = False
    forks = [process_ticks(child) for child in sorted(children)[:32]]
    return {"launcher": launcher, "child_inventory_available": inventory_available and len(children) <= 32,
            "observed_children": [item for item in forks if item is not None and item["parent_pid"] == pid]}


class Markers:
    """JMH prints its unfinished iteration prompt when it begins."""
    def __init__(self):
        self.partial = b""
        self.benchmark = None
        self.params = None
        self.stage = None

    def consume(self, block):
        rows = (self.partial + block).split(b"\n")
        self.partial = rows.pop()[-8192:]
        for row in rows:
            value = row.strip().decode(errors="replace")
            if value.startswith("# Benchmark: "):
                self.benchmark = value.removeprefix("# Benchmark: ")
                self.params = None
            elif value.startswith("# Parameters: "):
                self.params = value.removeprefix("# Parameters: ")
        value = self.partial.strip()
        if re.fullmatch(rb"# Warmup Iteration\s+\d+:", value):
            self.stage = "warmup"
        elif re.fullmatch(rb"Iteration\s+\d+:", value):
            self.stage = "measurement"
        else:
            self.stage = None


def measurement_topology(cpu, allowed, read_topology=read):
    if cpu not in allowed:
        raise ValueError("selected measurement CPU is not allowed")
    raw = read_topology(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list")
    if raw is None or not raw.strip():
        raise ValueError("measurement CPU sibling topology is unavailable")
    siblings = set()
    for part in raw.strip().split(","):
        match = re.fullmatch(r"(\d+)(?:-(\d+))?", part)
        if match is None:
            raise ValueError("invalid measurement CPU sibling topology")
        start, stop = int(match[1]), int(match[2] or match[1])
        if not 0 <= start <= stop <= 1048575 or stop - start >= 4096:
            raise ValueError("invalid measurement CPU sibling topology")
        selected_range = set(range(start, stop + 1))
        if siblings & selected_range or len(siblings | selected_range) > 4096:
            raise ValueError("invalid measurement CPU sibling topology")
        siblings.update(selected_range)
    if cpu not in siblings:
        raise ValueError("measurement CPU is missing from its sibling topology")
    collector = set(allowed) - siblings
    if not collector:
        raise ValueError("no collector CPU outside the measurement core")
    return sorted(siblings), [min(collector)]


def capture(args, out):
    allowed = sorted(os.sched_getaffinity(0))
    siblings, selected = measurement_topology(args.cpu, allowed)
    # The recorder polls /proc and forwards JMH output during every fork.
    # Keep this owned work off both logical CPUs of the benchmark core.
    os.sched_setaffinity(0, set(selected))
    if sorted(os.sched_getaffinity(0)) != selected:
        raise ValueError("collector affinity differs from its isolated CPU set")
    cgroup = cgroup_path()
    state = Markers()
    start = time.monotonic()
    with args.jar.open("rb") as jar:
        digest = hashlib.file_digest(jar, "sha256").hexdigest()
    meta = {"schema": 2, "phase": args.phase, "expected_cpu": args.cpu,
            "launcher_allowed_affinity": allowed, "measurement_thread_siblings": siblings,
            "collector_affinity": selected, "jar_sha256": digest, "case_id": args.case_id,
            "clock_ticks_per_second": os.sysconf("SC_CLK_TCK"),
            "sampling_interval_seconds": 1}

    child_pid = None

    def snapshot():
        entry = {"time_ns": time.monotonic_ns(), "benchmark": state.benchmark,
                 "params": state.params, "stage": state.stage,
                 "cpu_ticks": cpu_ticks(args.cpu), "throttled_usec": throttled(cgroup),
                 "processes": process_observations(child_pid)}
        print(json.dumps({"sample": entry}), file=out, flush=True)
        return entry

    print(json.dumps({"metadata": meta}), file=out, flush=True)
    samples = [snapshot()]
    command = ["taskset", "--cpu-list", str(args.cpu), *args.command]
    with subprocess.Popen(command, stdout=subprocess.PIPE) as child, selectors.DefaultSelector() as sel:
        child_pid = child.pid
        sel.register(child.stdout, selectors.EVENT_READ)
        deadline = time.monotonic() + 1
        while sel.get_map():
            for key, _ in sel.select(max(0, deadline - time.monotonic())):
                block = os.read(key.fd, 65536)
                if not block:
                    sel.unregister(key.fileobj)
                    continue
                state.consume(block)
                sys.stdout.buffer.write(block)
                sys.stdout.buffer.flush()
            if time.monotonic() >= deadline:
                samples.append(snapshot())
                deadline = time.monotonic() + 1
        status = child.wait()
    samples.append(snapshot())
    availability = {k: sum(s[k] is not None for s in samples)
                    for k in ("cpu_ticks", "throttled_usec")}
    if status:
        quality = "COMMAND_FAILED"
    elif not all(value == len(samples) for value in availability.values()):
        quality = "UNQUALIFIED_MISSING_RESOURCE_EVIDENCE"
    else:
        # Only evidence collection: a shared runner has no approved resource budget yet.
        quality = "OBSERVED_NO_CALIBRATED_BUDGET"
    print(json.dumps({"summary": {"status": status, "quality": quality,
          "sample_count": len(samples), "available_samples": availability,
          "elapsed_seconds": time.monotonic() - start}}), file=out, flush=True)
    return status if status >= 0 else 128 - status


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--phase", required=True, choices=("phase1-base", "phase2-candidate",
                   "phase3-candidate", "phase4-base"))
    p.add_argument("--case-id", required=True)
    p.add_argument("--cpu", required=True, type=int)
    p.add_argument("--jar", required=True, type=Path)
    p.add_argument("--receipt", required=True, type=Path)
    p.add_argument("command", nargs=argparse.REMAINDER)
    args = p.parse_args()
    if args.command[:1] == ["--"]:
        args.command.pop(0)
    if args.command.count("-jar") != 1:
        p.error("expected exactly one Java JAR argument")
    argument = args.command.index("-jar") + 1
    if argument >= len(args.command) or Path(args.command[argument]).resolve() != args.jar.resolve():
        p.error("benchmark and evidence must refer to the same executable JAR")
    try:
        with args.receipt.open("x", encoding="utf-8") as out:
            return capture(args, out)
    except (OSError, ValueError) as err:
        p.exit(2, f"JMH resource evidence: {err}\n")


if __name__ == "__main__":
    sys.exit(main())
