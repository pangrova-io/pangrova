"""Unit contracts for read-only JMH resource evidence."""
from pathlib import Path
import runpy
import os
import json
import subprocess
import sys
import unittest


RECORDER = Path(__file__).resolve().parents[3] / (
    "pangrova-testing/pangrova-testing-benchmark/scripts/record-jmh-resources.py"
)


class JmhResourceCaptureTest(unittest.TestCase):
    def test_live_owned_launcher_and_child_proc_observations(self):
        functions = runpy.run_path(str(RECORDER))
        reader = functions["process_observations"]
        # Real owned process tree, not a JMH/JIT/GC qualification. Child exits
        # only when the fixture closes its original stdin.
        command = [sys.executable, "-c",
                   "import subprocess,sys; p=subprocess.Popen([sys.executable,'-c','import sys;sys.stdin.read()']);"
                   "print(p.pid,flush=True);p.wait()"]
        with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as launcher:
            try:
                child = int(launcher.stdout.readline())
                observed = reader(launcher.pid)
                self.assertEqual(observed["launcher"]["pid"], launcher.pid)
                self.assertEqual(functions["process_ticks"](child)["parent_pid"], launcher.pid)
                if observed["child_inventory_available"]:
                    self.assertIn(child, [item["pid"] for item in observed["observed_children"]])
                else:
                    # Some guests expose /proc/<pid>/stat without the task
                    # children inventory. Do not infer there are no forks.
                    self.assertIsNone(functions["read"](f"/proc/{launcher.pid}/task/{launcher.pid}/children"))
                self.assertTrue(all(item["parent_pid"] == launcher.pid
                                    for item in observed["observed_children"]))
            finally:
                launcher.stdin.close()
                launcher.wait(timeout=5)

    def test_measurement_collector_excludes_all_smt_siblings(self):
        topology = runpy.run_path(str(RECORDER))["measurement_topology"]
        self.assertEqual(topology(0, [0, 1, 2, 3], lambda _: "0-1\n"), ([0, 1], [2]))
        self.assertEqual(topology(4, [2, 4, 6], lambda _: "4,12\n"), ([4, 12], [2]))
        for raw in (None, "", "not-a-list", "1", "0-9999999", "3-1", "0,0", "0-1,1"):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                topology(0, [0, 1, 2, 3], lambda _: raw)
        with self.assertRaisesRegex(ValueError, "no collector"):
            topology(0, [0, 1], lambda _: "0-1")

    def test_owned_child_can_pin_to_measurement_cpu_after_collector_pin(self):
        allowed = sorted(os.sched_getaffinity(0))
        if len(allowed) < 2:
            topology = runpy.run_path(str(RECORDER))["measurement_topology"]
            with self.assertRaisesRegex(ValueError, "no collector"):
                topology(allowed[0], allowed, lambda _: str(allowed[0]))
            return
        measurement, collector = allowed[:2]
        # A real owned Linux process affinity test, not physical-host attestation.
        command = [sys.executable, "-c",
                   "import os,sys,json,subprocess; m,c=map(int,sys.argv[1:]);"
                   "os.sched_setaffinity(0,{c}); p=subprocess.check_output(['taskset','--cpu-list',str(m),"
                   "sys.executable,'-c','import os,json; print(json.dumps(sorted(os.sched_getaffinity(0))))'],text=True);"
                   "print(json.dumps([sorted(os.sched_getaffinity(0)),json.loads(p)]))",
                   str(measurement), str(collector)]
        self.assertEqual(json.loads(subprocess.check_output(command, text=True)), [[collector], [measurement]])

    def test_nested_output_keeps_benchmark_role_and_window(self):
        markers = runpy.run_path(str(RECORDER))["Markers"]()
        markers.consume(b"# Benchmark: package.Clazz.work\n# Parameters: (size = 1000)\n")
        self.assertEqual(markers.benchmark, "package.Clazz.work")
        self.assertEqual(markers.params, "(size = 1000)")
        self.assertIsNone(markers.stage)
        markers.consume(b"# Warmup Iteration    ")
        self.assertIsNone(markers.stage)
        markers.consume(b"1: ")
        self.assertEqual(markers.stage, "warmup")
        markers.consume(b"1.5 ops/us\nIteration   1: ")
        self.assertEqual(markers.stage, "measurement")
        markers.consume(b"2.0 ops/us\n")
        self.assertIsNone(markers.stage)
        markers.consume(b"# Benchmark: package.Other.next\nIteration   1: ")
        self.assertEqual(markers.benchmark, "package.Other.next")
        self.assertIsNone(markers.params)
        self.assertEqual(markers.stage, "measurement")
