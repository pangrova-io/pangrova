"""Unit contracts for read-only JMH resource evidence."""
from pathlib import Path
import runpy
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
