"""Unit contracts for read-only JMH resource evidence."""
from pathlib import Path
import runpy
import unittest


RECORDER = Path(__file__).resolve().parents[3] / (
    "pangrova-testing/pangrova-testing-benchmark/scripts/record-jmh-resources.py"
)


class JmhResourceCaptureTest(unittest.TestCase):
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
