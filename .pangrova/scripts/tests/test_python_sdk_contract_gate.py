"""Test the actual permanent discovery gate with small independent unit suites."""
import importlib.util
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


RUNNER = Path(__file__).resolve().parents[1] / "run_python_sdk_contracts.py"
SPEC = importlib.util.spec_from_file_location("sdk_gate", RUNNER)
gate = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(gate)
PASSING = "import unittest\nclass TestContract(unittest.TestCase):\n    def test_contract(self): self.assertTrue(True)\n"


class PythonSdkContractGateTest(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.core = Path(work.name) / "core"
        self.acceptance = Path(work.name) / "acceptance"
        for root, names in ((self.core, gate.CORE_SUITES), (self.acceptance, gate.ACCEPTANCE_SUITES)):
            root.mkdir()
            for name in names:
                (root / name).write_text(PASSING)

    def run_gate(self):
        return subprocess.run(
            [sys.executable, str(RUNNER), str(self.core), str(self.acceptance)],
            capture_output=True, text=True, check=False)

    def test_all_suites_execute(self):
        result = self.run_gate()
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn("Ran 9 tests", result.stderr)

    def test_every_empty_core_is_rejected(self):
        for name in sorted(gate.CORE_SUITES):
            with self.subTest(name=name):
                path = self.core / name
                path.write_text("# Empty suite\n")
                result = self.run_gate()
                self.assertNotEqual(0, result.returncode)
                self.assertIn(f"Required SDK contract suite is empty: {name}", result.stderr)
                path.write_text(PASSING)

    def test_missing_core_and_acceptance_are_rejected(self):
        for root, name in ((self.core, "test_client.py"), (self.acceptance, "test_consumer_contract.py")):
            with self.subTest(name=name):
                path = root / name
                path.unlink()
                result = self.run_gate()
                self.assertNotEqual(0, result.returncode)
                self.assertIn("contract suites are missing", result.stderr)
                path.write_text(PASSING)

    def test_every_empty_acceptance_is_rejected(self):
        for name in sorted(gate.ACCEPTANCE_SUITES):
            with self.subTest(name=name):
                path = self.acceptance / name
                path.write_text("# Empty suite\n")
                result = self.run_gate()
                self.assertNotEqual(0, result.returncode)
                self.assertIn(f"Required acceptance fixture contract suite is empty: {name}", result.stderr)
                path.write_text(PASSING)

    def test_failed_or_skipped_test_is_rejected(self):
        path = self.core / "test_client.py"
        for statement in ("self.fail('ordinary failure')", "self.skipTest('required dependency missing')"):
            with self.subTest(statement=statement):
                path.write_text(PASSING.replace("self.assertTrue(True)", statement))
                result = self.run_gate()
                self.assertNotEqual(0, result.returncode)
                self.assertIn("SDK contract tests failed or skipped", result.stderr)
