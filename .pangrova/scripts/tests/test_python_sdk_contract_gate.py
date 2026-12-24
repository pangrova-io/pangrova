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

ROBOT_METHOD = gate.ROBOT_CASE.rsplit(".", 1)[1]
ROBOT_FIXTURE = f"""
class MultimodalTrainingCaseTest(unittest.TestCase):
    def {ROBOT_METHOD}(self): self.assertTrue(True)
"""


def passing_suite(name):
    return PASSING + ROBOT_FIXTURE if name == gate.TRAINING_CASES_SUITE else PASSING


class PythonSdkContractGateTest(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.core = Path(work.name) / "core"
        self.acceptance = Path(work.name) / "acceptance"
        for root, names in ((self.core, gate.CORE_SUITES), (self.acceptance, gate.ACCEPTANCE_SUITES)):
            root.mkdir()
            for name in names:
                (root / name).write_text(passing_suite(name))

    def run_gate(self, *, isolated=False, robot_only=False):
        command = [sys.executable] + (["-I"] if isolated else [])
        command.extend([str(RUNNER), str(self.core), str(self.acceptance)])
        if robot_only:
            command.append("--robot-only")
        return subprocess.run(command, capture_output=True, text=True, check=False)

    def test_all_suites_execute(self):
        result = self.run_gate()
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn("Ran 1 test ", result.stderr)
        core_count = len(gate.CORE_SUITES) + len(gate.ACCEPTANCE_SUITES) - 1
        self.assertIn(f"Ran {core_count} tests ", result.stderr)
        self.assertEqual(core_count + 1, result.stderr.count("test_contract ("))

    def test_exact_robot_case_is_mandatory_and_disjoint(self):
        ordinary = self.run_gate()
        robot = self.run_gate(robot_only=True, isolated=True)
        self.assertEqual(ordinary.returncode, 0, ordinary.stderr)
        self.assertEqual(robot.returncode, 0, robot.stderr)
        self.assertNotIn(ROBOT_METHOD, ordinary.stderr)
        self.assertIn(ROBOT_METHOD, robot.stderr)
        self.assertIn("Ran 1 test ", robot.stderr)
        self.assertNotIn("test_contract (", robot.stderr)

        suite = self.core / gate.TRAINING_CASES_SUITE
        suite.write_text(PASSING)
        for robot_only in (False, True):
            result = self.run_gate(robot_only=robot_only)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("discovered exactly once", result.stderr)

    def test_robot_skip_is_not_a_pass(self):
        suite = self.core / gate.TRAINING_CASES_SUITE
        suite.write_text(PASSING + ROBOT_FIXTURE.replace("self.assertTrue(True)",
                                                       "self.skipTest('robot runtime missing')"))
        result = self.run_gate(robot_only=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("LeRobot contract failed or skipped", result.stderr)

    def test_file_consumer_runs_in_fresh_interpreter_with_same_isolation_mode(self):
        with tempfile.TemporaryDirectory() as temp:
            for root, name in ((self.core, "test_client.py"),
                               (self.acceptance, gate.FILE_CONSUMER_SUITE)):
                target = Path(temp) / name
                (root / name).write_text(PASSING.replace("import unittest", "import unittest, os, sys\nfrom pathlib import Path")
                    .replace("self.assertTrue(True)", "self.assertTrue(sys.flags.isolated); "
                             f"Path({str(target)!r}).write_text(str(os.getpid()))"))
            result = self.run_gate(isolated=True)
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertNotEqual((Path(temp) / "test_client.py").read_text(),
                                (Path(temp) / gate.FILE_CONSUMER_SUITE).read_text())

    def test_every_empty_core_is_rejected(self):
        for name in sorted(gate.CORE_SUITES):
            with self.subTest(name=name):
                path = self.core / name
                path.write_text("# Empty suite\n")
                result = self.run_gate()
                self.assertNotEqual(0, result.returncode)
                self.assertIn(f"Required SDK contract suite is empty: {name}", result.stderr)
                path.write_text(passing_suite(name))

    def test_missing_core_and_acceptance_are_rejected(self):
        for root, name in ((self.core, "test_client.py"), (self.acceptance, "test_consumer_contract.py"),
                           (self.acceptance, gate.FILE_CONSUMER_SUITE)):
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
        for path in (self.core / "test_client.py", self.core / "test_external_training_framework_examples.py",
                     self.acceptance / gate.FILE_CONSUMER_SUITE):
            for statement in ("self.fail('ordinary failure')", "self.skipTest('required dependency missing')"):
                with self.subTest(suite=path.name, statement=statement):
                    path.write_text(PASSING.replace("self.assertTrue(True)", statement))
                    result = self.run_gate()
                    self.assertNotEqual(0, result.returncode)
                    self.assertIn("SDK contract tests failed or skipped", result.stderr)
                    path.write_text(PASSING)
