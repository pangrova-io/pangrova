import importlib.util
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest


SCRIPT = Path(__file__).parents[1] / "bin/run-native-tests.py"
SPEC = importlib.util.spec_from_file_location("run_native_tests", SCRIPT)
RUNNER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUNNER)


class RunNativeTestsTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.logs = self.root / "owned"
        self.logs.mkdir()

    def test_passing_and_failing_output_survives_subsequent_real_ctest_discovery(self):
        (self.root / "CTestTestfile.cmake").write_text(
            'add_test(pass-output "' + sys.executable + '" "-c" "print(\\\"passing-diagnostic\\\")")\n'
            'add_test(fail-output "' + sys.executable
            + '" "-c" "print(\\\"failing-diagnostic\\\"); raise SystemExit(3)")\n')
        started = time.time_ns()
        result = subprocess.run(["ctest", "--test-dir", str(self.root), "--output-on-failure"],
                                capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        RUNNER.retain_ctest_log(self.root, self.logs, started)
        original = (self.logs / "ctest.log").read_bytes()
        self.assertIn(b"passing-diagnostic", original)
        self.assertIn(b"failing-diagnostic", original)
        subprocess.run(["ctest", "--test-dir", str(self.root), "--show-only=json-v1"],
                       capture_output=True, text=True, check=True)
        self.assertEqual((self.logs / "ctest.log").read_bytes(), original)
        self.assertNotIn(b"passing-diagnostic",
                         (self.root / "Testing/Temporary/LastTest.log").read_bytes())

    def test_zero_exit_with_recoverable_sanitizer_finding_is_rejected(self):
        diagnostic = "fixture.cc:14:7: runtime error: signed integer overflow"
        (self.root / "CTestTestfile.cmake").write_text(
            f'add_test(recoverable "{sys.executable}" "-c" "print(\\"{diagnostic}\\")")\n')
        started = time.time_ns()
        subprocess.run(["ctest", "--test-dir", str(self.root)], capture_output=True, check=True)
        RUNNER.retain_ctest_log(self.root, self.logs, started)
        with self.assertRaisesRegex(RuntimeError, "Native sanitizer finding.*signed integer overflow"):
            RUNNER.require_clean_sanitizers(self.logs / "ctest.log")

    def test_clean_per_test_log_is_accepted(self):
        log = self.root / "clean.log"
        log.write_text("[ RUN ] Errors.HandleRuntimeError\n[ OK ] Errors.HandleRuntimeError\n")
        RUNNER.require_clean_sanitizers(log)

    def test_old_per_test_log_cannot_be_attributed_to_a_new_invocation(self):
        source = self.root / "Testing/Temporary/LastTest.log"
        source.parent.mkdir(parents=True)
        source.write_text("previous run")
        with self.assertRaisesRegex(RuntimeError, "fresh per-test log"):
            RUNNER.retain_ctest_log(self.root, self.logs, source.stat().st_mtime_ns + 1)
        self.assertFalse((self.logs / "ctest.log").exists())

    def test_artifact_s3_fixture_supplies_only_scoped_loopback_environment(self):
        native = Path(__file__).parents[1]
        with RUNNER.artifact_s3_fixture(native) as environment:
            self.assertRegex(environment["PANGROVA_NATIVE_TEST_ARTIFACT_S3"],
                             r"^https://127\.0\.0\.1:[0-9]+$")
            self.assertIn("localhost", environment["no_proxy"])
            self.assertTrue(Path(environment["PANGROVA_NATIVE_S3_CA_BUNDLE"]).is_file())


if __name__ == "__main__":
    unittest.main()
