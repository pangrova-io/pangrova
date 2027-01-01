"""Exercise the local summarizer and the composite action's actual failure handling."""

import os
from pathlib import Path
import runpy
import subprocess
import tempfile
import textwrap
import unittest

ROOT = Path(__file__).resolve().parents[3]
summarize = runpy.run_path(str(ROOT / ".pangrova/scripts/ci_failure_summary.py"))["summarize"]


class FailureSummaryTest(unittest.TestCase):
    def test_errors_have_context_and_a_global_bound(self):
        lines = ["\x1b[31merror[E123]: missing\x1b[0m", "  --> file.rs:1", "error[E123]: missing"]
        lines += [f"FAILED: {n}" + "x" * 5000 for n in range(1000)]
        result = list(summarize(lines))
        self.assertEqual(result[:2], ["1: error[E123]: missing", "2: --> file.rs:1"])
        self.assertEqual(sum("missing" in line for line in result), 1)
        self.assertIn("FAILED: 999", result[-1])
        self.assertLessEqual(len(result), 16)
        self.assertTrue(all(len(line) <= 250 for line in result))

    def test_pipeline_failure_keeps_the_log_and_one_escaped_annotation(self):
        action = (ROOT / ".github/actions/run-native-step/action.yml").read_text()
        body = textwrap.dedent(action.split("      run: |\n", 1)[1])
        with tempfile.TemporaryDirectory() as space:
            summary = Path(space, "summary")
            env = dict(os.environ, RUNNER_TEMP=space, GITHUB_WORKSPACE=str(ROOT),
                       GITHUB_STEP_SUMMARY=str(summary), LOG_NAME="unit", FAILURE_TITLE="failure",
                       STEP_COMMAND="echo 'error: first 50%'; echo detail; echo repeat; (exit 7) | cat")
            proc = subprocess.run(["bash", "-ec", body], env=env, text=True, capture_output=True)
            self.assertEqual(proc.returncode, 7)
            self.assertIn("::error::1: error: first 50%25", proc.stdout)
            self.assertEqual(proc.stdout.count("::error::"), 1)
            self.assertIn("2: detail", summary.read_text())
            self.assertNotIn("::error::", summary.read_text())
            self.assertEqual(Path(space, "unit.log").read_text(), "error: first 50%\ndetail\nrepeat\n")
