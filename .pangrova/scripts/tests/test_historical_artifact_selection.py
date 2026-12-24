"""Exercise original workflow identity steps, without building or downloading artifacts."""

import os
from pathlib import Path
import re
import subprocess
import tempfile
import textwrap
import unittest

ROOT = Path(__file__).resolve().parents[3]
WORKFLOW = ROOT / ".github/workflows/ci.yml"
JOBS = ("historical-production-image", "historical-oss-linked")


def identity_script(job):
    workflow = WORKFLOW.read_text(encoding="utf-8")
    section = workflow.split(f"  {job}:\n", 1)[1]
    section = re.split(r"^  [\w-]+:\s*$", section, maxsplit=1, flags=re.MULTILINE)[0]
    step = section.split("      - name: Select exact immutable artifact\n", 1)[1]
    return textwrap.dedent(step.split("        run: |\n", 1)[1])


class HistoricalArtifactSelectionTest(unittest.TestCase):
    def run_selection(self, job, **values):
        script = identity_script(job)
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "outputs"
            output.touch()
            env = {**os.environ, "BUILD": "", "BUILT_ARTIFACT": "", "GITHUB_RUN_ID": "",
                   "LOCKED_ARTIFACT": "", "LOCKED_RUN": "", "GITHUB_OUTPUT": str(output), **values}
            completed = subprocess.run(["bash", "-e", "-c", script], env=env,
                                       capture_output=True, text=True, check=False)
            return completed.returncode, output.read_text(encoding="utf-8")

    def test_exact_built_or_locked_identity(self):
        for job in JOBS:
            with self.subTest(job=job, branch="built"):
                self.assertEqual(self.run_selection(job, BUILD="true", BUILT_ARTIFACT="17", GITHUB_RUN_ID="23",
                                                    LOCKED_ARTIFACT="999", LOCKED_RUN="999"), (0, "artifact-id=17\nrun-id=23\n"))
            with self.subTest(job=job, branch="locked"):
                self.assertEqual(self.run_selection(job, BUILD="false", BUILT_ARTIFACT="999", GITHUB_RUN_ID="999",
                                                    LOCKED_ARTIFACT="41", LOCKED_RUN="43"), (0, "artifact-id=41\nrun-id=43\n"))

    def test_invalid_selection_never_publishes_partial_outputs(self):
        for job in JOBS:
            for values in (
                {"BUILD": "true", "BUILT_ARTIFACT": "17"},
                {"BUILD": "true", "GITHUB_RUN_ID": "23"},
                {"BUILD": "false", "LOCKED_ARTIFACT": "41"},
                {"BUILD": "false", "LOCKED_RUN": "43"},
                {"BUILD": "unknown", "LOCKED_ARTIFACT": "41", "LOCKED_RUN": "43"},
                {"BUILD": "true", "BUILT_ARTIFACT": "17\nrun-id=999", "GITHUB_RUN_ID": "23"},
            ):
                with self.subTest(job=job, values=values):
                    status, output = self.run_selection(job, **values)
                    self.assertNotEqual(status, 0)
                    self.assertEqual(output, "")
