"""Test the real native gate's exit handling and bounded diagnostics."""
import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest

ROOT = Path(__file__).resolve().parents[3]
WORKFLOW = (ROOT / '.github/workflows/native-platform.yml').read_text(encoding='utf-8')


def step(name):
    return WORKFLOW.split('      - name: ' + name + '\n', 1)[1].split('\n      - name: ', 1)[0]


class CatalogueDiagnosticControlTest(unittest.TestCase):
    def test_actual_comparison_keeps_every_error_failed_and_classifies_only_the_reserved_code(self):
        body = step('Compare the unmodified Native catalogue with the checkout contract')
        self.assertNotIn('continue-on-error', body)
        command = textwrap.dedent(body.split('        run: |\n', 1)[1])
        for code in (0, 1, 2, 42, 126, 127):
            with self.subTest(code=code), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                java = root / 'java'
                java.write_text('#!/bin/sh\nexit "$TEST_STATUS"\n', encoding='utf-8')
                java.chmod(0o755)
                (root / 'native-java-fixture').mkdir()
                (root / 'native-java-fixture/classpath.txt').write_text('real-fixture-classpath\n')
                marker = root / 'out'
                marker.touch()
                result = subprocess.run(['bash', '-eo', 'pipefail', '-c', command], cwd=root, text=True,
                                        capture_output=True, env=dict(os.environ,
                                            PATH=f'{root}{os.pathsep}{os.environ["PATH"]}',
                                            RUNNER_TEMP=directory, GITHUB_OUTPUT=str(marker),
                                            TEST_STATUS=str(code)))
                self.assertEqual(code, result.returncode, result.stderr)
                self.assertEqual('catalogue-content-mismatch=true\n' if code == 42 else '', marker.read_text())

    def test_diagnostic_is_an_exact_pr_only_post_gate_and_can_never_supply_a_fixture(self):
        body = step('Diagnose a Native catalogue content mismatch')
        for condition in ("failure() && !cancelled() && github.event_name == 'pull_request'",
                          "steps.native-cmake-build.outcome == 'success'",
                          "steps.native-catalogue-capture.outcome == 'success'",
                          "steps.native-layout.outcome == 'success'",
                          "steps.native-jni.outcome == 'success'",
                          "steps.native-catalogue-compare.outcome == 'failure'",
                          "steps.native-catalogue-compare.outputs.catalogue-content-mismatch == 'true'"):
            self.assertIn(condition, body)
        self.assertIn('timeout-minutes: 3', body)
        self.assertIn('--no-tests=error --output-on-failure --timeout 30', body)
        self.assertIn('OverwritingLiveSimpleEntryKeepsTheAdmittedValueAndFactoryOwner', body)
        self.assertIn('EqualPriorityDistinctSimpleOverloadsHaveOneStableLiveAndOwnedWinner', body)
        for forbidden in ('upload-artifact', 'GITHUB_OUTPUT', 'GITHUB_ENV', '--output-junit',
                          'continue-on-error', 'sudo', '--gtest_filter=*'):
            self.assertNotIn(forbidden, body)
        for normal in ('Run native tests (GTest via CTest)', 'Stage native library for classifier JAR',
                       'Upload native library', 'Upload classifier JAR'):
            part = step(normal)
            self.assertNotIn('always()', part)
            self.assertNotIn('failure()', part)
