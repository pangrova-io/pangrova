"""Boundary tests for the pinned historical upgrade artifact verifier.

Docker and the old stage script are explicit test doubles here; the production CI
must supply and verify the real historical image and run the actual old runtime.
"""
import hashlib
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / '.pangrova/scripts/stage-historical-production-runtime.sh'
PRIOR = 'c45fc83a43efd22dd7f4dcdeb48ade33f9196d55'
IMAGE = 'sha256:' + 'a' * 64


class HistoricalRuntimeStageTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        self.archive = root / 'image.tar.gz'
        self.archive.write_bytes(b'fixture only; not a Docker image')
        self.sha = hashlib.sha256(self.archive.read_bytes()).hexdigest()
        self.stage = root / 'stage'
        self.stage.mkdir()
        self.checkout = root / 'checkout'
        old_script = self.checkout / '.pangrova/scripts/stage-production-regression-native.sh'
        old_script.parent.mkdir(parents=True)
        old_script.write_text('printf "stage:%s\\n" "$*" >> "$CALLS"\nprintf "old-bundle\\n"\n')
        self.calls = root / 'calls.log'
        bin_dir = root / 'bin'
        bin_dir.mkdir()
        self.mock(bin_dir / 'git', '''#!/usr/bin/env bash
if [[ "$3" == rev-parse ]]; then printf '%s\\n' "$OLD_COMMIT"; else printf '%s' "$DIRTY"; fi
''')
        self.mock(bin_dir / 'docker', '''#!/usr/bin/env bash
printf 'docker:%s\\n' "$*" >> "$CALLS"
if [[ "$2" == inspect ]]; then
    if [[ "$4" == '{{.Id}}' ]]; then printf '%s\\n' "$ACTUAL_IMAGE"; else printf '%s\\n' "$ACTUAL_REVISION"; fi
fi
''')
        self.env = dict(os.environ, PATH=f'{bin_dir}:{os.environ["PATH"]}',
                        OLD_COMMIT=PRIOR, DIRTY='', ACTUAL_IMAGE=IMAGE,
                        ACTUAL_REVISION=PRIOR, CALLS=str(self.calls))

    @staticmethod
    def mock(path, body):
        path.write_text(body)
        path.chmod(0o755)

    def run_stage(self, sha=None, image=None):
        return subprocess.run(['bash', str(SCRIPT), str(self.archive), sha or self.sha,
                               image or IMAGE, str(self.checkout), str(self.stage)],
                              env=self.env, capture_output=True, text=True)

    def assert_rejected_before_docker(self, result):
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.calls.exists())

    def test_exact_artifact_reaches_only_pinned_original_stage(self):
        result = self.run_stage()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), 'old-bundle')
        calls = self.calls.read_text()
        self.assertIn('docker:image load', calls)
        self.assertIn(f'stage:{IMAGE} {self.stage} {PRIOR}', calls)

    def test_digest_mismatch_never_loads(self):
        self.assert_rejected_before_docker(self.run_stage(sha='b' * 64))

    def test_wrong_checkout_never_loads(self):
        self.env['OLD_COMMIT'] = 'b' * 40
        self.assert_rejected_before_docker(self.run_stage())

    def test_dirty_checkout_never_loads(self):
        self.env['DIRTY'] = ' M tracked'
        self.assert_rejected_before_docker(self.run_stage())

    def test_nonempty_stage_never_loads(self):
        (self.stage / 'existing').write_text('preserve')
        self.assert_rejected_before_docker(self.run_stage())
        self.assertEqual((self.stage / 'existing').read_text(), 'preserve')

    def test_wrong_revision_never_stages(self):
        self.env['ACTUAL_REVISION'] = 'b' * 40
        result = self.run_stage()
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn('stage:', self.calls.read_text())

    def test_wrong_image_never_stages(self):
        self.env['ACTUAL_IMAGE'] = 'sha256:' + 'b' * 64
        result = self.run_stage()
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn('stage:', self.calls.read_text())

    def test_noncanonical_digest_never_loads(self):
        self.assert_rejected_before_docker(self.run_stage(image='latest'))


if __name__ == '__main__':
    unittest.main()
