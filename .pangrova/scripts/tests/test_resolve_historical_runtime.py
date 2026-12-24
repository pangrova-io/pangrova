import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / 'resolve-historical-runtime.py'
SPEC = importlib.util.spec_from_file_location('historical_runtime', SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class HistoricalRuntimeTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.lock = Path(self.temp.name) / 'lock.json'
        self.kind = 'production-image'
        self.entry = {'runId': 11, 'artifactId': 22,
                      'artifactName': f'historical-{self.kind}-{MODULE.SOURCE}-1',
                      'digest': 'sha256:' + 'a' * 64}
        self.observed = {'id': 22, 'name': self.entry['artifactName'],
                         'digest': self.entry['digest'], 'expired': False,
                         'workflow_run': {'id': 11}}

    def resolve(self):
        return MODULE.resolve(self.kind, self.lock, 'owner/repository', lambda _, __: self.observed)

    def write(self):
        self.lock.write_text(json.dumps({'schema': 1, 'sourceCommit': MODULE.SOURCE,
                                        'productionImage': self.entry, 'ossLinked': {}}))

    def test_missing_lock_builds_exact_prior(self):
        self.assertEqual(self.resolve(), {'build': 'true'})

    def test_valid_lock_reuses_artifact_id_not_latest_name(self):
        self.write()
        self.assertEqual(self.resolve(), {'build': 'false', 'artifact-id': '22', 'run-id': '11'})

    def test_expired_wrong_artifact_or_digest_fail_not_rebuild(self):
        self.write()
        original = self.observed.copy()
        for field, value in [('expired', True), ('id', 33), ('digest', 'sha256:' + 'b' * 64),
                             ('workflow_run', {'id': 12}), ('name', 'latest')]:
            with self.subTest(field=field):
                self.observed = dict(original, **{field: value})
                with self.assertRaises(ValueError):
                    self.resolve()

    def test_noncanonical_lock_rejected(self):
        self.entry['artifactId'] = '22'
        self.write()
        with self.assertRaises(ValueError):
            self.resolve()


if __name__ == '__main__':
    unittest.main()
