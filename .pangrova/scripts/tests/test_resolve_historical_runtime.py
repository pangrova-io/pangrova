import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[3]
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

    def test_compile_only_source_provenance_and_active_pins(self):
        provenance = json.loads((ROOT / '.pangrova/historical-runtime-source.json').read_text())
        self.assertEqual(provenance['schema'], 2)
        self.assertEqual(provenance['sourceCommit'], MODULE.SOURCE)
        self.assertNotEqual(provenance['originalSourceCommit'], MODULE.SOURCE)
        self.assertNotEqual(provenance['originalSourceTree'], provenance['sourceTree'])
        chain = provenance['derivations']
        self.assertEqual(len(chain), 2)
        parent = provenance['originalSourceCommit']
        for step, path in zip(chain, (
                'pangrova-velox/src/lance/LanceDatasetPublication.h',
                'pangrova-velox/src/lance/NativeRealtimeEventControl.cpp')):
            self.assertEqual(step['parentCommit'], parent)
            self.assertNotEqual(step['sourceCommit'], parent)
            self.assertEqual(step['compileOnlyDelta']['path'], path)
            self.assertNotEqual(step['compileOnlyDelta']['originalBlob'],
                                step['compileOnlyDelta']['sourceBlob'])
            parent = step['sourceCommit']
        self.assertEqual(parent, MODULE.SOURCE)
        self.assertEqual(chain[-1]['sourceTree'], provenance['sourceTree'])
        active_pins = {
            '.github/workflows/ci.yml': 7,
            '.pangrova/scripts/compile-historical-oss-fixture.sh': 1,
            '.pangrova/scripts/record-feature-acceptance.py': 1,
            '.pangrova/scripts/resolve-historical-runtime.py': 1,
            '.pangrova/scripts/stage-historical-linked-runtime.sh': 1,
            '.pangrova/scripts/stage-historical-production-runtime.sh': 1,
            '.pangrova/scripts/tests/test_gate_policy.py': 1,
            '.pangrova/scripts/tests/test_stage_historical_production_runtime.py': 1,
            ('pangrova-testing/pangrova-testing-integration-tests/src/test/java/'
             'org/pangrova/testing/integration/e2e/speculation/LocalRuntimeArtifacts.java'): 1,
        }
        for path, expected_count in active_pins.items():
            with self.subTest(path=path):
                body = (ROOT / path).read_text()
                self.assertEqual(body.count(MODULE.SOURCE), expected_count)
                self.assertNotIn(provenance['originalSourceCommit'], body)
                self.assertNotIn(chain[0]['sourceCommit'], body)

    def test_historical_lock_cannot_relabel_original_source(self):
        self.write()
        lock = json.loads(self.lock.read_text())
        provenance = json.loads((ROOT / '.pangrova/historical-runtime-source.json').read_text())
        for source in (provenance['originalSourceCommit'],
                       provenance['derivations'][0]['sourceCommit']):
            with self.subTest(source=source):
                lock['sourceCommit'] = source
                self.lock.write_text(json.dumps(lock))
                with self.assertRaises(ValueError):
                    self.resolve()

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
