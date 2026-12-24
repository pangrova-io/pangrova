import importlib.util
from pathlib import Path
import unittest
from unittest.mock import patch

SCRIPT = Path(__file__).resolve().parents[1] / 'generate-v17-r0-baseline.py'
SPEC = importlib.util.spec_from_file_location('v17_r0_baseline', SCRIPT)
BASELINE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(BASELINE)


class BaselineTest(unittest.TestCase):
    def test_persistence_registry_distinguishes_table_view_and_owner(self):
        rows = BASELINE.persistence_rows(b'# comment\nb\tx\tview\tquery\tderived\na\tx\ttable\tcatalog\tcontrol\n')
        self.assertEqual(['a', 'b'], [row['schema'] for row in rows])
        self.assertEqual('catalog', rows[0]['owner'])
        self.assertEqual('view', rows[1]['kind'])

    def test_duplicate_relation_and_unknown_kind_rejected(self):
        for data in (b'a\tx\ttable\tcatalog\tcontrol\na\tx\tview\tquery\tderived\n',
                     b'a\tx\tmaterialized\tcatalog\tcontrol\n'):
            with self.subTest(data=data), self.assertRaises(ValueError):
                BASELINE.persistence_rows(data)

    def test_migration_changed_bytes_and_unregistered_sql_rejected(self):
        resource = 'db/migration/V1__test.sql'
        path = BASELINE.MIGRATIONS + resource
        actual = b'SELECT 1;\n'
        digest = BASELINE.hashlib.sha256(actual).hexdigest()
        good = f'1\t{digest}\t{resource}\n'.encode()
        entries = {BASELINE.REGISTRY: {'blob': 'b'}, path: {'blob': 'c'}}
        with patch.object(BASELINE, 'blob', side_effect=lambda _, __, p: good if p == BASELINE.REGISTRY else actual):
            self.assertEqual(digest, BASELINE.migration_records(None, entries)[0]['sha256'])
        with patch.object(BASELINE, 'blob', side_effect=lambda _, __, p: good if p == BASELINE.REGISTRY else b'SELECT 2;'):
            with self.assertRaisesRegex(ValueError, 'checksum mismatch'):
                BASELINE.migration_records(None, entries)
        entries[BASELINE.MIGRATIONS + 'db/migration/V2__unregistered.sql'] = {'blob': 'd'}
        with patch.object(BASELINE, 'blob', side_effect=lambda _, __, p: good if p == BASELINE.REGISTRY else actual):
            with self.assertRaisesRegex(ValueError, 'Unregistered'):
                BASELINE.migration_records(None, entries)

    def test_shuffle_versions_are_independent_and_duplicate_is_rejected(self):
        prefix = BASELINE.SHUFFLE_MIGRATIONS
        entries = {prefix + 'V1__shuffle.sql': {'blob': 'a'}}
        with patch.object(BASELINE, 'blob', return_value=b'SELECT 1;'):
            self.assertEqual(1, BASELINE.shuffle_migration_records(None, entries)[0]['version'])
            entries[prefix + 'V1__duplicate.sql'] = {'blob': 'b'}
            with self.assertRaisesRegex(ValueError, 'repeated shuffle'):
                BASELINE.shuffle_migration_records(None, entries)

    def test_pom_leaf_defaults_and_real_aggregator_children(self):
        pom = b'<project xmlns="http://maven.apache.org/POM/4.0.0"><artifactId>module</artifactId></project>'
        self.assertEqual('jar', BASELINE.pom_record(pom, 'pom.xml', 'x')['packaging'])
        aggregate = pom.replace(b'</project>', b'<packaging>pom</packaging><modules><module>child</module></modules></project>')
        self.assertEqual(['child'], BASELINE.pom_record(aggregate, 'pom.xml', 'x')['modules'])

    def test_actual_maven_tree_normalization_and_incomplete_rejection(self):
        log = '\n'.join(('[INFO] --- dependency:3.7.0:tree (default-cli) @ owner ---',
                         '[INFO] org.pangrova:owner:jar:0.1.0-SNAPSHOT',
                         '[INFO] +- a:b:jar:1:compile (optional)', '[INFO] |  \\- a:c:jar:1:compile',
                         '[INFO] BUILD SUCCESS'))
        result = BASELINE.normalize_maven_tree(log, {'owner'})
        self.assertIn('owner\t1\ta:b:jar:1:compile (optional)', result)
        self.assertIn('owner\t2\ta:c:jar:1:compile', result)
        with self.assertRaisesRegex(ValueError, 'complete expected reactor'):
            BASELINE.normalize_maven_tree(log, {'owner', 'missing'})
        with self.assertRaisesRegex(ValueError, 'did not succeed'):
            BASELINE.normalize_maven_tree(log.replace('SUCCESS', 'FAILURE'), {'owner'})

    def test_moving_git_ref_not_baseline(self):
        with self.assertRaisesRegex(ValueError, 'exact 40-character'):
            BASELINE.git_tree(None, 'HEAD')


if __name__ == '__main__':
    unittest.main()
