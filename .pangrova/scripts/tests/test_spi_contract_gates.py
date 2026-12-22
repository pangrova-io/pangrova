"""Domain API artifacts must include their API and SPI packages in both contract gates."""
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPTS = Path(__file__).resolve().parents[1]


class SpiContractGatesTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        scripts = self.root / '.pangrova/scripts'
        scripts.mkdir(parents=True)
        for name in ('check-spi-annotations.sh', 'check-spi-stability.sh'):
            (scripts / name).write_text((SCRIPTS / name).read_text())
        self.baseline = scripts / '.spi-annotation-baseline.txt'
        self.baseline.write_text('')
        (self.root / '.pangrova/modules.yaml').write_text(
            'artifacts:\n  pangrova-indexing-api:\n    path: pangrova-indexing/pangrova-indexing-api\n')
        self.source = self.root / 'pangrova-indexing/pangrova-indexing-api/src/main/java/example/Contract.java'
        self.source.parent.mkdir(parents=True)

    def tearDown(self):
        self.temp.cleanup()

    def gate(self, name):
        return subprocess.run(['bash', str(self.root / '.pangrova/scripts' / name)],
                              capture_output=True, text=True)

    def test_domain_api_rejects_missing_stability_annotation(self):
        self.source.write_text('package example;\npublic interface Contract {}\n')
        result = self.gate('check-spi-annotations.sh')
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn('NEW unannotated public SPI', result.stderr)
        self.assertIn('pangrova-indexing/pangrova-indexing-api/src/main/java/example/Contract.java', result.stderr)
        self.source.write_text('package example;\n@Experimental\npublic interface Contract {}\n')
        result = self.gate('check-spi-annotations.sh')
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_annotation_gate_counts_api_and_single_jar_contracts_once(self):
        self.source.write_text('@Stable(since = "1")\npublic interface Contract {}\n')
        api = self.root / 'pangrova-file/src/main/java/org/pangrova/file/api'
        api.mkdir(parents=True)
        (api / 'File.java').write_text('@Internal\npublic abstract class File {}\n')
        (api / 'annotation').mkdir()
        (api / 'annotation/Marker.java').write_text('public interface Marker {}\n')
        (api / 'NotAContract.java').write_text('public class NotAContract {}\n')
        result = self.gate('check-spi-annotations.sh')
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn('Annotated public types: 2', result.stdout)
        self.assertIn('Baseline (pre-existing gap): 0', result.stdout)

    def test_annotation_gate_reports_new_and_stale_entries_together(self):
        contract = self.source.relative_to(self.root).as_posix()
        self.source.write_text('public interface Contract {}\n')
        self.baseline.write_text(f'# historical entries\n\n{contract}\n{contract}\n')
        result = self.gate('check-spi-annotations.sh')
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn('Baseline (pre-existing gap): 1', result.stdout)

        self.source.write_text('@Internal\npublic interface Contract {}\n')
        self.source.with_name('Later.java').write_text(
            'public interface Later {\n    @Internal void method();\n}\n')
        self.source.with_name('Earlier.java').write_text(
            '@StableAlias\npublic abstract class Earlier {}\n')
        result = self.gate('check-spi-annotations.sh')
        self.assertEqual(1, result.returncode, result.stderr)
        self.assertIn('2 NEW unannotated public SPI type(s)', result.stderr)
        self.assertLess(result.stderr.index('Earlier.java'), result.stderr.index('Later.java'))
        self.assertIn('1 baseline entry(ies) are stale', result.stderr)
        self.assertIn(contract, result.stderr)
        self.source.unlink()
        result = self.gate('check-spi-annotations.sh')
        self.assertEqual(1, result.returncode, result.stderr)
        self.assertIn('1 baseline entry(ies) are stale', result.stderr)

    def test_domain_api_stable_contract_requires_production_implementation(self):
        self.source.write_text('package example;\n@Stable(since = "0.1")\n'
                               'public interface Contract {}\n')
        result = self.gate('check-spi-stability.sh')
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn('zero implementors', result.stderr)
        test = self.root / 'pangrova-provider/src/test/java/example/ImplementationTest.java'
        test.parent.mkdir(parents=True)
        test.write_text('package example;\nclass ImplementationTest implements Contract {}\n')
        result = self.gate('check-spi-stability.sh')
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        main = self.root / 'pangrova-provider/src/main/java/example/Implementation.java'
        main.parent.mkdir(parents=True)
        main.write_text('package example;\nclass Implementation implements Contract {}\n')
        result = self.gate('check-spi-stability.sh')
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)


if __name__ == '__main__':
    unittest.main()
