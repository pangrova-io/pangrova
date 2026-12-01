"""Keep the pinned Iceberg buildscript's plugin and transitive repositories explicit."""

import hashlib
from pathlib import Path
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / '.pangrova/scripts/build-iceberg-sdk-candidate.sh'
PATCH = ROOT / ('pangrova-connector/pangrova-connector-iceberg/patches/'
                'iceberg-gradle-plugin-repositories.patch')


class IcebergGradleRepositoriesTest(unittest.TestCase):
    def test_actual_patch_applies_only_to_the_pinned_repository_block(self):
        with tempfile.TemporaryDirectory() as directory:
            build = Path(directory) / 'build.gradle'
            before = ('\n' * 23 + 'buildscript {\n  repositories {\n'
                      '    gradlePluginPortal()\n  }\n  dependencies {\n'
                      "    classpath 'com.diffplug.spotless:spotless-plugin-gradle:8.4.0'\n"
                      '  }\n}\n')
            build.write_text(before)
            subprocess.run(['git', 'apply', '--check', str(PATCH)], cwd=directory, check=True)
            subprocess.run(['git', 'apply', str(PATCH)], cwd=directory, check=True)
            self.assertEqual(build.read_text(), before.replace('    gradlePluginPortal()',
                                                               '    mavenCentral()\n    gradlePluginPortal()'))
            subprocess.run(['git', 'apply', '--reverse', str(PATCH)], cwd=directory, check=True)
            self.assertEqual(build.read_text(), before)

    def test_buildscript_pins_checks_and_applies_repository_patch_before_build(self):
        script = SCRIPT.read_text()
        digest = hashlib.sha256(PATCH.read_bytes()).hexdigest()
        self.assertIn(f'repository_patch_sha256="{digest}"', script)
        self.assertIn('Iceberg Gradle repository patch checksum mismatch', script)
        self.assertLess(script.index('actual_repository_patch_sha256='), script.index('curl --fail'))
        self.assertLess(script.index('patch -p1 -d "$source_root" < "$repository_patch_file"'),
                        script.index(':iceberg-core:test --tests'))
        self.assertIn('repository_patch_sha256=%s', script)
        self.assertEqual(script.count('"$gradle_bin" "${gradle_repository_args[@]}"'), 2)
        self.assertIn(':iceberg-core:test --tests org.apache.iceberg.avro.TestFixedByteBufferWriter', script)
        for module in ('api', 'bundled-guava', 'common', 'core', 'aws', 'aliyun', 'orc', 'parquet'):
            self.assertEqual(script.count(f':iceberg-{module}:publishToMavenLocal'), 1)
        subprocess.run(['bash', '-n', str(SCRIPT)], check=True)


if __name__ == '__main__':
    unittest.main()
