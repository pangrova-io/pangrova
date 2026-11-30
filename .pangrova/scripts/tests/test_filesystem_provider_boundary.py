"""Prevent storage SDK dependencies from spreading beyond provider adapters."""
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[3]
JAVA_SDK = re.compile(r'\b(?:software\.amazon\.awssdk\.services\.s3|com\.aliyun\.oss)\.')
NATIVE_SDK = re.compile(r'^\s*#\s*include\s*[<"](?:aws/s3/|alibabacloud/oss/)', re.MULTILINE)

# Existing transition boundaries, not permission for new callers. Remove entries
# as each consumer moves to the filesystem contract; never add business logic here.
TRANSITION_JAVA = frozenset({
    'pangrova-connector/pangrova-connector-iceberg/src/main/java/org/pangrova/connector/iceberg/IcebergOssStorage.java',
    'pangrova-connector/pangrova-connector-iceberg/src/main/java/org/pangrova/connector/iceberg/IcebergS3Storage.java',
    'pangrova-shuffle/pangrova-shuffle-service/src/main/java/org/pangrova/shuffle/server/S3ShuffleObjectStorage.java',
    'pangrova-worker/src/main/java/org/pangrova/worker/copy/CopySourceStagingCommand.java',
    'pangrova-worker/src/main/java/org/pangrova/worker/copy/S3VersionedCopyStager.java',
})
JAVA_ADAPTERS = (
    'pangrova-filesystem/pangrova-filesystem-s3/src/main/java/',
    'pangrova-filesystem/pangrova-filesystem-oss/src/main/java/',
)
NATIVE_ADAPTERS = ('pangrova-worker-native/src/providers/oss/', 'pangrova-worker-native/src/providers/s3/')


def direct_java_violation(path, source):
    return (JAVA_SDK.search(source) is not None
            and not path.startswith(JAVA_ADAPTERS)
            and path not in TRANSITION_JAVA)


class FilesystemProviderBoundaryTest(unittest.TestCase):
    def test_java_production_sdk_is_confined(self):
        violations = []
        for file in ROOT.rglob('*.java'):
            path = file.relative_to(ROOT).as_posix()
            if '/src/main/java/' in path and direct_java_violation(path, file.read_text(encoding='utf-8')):
                violations.append(path)
        self.assertEqual([], sorted(violations), 'Use the filesystem API and its provider adapters')

    def test_native_storage_sdk_headers_are_confined(self):
        violations = []
        for file in (ROOT / 'pangrova-worker-native/src').rglob('*'):
            if file.suffix not in {'.h', '.hpp', '.cpp', '.cc', '.cxx'} or not file.is_file():
                continue
            path = file.relative_to(ROOT).as_posix()
            if not path.startswith(NATIVE_ADAPTERS) and NATIVE_SDK.search(file.read_text(encoding='utf-8')):
                violations.append(path)
        self.assertEqual([], sorted(violations), 'Use the Native storage provider boundary')

    def test_no_new_downstream_sdk_access(self):
        path = 'pangrova-query/src/main/java/example/Planner.java'
        for source in ('import software.amazon.awssdk.services.s3.S3Client;',
                       'com.aliyun.oss.OSS client;'):
            with self.subTest(source=source):
                self.assertTrue(direct_java_violation(path, source))
        self.assertFalse(direct_java_violation(path, 'import org.pangrova.filesystem.api.object.ObjectStoreAccessor;'))


if __name__ == '__main__':
    unittest.main()
