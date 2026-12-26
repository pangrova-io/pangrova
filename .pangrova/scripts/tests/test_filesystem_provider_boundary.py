"""Prevent storage SDK dependencies from spreading beyond provider adapters."""
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[3]
JAVA_SDK = re.compile(
    r'\b(?:software\.amazon\.awssdk\.services\.s3|com\.aliyun\.oss|'
    r'com\.aliyun\.sdk\.service\.oss2)\.'
)
NATIVE_SDK = re.compile(
    r'^\s*#\s*include\s*[<"](?P<provider>aws/(?:core|s3)/|alibabacloud/oss/)',
    re.MULTILINE,
)

JAVA_ADAPTERS = (
    'pangrova-filesystem/pangrova-filesystem-s3/src/main/java/',
    'pangrova-filesystem/pangrova-filesystem-oss/src/main/java/',
)
NATIVE_OSS_PROVIDER = 'pangrova-velox/src/engine/resource/oss/'
# A single private provider implementation owns the official AWS SDK types;
# its public-facing storage SPI header remains free of AWS SDK includes.
NATIVE_S3_IMPLEMENTATION = 'pangrova-velox/src/engine/resource/s3/S3SdkMultipartClient.cpp'

_SCANNED_PREFIXES = ('pangrova-',)


def _is_production_java(path):
    return path.startswith(_SCANNED_PREFIXES) and '/src/main/java/' in path


def direct_java_violation(path, source):
    return (JAVA_SDK.search(source) is not None
            and not path.startswith(JAVA_ADAPTERS))


def direct_native_violation(path, source):
    for match in NATIVE_SDK.finditer(source):
        provider = match.group('provider')
        if provider == 'alibabacloud/oss/':
            if not path.startswith(NATIVE_OSS_PROVIDER):
                return True
        elif path != NATIVE_S3_IMPLEMENTATION:
            return True
    return False


class FilesystemProviderBoundaryTest(unittest.TestCase):
    def test_java_production_sdk_is_confined(self):
        violations = []
        for file in ROOT.rglob('*.java'):
            path = file.relative_to(ROOT).as_posix()
            if _is_production_java(path) and direct_java_violation(path, file.read_text(encoding='utf-8')):
                violations.append(path)
        self.assertEqual([], sorted(violations), 'Use the filesystem API and its provider adapters')

    def test_native_storage_sdk_headers_are_confined(self):
        violations = []
        for file in (ROOT / 'pangrova-velox/src').rglob('*'):
            if file.suffix not in {'.h', '.hpp', '.cpp', '.cc', '.cxx'} or not file.is_file():
                continue
            path = file.relative_to(ROOT).as_posix()
            if direct_native_violation(path, file.read_text(encoding='utf-8')):
                violations.append(path)
        self.assertEqual([], sorted(violations), 'Use the Native storage provider boundary')

    def test_official_s3_sdk_is_owned_by_the_private_provider_implementation(self):
        implementation = ROOT / NATIVE_S3_IMPLEMENTATION
        source = implementation.read_text(encoding='utf-8')
        self.assertTrue(any(match.group('provider') == 'aws/s3/' for match in NATIVE_SDK.finditer(source)))
        self.assertFalse(direct_native_violation(NATIVE_S3_IMPLEMENTATION, source))
        public_header = implementation.with_suffix('.h')
        self.assertIsNone(NATIVE_SDK.search(public_header.read_text(encoding='utf-8')))

    def test_no_new_downstream_sdk_access(self):
        path = 'pangrova-query/src/main/java/example/Planner.java'
        for source in ('import software.amazon.awssdk.services.s3.S3Client;',
                       'com.aliyun.oss.OSS client;',
                       'import com.aliyun.sdk.service.oss2.OSSClient;'):
            with self.subTest(source=source):
                self.assertTrue(direct_java_violation(path, source))
        self.assertFalse(direct_java_violation(path, 'import org.pangrova.filesystem.api.object.ObjectStoreAccessor;'))
        self.assertFalse(direct_java_violation(
            JAVA_ADAPTERS[1] + 'OssObjectStoreAccessor.java',
            'import com.aliyun.sdk.service.oss2.OSSClient;'))

    def test_native_sdk_header_requires_the_current_provider_adapter(self):
        source = '#include <alibabacloud/oss/OssClient.h>'
        self.assertFalse(direct_native_violation(
            'pangrova-velox/src/engine/resource/oss/OssScopedVersionReader.cc', source))
        for path in ('pangrova-velox/src/engine/resource/storage/lease/ScopedVersionReadLease.cpp',
                     'pangrova-velox/src/engine/resource/storage/lease/StorageReadLease.cpp',
                     'pangrova-velox/src/providers/oss/RetiredReader.cpp',
                     'pangrova-velox/src/providers/s3/RetiredReader.cpp'):
            with self.subTest(path=path):
                self.assertTrue(direct_native_violation(path, source))
                self.assertTrue(direct_native_violation(path, '#include <aws/s3/S3Client.h>'))


if __name__ == '__main__':
    unittest.main()
