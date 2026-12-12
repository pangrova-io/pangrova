package org.pangrova.testing.integration.e2e.speculation;

import com.aliyun.sdk.service.oss2.utils.Md5Utils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Verifies the independent-process fixture's actual Java SDK replacement and retained history locally. */
class OssMaterializedFixtureSdkTest {
    @Test
    void officialTransportChecksumMatchesContentMd5Contract() {
        assertThat(Md5Utils.md5AsBase64(new byte[0])).isEqualTo("1B2M2Y8AsgTpgAmY7PhCfg==");
        assertThat(Md5Utils.md5AsBase64(new byte[]{97, 98, 99})).isEqualTo("kAFQmDzST7DWlj99KOF/cg==");
    }

    @Test
    void nativeArtifactFixturePreservesEarlierVersionOnAnOfficialSdkReplacement(@TempDir Path scratch)
            throws Exception {
        try (var ca = new TestTlsAuthority(scratch);
                var wire = OssVersionedObjectFixture.nativeArtifacts(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("dataset-oss", "localhost", false)), OssMaterializedFixtureSdkTest::crc64, Md5Utils::md5AsBase64);
                var provider = new OssObjectStoreAccessorProvider(
                        new com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider("fixture", "fixture"),
                        TestHttpsEndpoint.trustContext(ca.root()))) {
            var location = ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE, StorageType.OSS,
                    "oss://fixture-bucket/warehouse", wire.endpoint(), "cn-hangzhou", Map.of(),
                    Map.of("path-style-access", "true"));
            var accessor = provider.accessor(location.profile());
            byte[] original = {1, 2, 3, 4};
            var first = accessor.put(location, "asset.arrow", new ByteArrayInputStream(original),
                    original.length, null);
            var revision = location.exactRevision("asset.arrow", first.immutableVersionId(), first.size());
            var replacement = accessor.put(location, "asset.arrow", new ByteArrayInputStream(new byte[]{9}), 1, null);
            assertThat(replacement.immutableVersionId()).isNotEqualTo(revision.versionId());
            try (var input = accessor.openRevisionRange(location, revision, 1, 2)) {
                assertThat(input.readAllBytes()).containsExactly((byte) 2, (byte) 3);
            }
            assertThat(wire.historicalObject("/fixture-bucket/warehouse/asset.arrow", revision.versionId()))
                    .isPresent();
            assertThat(wire.requests()).allSatisfy(request -> {
                assertThat(request.authorization()).isEqualTo("JAVA_OSS_SDK");
                assertThat(request.token()).isNull();
            });
        }
    }

    private static long crc64(byte[] bytes) {
        var crc = new com.aliyun.sdk.service.oss2.hash.CRC64();
        crc.update(bytes, 0, bytes.length);
        return crc.getValue();
    }
}
