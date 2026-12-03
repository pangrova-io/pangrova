package org.pangrova.filesystem.oss.blob;

import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.util.Map;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual pinned OSS v2 transport returns a fresh typed range after a partially consumed response closes. */
class OssExactReadOwnershipHttpTest {
    @TempDir
    Path directory;

    @Test
    void typedRangeSupportsBoundedSkipAndAbandonedBodyDoesNotBlockTheNextRead() throws Exception {
        try (var http = new OssHttpFixture(directory);
                var provider = new OssObjectStoreAccessorProvider(
                        new StaticCredentialsProvider("test-id", "test-secret"), http.trustContext())) {
            http.versionedMode = true;
            http.filePlaneMode = true;
            http.versioning = "Enabled";
            var profile = new StorageProfile("files", StorageType.OSS, "test-bucket", "files",
                    http.endpoint.toString(), "cn-hangzhou", Map.of(), Map.of("path-style-access", "true"));
            var location = new ObjectLocation(profile, "files");
            byte[] content = {1, 2, 3, 4, 5};
            var accessor = provider.accessor(profile);
            http.putVersion = "read-version";
            var revision = accessor.putReservedRevision(location, "part", new ByteArrayInputStream(content),
                    content.length, null);
            try (var input = accessor.openRevisionRange(location, revision, 0, 5)) {
                assertThat(input.read()).isEqualTo(1);
            }
            try (var input = accessor.openRevisionRange(location, revision, 1, 3)) {
                assertThat(input.skip(1)).isEqualTo(1);
                byte[] buffer = new byte[100];
                assertThat(input.readNBytes(buffer, 0, buffer.length)).isEqualTo(2);
                assertThat(buffer).startsWith((byte) 3, (byte) 4);
                assertThat(input.read()).isEqualTo(-1);
            }
            try (var input = accessor.openRevisionRange(location, revision, 0, -1)) {
                assertThat(input.readAllBytes()).containsExactly(content);
            }
            assertThat(http.gets).hasValue(3);
            int heads = http.heads.get();
            assertThat(ExactObjectRangeTransfer.digestReservedRevision(accessor, location, revision, "part",
                    content.length)).isEqualTo(Sha256Digests.sha256Hex(content));
            assertThat(http.heads).hasValue(heads + 1);
            assertThat(http.lastHeadVersion).isEqualTo(revision.versionId());
            assertThat(http.gets).hasValue(4);
        }
    }
}
