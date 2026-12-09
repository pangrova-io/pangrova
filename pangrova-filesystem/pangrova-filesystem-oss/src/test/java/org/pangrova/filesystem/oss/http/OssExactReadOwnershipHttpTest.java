package org.pangrova.filesystem.oss.http;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Map;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual pinned OSS v2 transport returns a fresh typed range after a partially consumed response closes. */
class OssExactReadOwnershipHttpTest {
    @TempDir
    Path directory;

    @Test
    void largeOrdinaryTransferUsesBoundedBorrowedInputAndReopensTheAuthoredRevision() throws Exception {
        int size = 4 * 1024 * 1024 + 7;
        byte[] pattern = new byte[64 * 1024];
        Arrays.fill(pattern, (byte) 42);
        var expected = Sha256Digests.sha256();
        for (int offset = 0; offset < size; offset += pattern.length) {
            expected.update(pattern, 0, Math.min(pattern.length, size - offset));
        }
        try (var http = new OssHttpFixture(directory);
                var provider = new OssObjectStoreAccessorProvider(
                        new StaticCredentialsProvider("test-id", "test-secret"), http.trustContext())) {
            http.versionedMode = true;
            http.filePlaneMode = true;
            http.versioning = "Enabled";
            var profile = new StorageProfile("files", StorageType.OSS, "test-bucket", "files",
                    http.endpoint.toString(), "cn-hangzhou", Map.of(), Map.of("path-style-access", "true"));
            var location = new ObjectLocation(profile, "files");
            var accessor = provider.accessor(profile);
            http.putVersion = "large-ordinary";
            var source = new GeneratedInput(size);
            var result = accessor.put(location, "large", source, size, "application/octet-stream");
            assertThat(source.remaining).isZero();
            assertThat(source.closed).isFalse();
            assertThat(result.immutableVersionId()).isEqualTo("large-ordinary");
            assertThat(result.size()).isEqualTo(size);
            byte[] buffer = new byte[512 * 1024];
            var actual = Sha256Digests.sha256();
            long bytes = 0;
            try (var input = accessor.openRange(location, "large", 0, size, result.providerVersion())) {
                for (int count; (count = input.read(buffer)) != -1;) {
                    assertThat(count).isPositive().isLessThanOrEqualTo(pattern.length);
                    actual.update(buffer, 0, count);
                    bytes += count;
                }
            }
            assertThat(bytes).isEqualTo(size);
            assertThat(actual.digest()).isEqualTo(expected.digest());
            assertThat(http.puts).hasValue(1);
            assertThat(http.gets).hasValue(1);
            assertThat(http.lastExactGetVersion).isEqualTo(result.immutableVersionId());
            source.close();
        }
    }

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

    private static final class GeneratedInput extends InputStream {
        private int remaining;
        private boolean closed;

        GeneratedInput(int remaining) { this.remaining = remaining; }

        @Override public int read() {
            if (remaining == 0) return -1;
            remaining--;
            return 42;
        }

        @Override public int read(byte[] buffer, int offset, int length) {
            assertThat(length).isLessThanOrEqualTo(64 * 1024);
            if (length == 0) return 0;
            if (remaining == 0) return -1;
            int count = Math.min(length, remaining);
            Arrays.fill(buffer, offset, offset + count, (byte) 42);
            remaining -= count;
            return count;
        }

        @Override public void close() { closed = true; }
    }
}
