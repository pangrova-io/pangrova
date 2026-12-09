package org.pangrova.testing.integration.control.file;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.filesystem.s3.object.ObjectStoreS3ClientPolicy;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessor;
import org.pangrova.filesystem.s3.object.S3SdkClients;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/** Real official SDK range requests over a synthetic 100 GiB sparse file, not a whole-object throughput test. */
class SparseExactRangeSdkIntegrationTest {
    @TempDir Path directory;

    @Test
    void exactS3SdkPreservesLongOffsetsAndBoundedHistoricalRanges() throws Exception {
        try (var fixture = new SparseExactRangeFixture(directory, StorageType.S3)) {
            var location = location(fixture, StorageType.S3, "us-west-1");
            var profile = location.profile();
            var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create("fixture", "fixture"));
            var builder = S3SdkClients.syncBuilder(profile.region(), URI.create(profile.endpoint()), true, credentials);
            ObjectStoreS3ClientPolicy.configure(builder);
            builder.httpClientBuilder(Apache5HttpClient.builder().tlsTrustManagersProvider(fixture::trustManagers));
            try (var client = S3SdkClients.openSync(builder, profile)) {
                verify(fixture, location, S3ObjectStoreAccessor.forScopedClient(client, profile), "AWS4-HMAC-SHA256");
            }
        }
    }

    @Test
    void exactOssSdkPreservesLongOffsetsAndBoundedHistoricalRanges() throws Exception {
        try (var fixture = new SparseExactRangeFixture(directory, StorageType.OSS);
                var owner = new OssObjectStoreAccessorProvider(
                        new com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider("fixture", "fixture"),
                        fixture.trustContext())) {
            var location = location(fixture, StorageType.OSS, "cn-hangzhou");
            verify(fixture, location, owner.accessor(location.profile()), "OSS4-HMAC-SHA256");
        }
    }

    private static ObjectLocation location(SparseExactRangeFixture fixture, StorageType provider, String region) {
        return new ObjectLocation(new StorageProfile("sparse-range", provider, "bucket", "root",
                fixture.endpoint(), region, Map.of(), Map.of("path-style-access", "true")), "root");
    }

    private static void verify(SparseExactRangeFixture fixture, ObjectLocation location, ObjectStoreAccessor accessor,
            String signing) throws Exception {
        assertThat(fixture.originalSize()).isEqualTo(SparseExactRangeFixture.SIZE);
        assertThat(fixture.replacementSize()).isEqualTo(SparseExactRangeFixture.SIZE);
        String key = "sparse.bin";
        // A real observed typed version, not an authored/accepted managed publication proof.
        var original = accessor.headExactVersion(location, key);
        assertThat(original.sizeBytes()).isEqualTo(SparseExactRangeFixture.SIZE);
        assertThat(original.versionId()).isEqualTo("original");
        fixture.replaceCurrent();
        assertThat(accessor.headExactVersion(location, key).versionId()).isEqualTo("replacement");
        assertThat(accessor.statRevision(location, original).immutableVersionId()).isEqualTo("original");
        var bytes = new AtomicLong();
        ExactObjectRangeTransfer.RangeReader ranges = (offset, length, window) -> {
            bytes.addAndGet(length);
            window.position(ExactObjectRangeTransfer.copy(accessor, location, original, offset, length,
                    window, () -> {}));
        };
        var high = new ByteArrayOutputStream();
        var tail = new ByteArrayOutputStream();
        assertThat(ExactObjectRangeTransfer.copyTo(original, SparseExactRangeFixture.HIGH_OFFSET,
                fixture.highBytes().length, 4, ranges, high, () -> {})).isEqualTo(fixture.highBytes().length);
        assertThat(ExactObjectRangeTransfer.copyTo(original, SparseExactRangeFixture.TAIL_OFFSET,
                fixture.tailBytes().length, 3, ranges, tail, () -> {})).isEqualTo(fixture.tailBytes().length);
        assertThat(high.toByteArray()).containsExactly(fixture.highBytes());
        assertThat(tail.toByteArray()).containsExactly(fixture.tailBytes());
        assertThat(bytes).hasValue(fixture.highBytes().length + fixture.tailBytes().length);
        assertThat(fixture.requests()).allSatisfy(request -> assertThat(request.authorization()).startsWith(signing));
        var reads = fixture.requests().stream().filter(request -> "GET".equals(request.method())).toList();
        assertThat(reads).extracting(SparseExactRangeFixture.Request::version)
                .containsOnly("original");
        assertThat(reads).extracting(SparseExactRangeFixture.Request::offset).containsExactly(
                SparseExactRangeFixture.HIGH_OFFSET, SparseExactRangeFixture.HIGH_OFFSET + 4,
                SparseExactRangeFixture.HIGH_OFFSET + 8, SparseExactRangeFixture.TAIL_OFFSET,
                SparseExactRangeFixture.TAIL_OFFSET + 3, SparseExactRangeFixture.TAIL_OFFSET + 6);
        assertThat(reads).extracting(SparseExactRangeFixture.Request::bytes).containsExactly(4, 4, 3, 3, 3, 2);
        assertThat(fixture.requests()).hasSize(9);
    }
}
