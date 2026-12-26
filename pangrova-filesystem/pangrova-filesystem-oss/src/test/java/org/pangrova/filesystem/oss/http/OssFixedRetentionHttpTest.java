package org.pangrova.filesystem.oss.http;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.filesystem.oss.client.OssSdkClients;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real pinned SDK and independent TLS only; not a live ObjectWorm deployment qualification. */
class OssFixedRetentionHttpTest {
    @TempDir Path directory;

    @Test
    void obtainsFixedRetentionOnlyForTheOriginalExactVersion() throws Exception {
        try (var http = new OssHttpFixture(directory);
                var provider = new OssObjectStoreAccessorProvider(
                        new StaticCredentialsProvider("test-id", "test-secret"), http.trustContext())) {
            http.versionedMode = true;
            http.filePlaneMode = true;
            var profile = new StorageProfile("files", StorageType.OSS, "test-bucket", "files",
                    http.endpoint.toString(), "cn-hangzhou", Map.of(), Map.of("path-style-access", "true"));
            var location = new ObjectLocation(profile, "files");
            String key = "/test-bucket/files/original";
            http.immutableVersions.put(key + "#original-v1", new OssHttpFixture.Stored(new byte[]{1, 2, 3},
                    3, Map.of(), "AES256", null, "original-v1"));
            http.objects.put(key, new OssHttpFixture.Stored(new byte[]{4, 5}, 2, Map.of(), "AES256", null, "v2"));
            var horizon = Instant.parse("2030-01-01T00:00:00Z");
            var retained = Instant.parse("2030-01-02T00:00:00Z");
            http.fixedRetention.put(key + "#original-v1", retained.toString());
            var original = location.exactRevision("original", "original-v1", 3);
            assertThat(provider.accessor(profile).requireImmutableRetentionThrough(location, original, horizon))
                    .isEqualTo(retained);
            assertThat(http.heads).hasValue(1);
            assertThat(http.lastHeadVersion).isEqualTo("original-v1");
            assertThat(http.retentionReads).hasValue(1);
            assertThat(http.lastRetentionVersion).isEqualTo("original-v1");
            assertThat(http.gets).hasValue(0);
            assertThat(http.puts).hasValue(0);
            assertThat(http.deletes).hasValue(0);
        }
    }

    @Test
    void exactDeadlineCoversBothOriginalCallsAndCancelsHeaderOrBodyWithoutRetry() throws Exception {
        try (var http = new OssHttpFixture(directory);
                var provider = new OssObjectStoreAccessorProvider(
                        new StaticCredentialsProvider("test-id", "test-secret"), http.trustContext())) {
            http.versionedMode = true;
            http.filePlaneMode = true;
            var profile = new StorageProfile("files", StorageType.OSS, "test-bucket", "files",
                    http.endpoint.toString(), "cn-hangzhou", Map.of(), Map.of("path-style-access", "true"));
            var location = new ObjectLocation(profile, "files");
            String key = "/test-bucket/files/original";
            http.immutableVersions.put(key + "#original-v1", new OssHttpFixture.Stored(new byte[]{1, 2, 3},
                    3, Map.of(), "AES256", null, "original-v1"));
            http.objects.put(key, new OssHttpFixture.Stored(new byte[]{4, 5}, 2, Map.of(), "AES256", null, "v2"));
            Instant horizon = Instant.parse("2030-01-01T00:00:00Z");
            Instant retained = Instant.parse("2030-01-02T00:00:00Z");
            http.fixedRetention.put(key + "#original-v1", retained.toString());
            var original = location.exactRevision("original", "original-v1", 3);
            var accessor = provider.accessor(profile);

            // Genuine positive TLS/version-qualified HEAD+retention GET warms the same client.
            assertThat(accessor.requireImmutableRetentionThrough(location, original, horizon, Duration.ofSeconds(3)))
                    .isEqualTo(retained);
            assertThat(http.heads).hasValue(1);
            assertThat(http.retentionReads).hasValue(1);
            assertThat(http.lastHeadVersion).isEqualTo("original-v1");
            assertThat(http.lastRetentionVersion).isEqualTo("original-v1");

            assertThatThrownBy(() -> accessor.requireImmutableRetentionThrough(location, original, horizon, Duration.ZERO))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(http.heads).hasValue(1);
            assertThat(http.retentionReads).hasValue(1);

            try (var blocked = new OssHttpFixture.BodyBlock()) {
                http.retentionHeadBlock = blocked;
                long started = System.nanoTime();
                assertThatThrownBy(() -> accessor.requireImmutableRetentionThrough(
                        location, original, horizon, Duration.ofMillis(500)))
                        .isInstanceOf(RuntimeException.class);
                long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
                assertThat(blocked.entered.await(1, TimeUnit.SECONDS)).isTrue();
                assertThat(elapsed).isLessThan(3_000);
                org.slf4j.LoggerFactory.getLogger(OssFixedRetentionHttpTest.class).info(
                        "event=oss_retention_header_deadline_fixture elapsedMillis={}", elapsed);
                assertThat(http.heads).hasValue(2);
                assertThat(http.retentionReads).hasValue(1);
            } finally {
                http.retentionHeadBlock = null;
            }

            // The HEAD deliberately consumes most of one original deadline.
            // The retention GET returns partial XML then stalls; resetting a
            // fresh budget for the second SDK call would exceed this limit.
            http.retentionHeadDelayMillis = 1_400;
            try (var blocked = new OssHttpFixture.BodyBlock()) {
                http.retentionBodyBlock = blocked;
                long started = System.nanoTime();
                assertThatThrownBy(() -> accessor.requireImmutableRetentionThrough(
                        location, original, horizon, Duration.ofSeconds(2)))
                        .isInstanceOf(RuntimeException.class);
                long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
                assertThat(blocked.entered.await(1, TimeUnit.SECONDS)).isTrue();
                assertThat(elapsed).isBetween(1_400L, 3_000L);
                org.slf4j.LoggerFactory.getLogger(OssFixedRetentionHttpTest.class).info(
                        "event=oss_retention_joined_deadline_fixture elapsedMillis={} headDelayMillis=1400", elapsed);
                assertThat(http.heads).hasValue(3);
                assertThat(http.retentionReads).hasValue(2);
                assertThat(http.lastRetentionVersion).isEqualTo("original-v1");
            } finally {
                http.retentionHeadDelayMillis = 0;
                http.retentionBodyBlock = null;
            }

            // A failed scoped control request cannot leak deadline state or
            // poison the original pooled client/next exact operation.
            assertThat(accessor.requireImmutableRetentionThrough(location, original, horizon, Duration.ofSeconds(3)))
                    .isEqualTo(retained);
            assertThat(accessor.requireImmutableRetentionThrough(location, original, horizon)).isEqualTo(retained);
            assertThat(http.heads).hasValue(5);
            assertThat(http.retentionReads).hasValue(4);
            assertThatThrownBy(() -> OssSdkClients.withImmutableRetentionDeadline(Duration.ofSeconds(3),
                    () -> accessor.requireImmutableRetentionThrough(location, original, horizon, Duration.ofSeconds(3))))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(http.heads).hasValue(5);
            assertThat(http.retentionReads).hasValue(4);
            assertThatThrownBy(() -> accessor.requireImmutableRetentionThrough(location, original,
                    retained.plusSeconds(1), Duration.ofSeconds(3))).isInstanceOf(RuntimeException.class);
            assertThat(http.heads).hasValue(6);
            assertThat(http.retentionReads).hasValue(5);
            assertThat(accessor.requireImmutableRetentionThrough(location, original, horizon, Duration.ofSeconds(3)))
                    .isEqualTo(retained);
            assertThat(http.heads).hasValue(7);
            assertThat(http.retentionReads).hasValue(6);
            assertThat(http.gets).hasValue(0);
            assertThat(http.puts).hasValue(0);
            assertThat(http.deletes).hasValue(0);
        }
    }
}
