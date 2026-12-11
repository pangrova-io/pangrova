package org.pangrova.filesystem.oss.http;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;

import java.nio.file.Path;
import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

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
}
