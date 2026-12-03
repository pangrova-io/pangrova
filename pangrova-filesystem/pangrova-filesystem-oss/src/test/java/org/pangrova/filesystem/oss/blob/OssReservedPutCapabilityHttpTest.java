package org.pangrova.filesystem.oss.blob;

import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.util.Map;
import java.util.ServiceLoader;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.filesystem.api.blob.BlobStorageFactory;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Local adapter capability and original acknowledgement over the pinned OSS v2 SDK's real TLS transport. */
class OssReservedPutCapabilityHttpTest {
    @TempDir
    Path directory;

    @Test
    void capabilityIsScopedAndIsNotAProviderProbe() throws Exception {
        try (var http = new OssHttpFixture(directory);
                var provider = new OssObjectStoreAccessorProvider(
                        new StaticCredentialsProvider("test-id", "test-secret"), http.trustContext())) {
            http.versionedMode = true;
            http.filePlaneMode = true;
            http.versioning = "Enabled";
            http.putVersion = "reserved-one";
            var profile = profile(http, "files");
            var location = new ObjectLocation(profile, "files");
            var accessor = provider.accessor(profile);
            assertThat(accessor.supportsExactVersionReads()).isTrue();
            assertThat(accessor.supportsReservedPut(location)).isTrue();
            var other = new ObjectLocation(profile(http, "other"), "other");
            assertThat(accessor.supportsReservedPut(other)).isFalse();
            long maxBytes = 5L * 1024 * 1024 * 1024;
            assertThat(accessor.requireReservedPutTarget(location, "a".repeat(1017), maxBytes))
                    .isEqualTo(location.exactTarget("a".repeat(1017), maxBytes));
            assertThatThrownBy(() -> accessor.requireReservedPutTarget(location, "a".repeat(1018), 1))
                    .isInstanceOf(PangrovaException.class).hasMessageContaining("byte limit");
            assertThatThrownBy(() -> accessor.requireReservedPutTarget(location, "op", maxBytes + 1))
                    .isInstanceOf(PangrovaException.class);
            assertThatThrownBy(() -> accessor.requireReservedPutTarget(other, "op", 1))
                    .isInstanceOf(PangrovaException.class);
            assertThat(http.versions).hasValue(0);
            assertThat(http.puts).hasValue(0);
            assertThat(http.heads).hasValue(0);
            var original = accessor.putReservedRevision(location, "op", new ByteArrayInputStream(new byte[]{3}),
                    1, null);
            assertThat(original).isEqualTo(location.exactRevision("op", "reserved-one", 1));
            assertThat(http.versions).hasValue(1);
            assertThat(http.puts).hasValue(1);
            assertThat(http.heads).hasValue(0);
            assertThat(accessor.statReservedRevision(location, original).immutableVersionId()).isEqualTo("reserved-one");
            assertThat(http.heads).hasValue(1);
            try (var read = accessor.openRevisionRange(location, original, 0, 1)) {
                assertThat(read.readAllBytes()).containsExactly(3);
            }
        }
    }

    @Test
    void unknownOriginalVersionOrDisabledVersioningCannotAuthorizePathCleanup() throws Exception {
        try (var http = new OssHttpFixture(directory);
                var provider = new OssObjectStoreAccessorProvider(
                        new StaticCredentialsProvider("test-id", "test-secret"), http.trustContext())) {
            http.versionedMode = true;
            http.filePlaneMode = true;
            var profile = profile(http, "files");
            var location = new ObjectLocation(profile, "files");
            var accessor = provider.accessor(profile);
            byte[] bytes = {1, 2, 3};
            http.versioning = "Suspended";
            assertThatThrownBy(() -> accessor.putReservedRevision(location, "first",
                    new ByteArrayInputStream(bytes), bytes.length, null)).isInstanceOf(PangrovaException.class);
            assertThat(http.puts).hasValue(0);
            http.versioning = "Enabled";
            http.putVersion = "null";
            assertThatThrownBy(() -> accessor.putReservedRevision(location, "second",
                    new ByteArrayInputStream(bytes), bytes.length, null)).isInstanceOf(PangrovaException.class);
            assertThat(http.puts).hasValue(1);
            assertThat(http.heads).hasValue(0);
            assertThat(http.exactGetRequests).hasValue(0);
            assertThat(http.deletes).hasValue(0);
        }
    }

    @Test
    void registeredOssFactoriesRemainAvailableWithoutThePrototype() {
        assertThat(ServiceLoader.load(ObjectStoreAccessorProvider.class).stream().map(ServiceLoader.Provider::type)
                .toList()).contains(OssObjectStoreAccessorProvider.class);
        assertThat(ServiceLoader.load(BlobStorageFactory.class).stream().map(ServiceLoader.Provider::type).toList())
                .contains(OssBlobStorageFactory.class);
    }

    private static StorageProfile profile(OssHttpFixture http, String prefix) {
        return new StorageProfile(prefix, StorageType.OSS, "test-bucket", prefix, http.endpoint.toString(),
                "cn-hangzhou", Map.of(), Map.of("path-style-access", "true"));
    }
}
