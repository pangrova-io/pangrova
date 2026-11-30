package org.pangrova.filesystem.api.object;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.profile.StorageProfile;

import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ObjectRevisionScopeTest {
    private static final String ENDPOINT = "https://storage.example";
    private static final Instant MODIFIED = Instant.parse("2026-01-01T00:00:00Z");

    @Test
    void capturesProviderAndFullKeyAndAllowsCredentialRotationWithoutChangingIdentity() {
        var initial = location(StorageType.OSS, "bucket", ENDPOINT, "root", Map.of("session-token", "first"));
        var rotated = location(StorageType.OSS, "bucket", ENDPOINT, "root", Map.of("session-token", "second"));
        var observation = new FileStat("item", 4, MODIFIED, null, null, "version", null, "version");
        var revision = initial.observedRevision(observation);
        assertThat(initial.exactRevision("item", "version", 4)).isEqualTo(revision);
        assertThat(rotated.observedRevision(observation)).isEqualTo(revision);
        assertThat(rotated.requireRevisionPath(StorageType.OSS, revision)).isEqualTo("item");
        assertThat(revision.objectKey()).isEqualTo("root/item");
        assertThat(revision.provider()).isEqualTo(StorageType.OSS);
    }

    @Test
    void exactTargetUsesTheSameScopeAndCanonicalKeyAsAnAdmittedRevision() {
        for (StorageType provider : new StorageType[]{StorageType.S3, StorageType.OSS}) {
            var location = location(provider, "bucket", ENDPOINT, "root", Map.of());
            // Ordinary legacy callers still resolve a leading slash as before.
            assertThat(location.key("/nested/item")).isEqualTo(location.key("nested/item"));
            var target = location.exactTarget("nested/key name", 0);
            assertThat(target.objectKey()).isEqualTo("root/nested/key name");
            assertThat(target.acknowledged("original")).isEqualTo(
                    location.exactRevision("nested/key name", "original", 0));
            assertThatThrownBy(() -> location.exactTarget("/nested/item", 0))
                    .isInstanceOf(PangrovaException.class);
            assertThatThrownBy(() -> location.exactTarget("é".repeat(513), 1))
                    .isInstanceOf(IllegalArgumentException.class);
            var oversizedProfile = new StorageProfile("x".repeat(8193), provider, "bucket", "root",
                    ENDPOINT, "region", Map.of(), Map.of());
            assertThatThrownBy(() -> new ObjectLocation(oversizedProfile, "root").exactTarget("item", 1))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void rejectsOtherProviderRouteRootAndUnboundKeyEvenForZeroByteRange() {
        var initial = location(StorageType.S3, "bucket", ENDPOINT, "root", Map.of());
        var revision = initial.observedRevision(new FileStat("item", 0, MODIFIED, null, null, "v", null, "v"));
        for (var other : new ObjectLocation[]{
                location(StorageType.OSS, "bucket", ENDPOINT, "root", Map.of()),
                location(StorageType.S3, "other", ENDPOINT, "root", Map.of()),
                location(StorageType.S3, "bucket", "https://other.example", "root", Map.of()),
                location(StorageType.S3, "bucket", ENDPOINT, "root/nested", Map.of())}) {
            assertThatThrownBy(() -> other.requireRevisionPath(other.profile().type(), revision))
                    .isInstanceOf(PangrovaException.class);
        }
        assertThatThrownBy(() -> initial.requireRevisionPath(StorageType.OSS, revision))
                .isInstanceOf(PangrovaException.class);
        var outside = new ExactObjectRevision(StorageType.S3, revision.scopeSha256(), "root-sibling/item", "v", 0);
        assertThatThrownBy(() -> initial.requireRevisionPath(StorageType.S3, outside))
                .isInstanceOf(PangrovaException.class);
    }

    @Test
    void refusesConditionalOnlyMetadataWithoutExactVersion() {
        var location = location(StorageType.S3, "bucket", ENDPOINT, "root", Map.of());
        var stat = new FileStat("item", 4, MODIFIED, "etag", null, "etag", null);
        assertThatThrownBy(() -> location.observedRevision(stat)).isInstanceOf(PangrovaException.class);
    }

    private static ObjectLocation location(StorageType provider, String bucket, String endpoint,
            String base, Map<String, String> credentials) {
        return new ObjectLocation(new StorageProfile("fixture", provider, bucket, "root", endpoint,
                "region", credentials, Map.of("path-style-access", "true")), base);
    }
}
