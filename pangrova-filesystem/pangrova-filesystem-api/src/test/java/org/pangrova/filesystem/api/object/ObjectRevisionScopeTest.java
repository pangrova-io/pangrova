package org.pangrova.filesystem.api.object;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.enums.StorageAddressingMode;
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
            var target = location.exactTarget("nested/key-name", 0);
            assertThat(target.objectKey()).isEqualTo("root/nested/key-name");
            assertThat(target.acknowledged("original")).isEqualTo(
                    location.exactRevision("nested/key-name", "original", 0));
            // The Native exact-object route rejects whitespace in a key, so this side must too.
            assertThatThrownBy(() -> location.exactTarget("nested/key name", 0))
                    .isInstanceOf(IllegalArgumentException.class);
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
    void sharesManagedRootReceiptScopeWithNativeWithoutChangingProviderAdmission() {
        var s3 = ObjectLocation.forRoot("managed-source-v2", StorageType.S3, "s3://bucket/warehouse/table.lance",
                "https://localhost:9000", "us-east-1", Map.of(), Map.of("path-style-access", "true"));
        var oss = ObjectLocation.forRoot("managed-source-v2", StorageType.OSS, "oss://bucket/warehouse/table.lance",
                "https://127.0.0.1:9000", "cn-hangzhou", Map.of(), Map.of("path-style-access", "true"));
        assertThat(s3.revisionScopeSha256())
                .isEqualTo("56aaf95b6811e83b88dbb1dad273dca29b8f865825ea433be3049c6b9a46804c");
        assertThat(oss.revisionScopeSha256())
                .isEqualTo("b7376ad67b698514cce7c415369eb0ffe55207cbf33f7e992757cdcf066d043d");
        assertThat(s3.exactRevision("data/member.lance", "original", 17).objectKey())
                .isEqualTo(oss.exactRevision("data/member.lance", "original", 17).objectKey());
    }

    @Test
    void cnameHasDistinctScopeWhileLegacyAddressingRetainsExactDigestBytes() {
        String root = "oss://fixture-bucket/warehouse";
        String endpoint = "https://custom.example";
        var virtual = ObjectLocation.forRoot("ordinary-source-file-v1", StorageType.OSS, root,
                endpoint, "cn-hangzhou", Map.of(), Map.of("path-style-access", "false"));
        var path = ObjectLocation.forRoot("ordinary-source-file-v1", StorageType.OSS, root,
                endpoint, "cn-hangzhou", Map.of(), Map.of("path-style-access", "true"));
        var explicit = ObjectLocation.forRoot("ordinary-source-file-v1", StorageType.OSS, root,
                endpoint, "cn-hangzhou", Map.of(),
                Map.of("path-style-access", "false", StorageAddressingMode.OPTION, "virtual-hosted"));
        var cname = ObjectLocation.forRoot("ordinary-source-file-v1", StorageType.OSS, root,
                endpoint, "cn-hangzhou", Map.of(),
                Map.of("path-style-access", "false", StorageAddressingMode.OPTION, "cname"));
        assertThat(virtual.revisionScopeSha256())
                .isEqualTo("24612624960f3bdb3f111c0d89c20cc230f9d83243d972f40e9463d06e320f82");
        assertThat(path.revisionScopeSha256())
                .isEqualTo("0327d3aeec92e2f9dc62a033851d07041ce51e97677814fdabe120767ee4bcdb");
        assertThat(explicit.revisionScopeSha256()).isEqualTo(virtual.revisionScopeSha256());
        assertThat(cname.revisionScopeSha256())
                .isEqualTo("c2a11b12962f2159016c0ffee4112476845e7d1de2ec49eb21006860968c655e");
        assertThatThrownBy(() -> virtual.requireRevisionPath(StorageType.OSS,
                cname.exactRevision("data.parquet", "version", 5))).isInstanceOf(PangrovaException.class);
        assertThatThrownBy(() -> new StorageProfile("fixture", StorageType.OSS, "bucket", "root",
                endpoint, "cn-hangzhou", Map.of(),
                Map.of("path-style-access", "true", StorageAddressingMode.OPTION, "cname")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new StorageProfile("fixture", StorageType.S3, "bucket", "root",
                endpoint, "region", Map.of(), Map.of(StorageAddressingMode.OPTION, "cname")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new StorageProfile("fixture", StorageType.OSS, "bucket", "root",
                "https://localhost", "cn-hangzhou", Map.of(), Map.of(StorageAddressingMode.OPTION, "cname")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void canonicalExpectedBucketOwnerIsPartOfExactS3RouteIdentity() {
        var options = Map.of(StorageProfile.EXPECTED_BUCKET_OWNER, "123456789012");
        var first = ObjectLocation.forRoot("managed", StorageType.S3, "s3://bucket/root",
                ENDPOINT, "us-east-1", Map.of(), options);
        var sameOwner = ObjectLocation.forRoot("managed", StorageType.S3, "s3://bucket/root",
                ENDPOINT, "us-east-1", Map.of("session-token", "rotated"), options);
        assertThat(first.profile().expectedBucketOwner()).isEqualTo("123456789012");
        assertThat(first.exactRevision("data", "original", 3))
                .isEqualTo(sameOwner.exactRevision("data", "original", 3));
        assertThat(first.revisionScopeSha256()).isNotEqualTo(
                ObjectLocation.forRoot("managed", StorageType.S3, "s3://bucket/root",
                        ENDPOINT, "us-east-1", Map.of(), Map.of()).revisionScopeSha256());
        assertThatThrownBy(() -> new StorageProfile("managed", StorageType.S3, "bucket", "root",
                ENDPOINT, "us-east-1", Map.of(), Map.of(StorageProfile.EXPECTED_BUCKET_OWNER, "123")))
                .isInstanceOf(IllegalArgumentException.class);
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
