package org.pangrova.common.file;

// behaviour: storage.canonical-object-key

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExactObjectRevisionTest {
    private static final String SCOPE = "a".repeat(64);

    @Test
    void opaqueVersionAndCanonicalKeyRemainExactAndAreRedactedFromDiagnostics() {
        var revision = new ExactObjectRevision(StorageType.OSS, SCOPE, "nested/key-name", "version+/=7", 0);
        assertThat(revision.versionId()).isEqualTo("version+/=7");
        assertThat(revision.objectKey()).isEqualTo("nested/key-name");
        assertThat(revision.toString()).doesNotContain("version+/=7", "nested/key-name", SCOPE);
    }

    @Test
    void artifactProjectionKeepsTheOriginalProviderPathSizeAndVersion() {
        var uri = java.net.URI.create("s3://bucket/nested/item");
        var s3 = new ExactObjectRevision.Target(StorageType.S3, SCOPE, "nested/item", 43);
        var version = s3.acknowledged("version+/=7");
        assertThat(s3.matchesUri(uri)).isTrue();
        assertThat(version.matchesArtifact(uri, 43, "version+/=7")).isTrue();
        assertThat(version.matchesArtifact(uri, 43, "different")).isFalse();
        assertThat(version.matchesArtifact(uri, 42, "version+/=7")).isFalse();
        for (var wrong : java.util.List.of("oss://bucket/nested/item", "s3://bucket/nested/other",
                "s3://bucket/nested/item?versionId=x", "s3://user@bucket/nested/item",
                "s3://bucket/nested/item#v", "s3://bucket:9000/nested/item", "s3://bucket/nested/../item")) {
            assertThat(version.matchesArtifact(java.net.URI.create(wrong), 43, "version+/=7")).as(wrong).isFalse();
        }
        var oss = new ExactObjectRevision(StorageType.OSS, SCOPE, "nested/item", "oss-version", 43);
        var object = java.net.URI.create("oss://bucket/nested/item");
        assertThat(oss.matchesArtifact(object, 43, "")).isTrue();
        assertThat(oss.matchesArtifact(object, 43, "oss-version")).isFalse();
    }

    @Test
    void validatedTargetRemainsVersionIndependentUntilAcknowledged() {
        for (StorageType provider : new StorageType[]{StorageType.S3, StorageType.OSS}) {
            var target = new ExactObjectRevision.Target(provider, SCOPE, "nested/key-name", 0);
            assertThat(target.acknowledged("version+/=7")).isEqualTo(
                    new ExactObjectRevision(provider, SCOPE, "nested/key-name", "version+/=7", 0));
            assertThat(target.toString()).doesNotContain("nested/key-name", SCOPE);
            assertThatThrownBy(() -> target.acknowledged(null)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> target.acknowledged("null")).isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> new ExactObjectRevision.Target(StorageType.S3, SCOPE, "key", -1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ExactObjectRevision.Target(StorageType.OSS, SCOPE, "é".repeat(513), 1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectNullAliasesControlCharactersMalformedUtf8AndMutableProviderTypes() {
        for (String version : new String[]{"", "null", " ", "alpha beta", "a\nb", "\u0080",
                "\ud800", "v".repeat(1025)}) {
            assertThatThrownBy(() -> new ExactObjectRevision(StorageType.S3, SCOPE, "key", version, 1))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        for (StorageType provider : new StorageType[]{StorageType.LOCAL, StorageType.GCS, StorageType.ADLS}) {
            assertThatThrownBy(() -> new ExactObjectRevision(provider, SCOPE, "key", "version", 1))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void rejectAmbiguousAndOversizedObjectKeysAndNoncanonicalScope() {
        for (String key : new String[]{"/root", "root//item", "../item", "root/./item", "x%2fy", "q?a",
                "q#b", "x\\y", "nested/key name", "\0", "\ud800", "é".repeat(513)}) {
            assertThatThrownBy(() -> new ExactObjectRevision(StorageType.OSS, SCOPE, key, "version", 1))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(new ExactObjectRevision(StorageType.S3, SCOPE, "é".repeat(512), "version", 0).sizeBytes())
                .isZero();
        assertThatThrownBy(() -> new ExactObjectRevision(StorageType.OSS, "A".repeat(64), "key", "v", 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ExactObjectRevision(StorageType.S3, SCOPE, "key", "v", -1))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
