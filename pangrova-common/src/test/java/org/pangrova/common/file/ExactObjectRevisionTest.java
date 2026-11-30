package org.pangrova.common.file;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExactObjectRevisionTest {
    private static final String SCOPE = "a".repeat(64);

    @Test
    void opaqueVersionAndCanonicalKeyRemainExactAndAreRedactedFromDiagnostics() {
        var revision = new ExactObjectRevision(StorageType.OSS, SCOPE, "nested/key name", "version+/=7", 0);
        assertThat(revision.versionId()).isEqualTo("version+/=7");
        assertThat(revision.objectKey()).isEqualTo("nested/key name");
        assertThat(revision.toString()).doesNotContain("version+/=7", "nested/key name", SCOPE);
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
                "q#b", "x\\y", "\0", "\ud800", "é".repeat(513)}) {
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
