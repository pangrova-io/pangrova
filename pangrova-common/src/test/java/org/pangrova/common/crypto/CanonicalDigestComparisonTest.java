package org.pangrova.common.crypto;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class CanonicalDigestComparisonTest {
    @Test
    void equalSha256RequiresTwoCanonicalDigestsAndRejectsAnyDifference() {
        String digest = "abcdef01".repeat(8);
        assertThat(Sha256Digests.equalSha256(digest, new String(digest.toCharArray()))).isTrue();
        for (String other : new String[]{null, "", digest.toUpperCase(java.util.Locale.ROOT),
                "0" + digest.substring(1), digest.substring(0, 63) + "0", digest + "0"}) {
            assertThat(Sha256Digests.equalSha256(digest, other)).isFalse();
            assertThat(Sha256Digests.equalSha256(other, digest)).isFalse();
        }
        assertThat(Sha256Digests.equalSha256("bad", "bad")).isFalse();
    }
}
