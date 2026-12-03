package org.pangrova.connector.lance;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceRetainedSnapshotTokenTest {
    @Test
    void canonicalTokenPreservesMembershipWithoutChangingSchemaFingerprint() {
        var value = new LanceRetainedSnapshotToken(7, "a".repeat(64), "b".repeat(64));
        assertThat(value.value()).hasSizeLessThan(512);
        assertThat(LanceRetainedSnapshotToken.parse(value.value())).isEqualTo(value);
        assertThat(value.proof("c".repeat(64))).isEqualTo(
                new SourceRetentionIdentity(7, "a".repeat(64), "b".repeat(64), "c".repeat(64)));
        assertThat(value.readIdentity()).isEqualTo("lance-v1:" + "a".repeat(64) + ":" + "b".repeat(64));
        assertThat(LanceRetainedSnapshotToken.legacyNumeric("7")).isTrue();
        assertThat(LanceRetainedSnapshotToken.legacyNumeric(value.value())).isFalse();
    }

    @Test
    void refusesAmbiguousOrUnsupportedLegacyAcquisitionTokens() {
        String suffix = ":" + "a".repeat(64) + ":" + "b".repeat(64);
        for (String token : new String[]{"7", "lance-retained-v1:07" + suffix,
                "lance-retained-v1:9223372036854775808" + suffix, "lance-retained-v1:0" + suffix,
                "lance-retained-v1:7:" + "A".repeat(64) + ":" + "b".repeat(64)}) {
            assertThatThrownBy(() -> LanceRetainedSnapshotToken.parse(token)).isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(LanceRetainedSnapshotToken.legacyNumeric("07")).isFalse();
        assertThat(LanceRetainedSnapshotToken.legacyNumeric("-1")).isFalse();
    }
}
