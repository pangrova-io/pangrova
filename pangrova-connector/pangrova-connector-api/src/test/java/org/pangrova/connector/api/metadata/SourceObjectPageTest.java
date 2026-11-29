package org.pangrova.connector.api.metadata;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.SourceObjectPurpose;

import java.util.HexFormat;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SourceObjectPageTest {
    @Test
    void legacyAndVersionedSidecarsUseDistinctCanonicalMembershipProofs() {
        var legacy = new SourceObjectPage.ObjectReference("attempt/sidecar.pb", 23, SourceObjectPurpose.WINNER_SIDECAR);
        var versioned = new SourceObjectPage.ObjectReference(legacy.relativePath(), legacy.sizeBytes(),
                legacy.purpose(), "v1+/=");
        assertThat(HexFormat.of().formatHex(SourceObjectPage.digest(List.of(legacy))))
                .isEqualTo("7d34ba084b04a1ee4f084966a6d9a9892e7eec816ace5952d17aa7baa9a36505");
        assertThat(HexFormat.of().formatHex(SourceObjectPage.digest(List.of(versioned))))
                .isEqualTo("164f99f47048f38576617cf171f53d6bdf61d2c06ef5003ef028aa33d3ebd7fd");
        assertThatThrownBy(() -> new SourceObjectPage(0, "", List.of(versioned),
                SourceObjectPage.digest(List.of(legacy)), true)).hasMessageContaining("digest differs");
    }

    @Test
    void mutableOrUnsupportedVersionIsRejected() {
        assertThatThrownBy(() -> new SourceObjectPage.ObjectReference("attempt/sidecar.pb", 23,
                SourceObjectPurpose.WINNER_SIDECAR, "null")).hasMessageContaining("S3 sidecar version");
        assertThatThrownBy(() -> new SourceObjectPage.ObjectReference("attempt/file", 23,
                SourceObjectPurpose.SOURCE, "v1")).hasMessageContaining("S3 sidecar version");
    }
}
