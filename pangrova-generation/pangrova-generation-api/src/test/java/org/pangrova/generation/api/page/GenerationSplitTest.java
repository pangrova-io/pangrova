package org.pangrova.generation.api.page;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;

import java.nio.charset.StandardCharsets;
import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;

class GenerationSplitTest {
    @Test
    void exactContentRetainsTheCallerDigestTextForBothSupportedHexCases() {
        byte[] content = "ordinary split metadata".getBytes(StandardCharsets.UTF_8);
        var canonical = GenerationSplit.of("object", content);
        String lowercase = Sha256Digests.sha256Hex(content);
        String uppercase = lowercase.toUpperCase(Locale.ROOT);

        assertThat(canonical.splitSha256()).isEqualTo(lowercase);
        assertThat(canonical.canonicalSplitBytes()).isEqualTo(content);

        var alternate = new GenerationSplit("object", canonical.canonicalSplitBase64(), uppercase);
        assertThat(alternate.splitSha256()).isEqualTo(uppercase);
        assertThat(alternate.canonicalSplitBytes()).isEqualTo(content);
    }
}
