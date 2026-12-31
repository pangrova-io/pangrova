package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.util.Arrays;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetainedObjectDigestsTest {
    @Test
    void streamsTheRealPrefixAcrossReadBoundaries() throws Exception {
        byte[] payload = new byte[145_379];
        new Random(2026).nextBytes(payload);
        for (int prefix : new int[] {0, 1, 65_536, 65_537, payload.length}) {
            try (var input = new ByteArrayInputStream(payload) {
                @Override public int read(byte[] target, int offset, int length) {
                    return super.read(target, offset, Math.min(length, 11_003));
                }
            }) {
                var result = RetainedObjectDigests.read(input, payload.length, prefix);
                assertThat(result.complete()).isEqualTo(Sha256Digests.sha256Hex(payload));
                assertThat(result.prefix()).isEqualTo(Sha256Digests.sha256Hex(Arrays.copyOf(payload, prefix)));
            }
        }
    }

    @Test
    void rejectsTruncatedOrOverlongProviderBodiesWithoutConsumingAnUnboundedTail() {
        byte[] payload = new byte[1024];
        assertThatThrownBy(() -> RetainedObjectDigests.read(new ByteArrayInputStream(payload), 1025, 3))
                .isInstanceOf(EOFException.class);
        var trailing = new ByteArrayInputStream(payload);
        assertThatThrownBy(() -> RetainedObjectDigests.read(trailing, 8, 3)).isInstanceOf(IOException.class);
        assertThat(trailing.available()).isEqualTo(1024 - 9);
        assertThatThrownBy(() -> RetainedObjectDigests.read(new ByteArrayInputStream(payload), 3, 4))
                .isInstanceOf(IOException.class);
    }
}
