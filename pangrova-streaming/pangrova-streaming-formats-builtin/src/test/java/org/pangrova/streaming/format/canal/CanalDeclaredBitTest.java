package org.pangrova.streaming.format.canal;

import org.junit.jupiter.api.Test;
import org.pangrova.streaming.api.source.SourceRecord;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.Objects;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual Canal 1.1.8 FlatMessage with the producer's unsigned BIT integer representations. */
class CanalDeclaredBitTest {

    @Test
    void preservesUnsignedValuesAndPartialOldImageWithoutGuessingBooleanOrText() throws IOException {
        byte[] fixture;
        try (var stream = Objects.requireNonNull(getClass().getResourceAsStream("/canal/bit-update.json"))) {
            fixture = stream.readAllBytes();
        }
        var event = new CanalJsonConverter().decode(new SourceRecord("fixture", 0, 1,
                new byte[]{1}, fixture, 0)).envelopes().get(0);
        assertThat(event.after().get("flag")).isEqualTo(1);
        assertThat(event.before().get("flag")).isEqualTo(0);
        assertThat(event.after().get("mask")).isEqualTo(4294967295L);
        assertThat(event.before().get("mask")).isEqualTo(0);
        assertThat(event.after().get("wide_mask")).isEqualTo(new BigDecimal("18446744073709551615"));
        assertThat(event.before().get("wide_mask")).isEqualTo(Long.MAX_VALUE);
        assertThat(event.after().get("no_mysql_type")).isEqualTo(256);
        assertThat(event.after().get("narrow_mask")).isEqualTo(255);
        assertThat(event.after().get("optional_mask")).isNull();
        assertThat(event.after().get("note")).isEqualTo("18446744073709551615");
        assertThat(event.after().get("raw_mask")).isEqualTo("0111");
        assertThat(event.after().get("missing_jdbc")).isEqualTo("255");
    }
}
