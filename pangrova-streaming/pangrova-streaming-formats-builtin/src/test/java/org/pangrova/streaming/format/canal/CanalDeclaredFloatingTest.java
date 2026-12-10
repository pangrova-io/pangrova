package org.pangrova.streaming.format.canal;

import org.junit.jupiter.api.Test;
import org.pangrova.streaming.api.exception.CdcRecordConversionException;
import org.pangrova.streaming.api.source.SourceRecord;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual Canal 1.1.8 FlatMessage serialized with RowsLogBuffer's declared REAL/DOUBLE string rules. */
class CanalDeclaredFloatingTest {
    @Test
    void officialBinaryWidthsAndBothImagesAreRestoredWithoutReinterpretingDecimalOrText() throws IOException {
        byte[] fixture;
        try (var stream = Objects.requireNonNull(getClass().getResourceAsStream("/canal/floating-update.json"))) {
            fixture = stream.readAllBytes();
        }
        var event = new CanalJsonConverter().decode(new SourceRecord("fixture", 0, 1,
                new byte[]{1}, fixture, 0)).envelopes().get(0);
        assertThat(event.after().get("floating_long")).isEqualTo(0x1.0p62);
        assertThat(event.before().get("floating_long")).isEqualTo(-0x1.0p63);
        assertThat(event.after().get("floating_decimal")).isEqualTo(0x1.0p62);
        assertThat(event.after().get("fraction")).isEqualTo(0.5d);
        assertThat(event.after().get("float_widen")).isEqualTo(0.1f);
        assertThat(event.before().get("float_widen")).isEqualTo(Float.MIN_VALUE);
        assertThat(Double.doubleToRawLongBits((Double) event.after().get("signed_zero"))).isEqualTo(Long.MIN_VALUE);
        assertThat(Double.doubleToRawLongBits((Double) event.before().get("signed_zero"))).isZero();
        assertThat(Float.floatToRawIntBits((Float) event.after().get("no_mysql_type"))).isEqualTo(Integer.MIN_VALUE);
        assertThat(event.after().get("exact_decimal")).isEqualTo(new BigDecimal("2.345600"));
        assertThat(event.after().get("ambiguous")).isEqualTo(new BigDecimal("0.100000"));
        assertThat(event.after().get("decimal_text")).isEqualTo(new BigDecimal("0.100000"));
        assertThat(event.after().get("label")).isEqualTo("-0.0");
        assertThat(event.after().get("optional_float")).isNull();
    }

    @Test
    void nonFiniteTextStillCannotEnterTheDeclaredNumericDomain() {
        for (String value : new String[]{"NaN", "Infinity", "-Infinity"}) {
            String fixture = """
                    {"type":"INSERT","database":"raw","table":"events","es":1700000000000,
                     "sqlType":{"reading":8},"mysqlType":{"reading":"double"},
                     "data":[{"reading":"%s"}]}
                    """.formatted(value);
            assertThatThrownBy(() -> new CanalJsonConverter().decode(new SourceRecord("fixture", 0, 0,
                    null, fixture.getBytes(StandardCharsets.UTF_8), 0)))
                    .isInstanceOf(CdcRecordConversionException.class).hasMessageContaining("reading");
        }
    }
}
