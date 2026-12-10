package org.pangrova.connector.paimon.write;

import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DateType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.TimeType;
import org.junit.jupiter.api.Test;
import org.pangrova.types.value.TypedRow;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonExactValueCoercionTest {
    @Test
    void decimalRepresentableAtDeclaredScaleKeepsExactValue() {
        var converter = new PaimonRowConverter(new RowType(List.of(
                new DataField(0, "amount", new DecimalType(10, 2)))));
        for (String source : List.of("12.3", "12.3000")) {
            var row = TypedRow.builder().putRaw("amount", new BigDecimal(source)).build();
            assertThat(converter.convert(row).getDecimal(0, 10, 2).toBigDecimal())
                    .isEqualTo(new BigDecimal("12.30"));
        }
        var needsExplicitRounding = TypedRow.builder().putRaw("amount", new BigDecimal("12.345")).build();
        assertThatThrownBy(() -> converter.convert(needsExplicitRounding))
                .isInstanceOf(ArithmeticException.class).hasMessageContaining("explicit scale conversion");
    }

    @Test
    void mapKeyNarrowingCannotSilentlyOverwriteAnEntryWithNullValue() {
        var converter = new PaimonRowConverter(new RowType(List.of(
                new DataField(0, "weights", DataTypes.MAP(DataTypes.FLOAT(), DataTypes.STRING())))));
        Map<Double, String> input = new LinkedHashMap<>();
        input.put(16_777_216d, null);
        input.put(16_777_217d, "distinct");
        assertThatThrownBy(() -> converter.convert(TypedRow.builder().putRaw("weights", input).build()))
                .isInstanceOf(org.pangrova.connector.api.exception.ConnectorException.class)
                .hasMessageContaining("Distinct source MAP keys").hasMessageContaining("weights");
        input.remove(16_777_217d);
        input.put(16_777_218d, "distinct");
        var converted = converter.convert(TypedRow.builder().putRaw("weights", input).build()).getMap(0);
        assertThat(converted.size()).isEqualTo(2);
        assertThat(converted.keyArray().getFloat(0)).isEqualTo(16_777_216f);
        assertThat(converted.valueArray().isNullAt(0)).isTrue();
        assertThat(converted.keyArray().getFloat(1)).isEqualTo(16_777_218f);
        assertThat(converted.valueArray().getString(1).toString()).isEqualTo("distinct");
    }

    @Test
    void timeAndDateUseExactPhysicalIntegerUnits() {
        var converter = new PaimonRowConverter(new RowType(List.of(
                new DataField(0, "tm", new TimeType(3)),
                new DataField(1, "day", new DateType()))));
        var logical = TypedRow.builder().putRaw("tm", LocalTime.of(23, 59, 59, 999_000_000))
                .putRaw("day", LocalDate.of(1969, 12, 31)).build();
        var physical = TypedRow.builder().putRaw("tm", new BigDecimal("86399999.0"))
                .putRaw("day", new BigDecimal("-1.0")).build();
        for (var row : List.of(logical, physical)) {
            var converted = converter.convert(row);
            assertThat(converted.getInt(0)).isEqualTo(86_399_999);
            assertThat(converted.getInt(1)).isEqualTo(-1);
        }
        var subMillis = TypedRow.builder().putRaw("tm", LocalTime.of(0, 0, 0, 1))
                .putRaw("day", LocalDate.of(1970, 1, 1)).build();
        assertThatThrownBy(() -> converter.convert(subMillis))
                .isInstanceOf(ArithmeticException.class).hasMessageContaining("sub-millisecond");
    }
    @Test
    void timestampDomainsKeepExactlyRepresentableFractionsAcrossAllSdkPrecisions() {
        int unit = 1_000_000_000;
        for (int precision = 0; precision <= 9; precision++) {
            var value = LocalDateTime.of(1969, 12, 31, 23, 59, 59, precision == 0 ? 0 : 9 * unit);
            var converter = new PaimonRowConverter(new RowType(List.of(
                    new DataField(0, "naive", DataTypes.TIMESTAMP(precision)),
                    new DataField(1, "zoned", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(precision)))));
            var logical = TypedRow.builder().putRaw("naive", value).putRaw("zoned", value.toString()).build();
            var converted = converter.convert(logical);
            assertThat(converted.getTimestamp(0, precision).toLocalDateTime()).isEqualTo(value);
            assertThat(converted.getTimestamp(1, precision).toLocalDateTime()).isEqualTo(value);
            if (precision < 9) {
                var needsConversion = TypedRow.builder().putRaw("naive", value.plusNanos(1L))
                        .putRaw("zoned", value).build();
                assertThatThrownBy(() -> converter.convert(needsConversion))
                        .isInstanceOf(ArithmeticException.class).hasMessageContaining("explicit precision conversion");
            }
            unit /= 10;
        }
    }
}
