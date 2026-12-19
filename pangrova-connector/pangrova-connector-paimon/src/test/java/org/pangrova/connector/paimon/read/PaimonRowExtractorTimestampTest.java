package org.pangrova.connector.paimon.read;

import java.time.LocalDateTime;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryRowWriter;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Positive SDK timestamp extraction for compact and extended binary row layouts. */
class PaimonRowExtractorTimestampTest {
    @Test
    void exactDeclaredPrecisionPreservesOrdinaryCompactAndNanosecondValues() {
        var millisecond = LocalDateTime.of(2026, 12, 9, 10, 20, 30, 123_000_000);
        var nanosecond = millisecond.withNano(123_456_789);
        var row = new BinaryRow(4);
        var writer = new BinaryRowWriter(row);
        writer.writeTimestamp(0, Timestamp.fromLocalDateTime(millisecond), 3);
        writer.writeTimestamp(1, Timestamp.fromLocalDateTime(nanosecond), 9);
        writer.writeTimestamp(2, Timestamp.fromLocalDateTime(millisecond), 3);
        writer.writeTimestamp(3, Timestamp.fromLocalDateTime(nanosecond), 9);
        writer.complete();
        assertThat(PaimonRowExtractor.getValue(row, 0, DataTypes.TIMESTAMP(3))).isEqualTo(millisecond);
        assertThat(PaimonRowExtractor.getValue(row, 1, DataTypes.TIMESTAMP(9))).isEqualTo(nanosecond);
        assertThat(PaimonRowExtractor.getValue(row, 2, DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)))
                .isEqualTo(millisecond);
        assertThat(PaimonRowExtractor.getValue(row, 3, DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9)))
                .isEqualTo(nanosecond);
    }
}
