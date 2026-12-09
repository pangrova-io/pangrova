package org.pangrova.streaming.format.canal;

import org.junit.jupiter.api.Test;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.enums.CdcOperation;
import org.pangrova.streaming.api.source.SourceRecord;

import java.io.IOException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Objects;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Ordinary wall-time/date fixtures serialized from the released Canal 1.1.8 FlatMessage.
 * RowsLogBuffer blob 86fbed04981d793f167394a878834552a0e7b3a5 defines space-separated DATETIME.
 */
class CanalDeclaredCalendarTest {

    @Test
    void explicitDateAndDatetimeRestoreNeutralCalendarValuesInBothImages() throws IOException {
        var event = decode("/canal/calendar-update.json");
        assertThat(event.operation()).isEqualTo(CdcOperation.UPDATE);
        assertThat(event.before().get("id")).isEqualTo(2L);
        assertThat(event.before().get("day")).isEqualTo(LocalDate.of(1969, 12, 31));
        assertThat(event.before().get("event_time"))
                .isEqualTo(LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999_999_000));
        assertThat(event.after().get("day")).isEqualTo(LocalDate.of(2018, 6, 20));
        assertThat(event.after().get("event_time"))
                .isEqualTo(LocalDateTime.of(2018, 6, 20, 15, 13, 16, 945_104_000));
        assertThat(event.after().get("date_without_mysql_type")).isEqualTo(LocalDate.of(2018, 6, 20));
        assertThat(event.before().get("raw_text")).isEqualTo("2018-06-20 15:13:16.945104");
        assertThat(event.after().get("raw_text")).isEqualTo("2018-06-20 15:13:16.945104");
        // The same JDBC TIMESTAMP code does not prove a MySQL TIMESTAMP's source timezone.
        assertThat(event.after().get("ts")).isEqualTo("2018-06-20 17:13:16.945104");
        assertThat(event.after().get("ts_without_mysql_type")).isEqualTo("2018-06-20 17:13:16.945104");
        // MySQL TIME is a signed duration, not necessarily a time of day.
        assertThat(event.after().get("duration")).isEqualTo("-27:10:00.123456");
    }

    @Test
    void ordinaryInsertKeepsNullCalendarFields() throws IOException {
        var event = decode("/canal/calendar-null.json");
        assertThat(event.operation()).isEqualTo(CdcOperation.INSERT);
        assertThat(event.after().get("day")).isNull();
        assertThat(event.after().get("event_time")).isNull();
    }

    private static CdcEnvelope decode(String path) throws IOException {
        try (var fixture = Objects.requireNonNull(CanalDeclaredCalendarTest.class.getResourceAsStream(path))) {
            return new CanalJsonConverter().decode(new SourceRecord("fixture", 0, 1,
                    new byte[] {1}, fixture.readAllBytes(), 0)).envelopes().get(0);
        }
    }
}
