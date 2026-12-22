package org.pangrova.client.jdbc;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Zone-aware temporal parameters and the SQL type a caller declares through {@code setObject}.
 * The driver renders parameters as typed SQL literals, so a bound {@code OffsetDateTime} must reach
 * the engine as a zoned timestamp rather than as a quoted string, and a declared target type the value
 * cannot render must fail before the statement leaves the client.
 */
class JdbcZonedTemporalParameterTest {

    @Test
    void zoneAwareTemporalsBindAsZonedSqlLiterals() throws Exception {
        assertThat(SqlParameterSubstitutor.substitute("SELECT ?, ?, ?",
                Map.of(1, OffsetDateTime.parse("2024-01-15T10:30:00+08:00"),
                        2, Instant.ofEpochSecond(1_705_285_800L),
                        3, ZonedDateTime.of(LocalDateTime.of(2024, 1, 15, 10, 30), ZoneId.of("Asia/Shanghai")))))
                .isEqualTo("SELECT TIMESTAMP WITH TIME ZONE '2024-01-15 02:30:00.000000+00:00', "
                        + "TIMESTAMP WITH TIME ZONE '2024-01-15 02:30:00.000000+00:00', "
                        + "TIMESTAMP WITH TIME ZONE '2024-01-15 02:30:00.000000+00:00'");
    }

    @Test
    void nonUtcOffsetsKeepTheirInstantAndFraction() throws Exception {
        assertThat(SqlParameterSubstitutor.substitute("SELECT ?",
                Map.of(1, OffsetDateTime.parse("2024-01-15T10:30:00.123456+05:30"))))
                .isEqualTo("SELECT TIMESTAMP WITH TIME ZONE '2024-01-15 05:00:00.123456+00:00'");
    }

    @Test
    void subMicrosecondNanosFailInsteadOfSilentlyRounding() {
        assertThatThrownBy(() -> SqlParameterSubstitutor.substitute("SELECT ?",
                Map.of(1, OffsetDateTime.parse("2024-01-15T10:30:00.123456789Z"))))
                .isInstanceOf(java.sql.SQLException.class)
                .hasMessageContaining("exceeds microsecond parameter precision");
    }

    @Test
    void localTimestampsKeepTheirNanosecondsForBothJavaTypes() throws Exception {
        assertThat(SqlParameterSubstitutor.substitute("SELECT ?, ?",
                Map.of(1, LocalDateTime.of(2024, 1, 15, 10, 30, 45, 123_456_789),
                        2, java.sql.Timestamp.valueOf("2024-01-15 10:30:45.123456789"))))
                .isEqualTo("SELECT TIMESTAMP '2024-01-15 10:30:45.123456789', "
                        + "TIMESTAMP '2024-01-15 10:30:45.123456789'");
    }

    @Test
    void zoneBearingTimeHasNoLiteralForm() {
        assertThatThrownBy(() -> SqlParameterSubstitutor.substitute("SELECT ?",
                Map.of(1, OffsetTime.parse("10:30:00+08:00"))))
                .isInstanceOf(java.sql.SQLException.class)
                .hasMessageContaining("TIME WITH TIME ZONE parameters have no SQL literal form");
    }

    @ParameterizedTest
    @ValueSource(ints = {Types.DATE, Types.TIME, Types.TIMESTAMP, Types.VARCHAR, Types.INTEGER, Types.BINARY})
    void declaredTargetTypeMustMatchTheBoundValue(int targetSqlType) {
        OffsetDateTime value = OffsetDateTime.parse("2024-01-15T10:30:00+08:00");
        assertThatThrownBy(() -> JdbcTargetType.normalize(value, targetSqlType))
                .isInstanceOf(java.sql.SQLException.class)
                .hasMessageContaining("Cannot bind");
    }

    @Test
    void zonedValueSatisfiesItsOwnDeclaredType() throws Exception {
        JdbcTargetType.normalize(OffsetDateTime.parse("2024-01-15T10:30:00+08:00"),
                Types.TIMESTAMP_WITH_TIMEZONE);
    }

    @ParameterizedTest
    @ValueSource(ints = {Types.DATE, Types.TIME, Types.TIMESTAMP, Types.TIMESTAMP_WITH_TIMEZONE,
            Types.VARCHAR, Types.INTEGER, Types.BIGINT, Types.DECIMAL, Types.BOOLEAN, Types.BINARY,
            Types.ARRAY, Types.OTHER, Types.JAVA_OBJECT, Types.SQLXML, Types.STRUCT})
    void nullIsAcceptedForEveryDeclaredType(int targetSqlType) throws Exception {
        JdbcTargetType.normalize(null, targetSqlType);
    }

    @Test
    void declaredTypesAcceptTheirMatchingJavaValues() throws Exception {
        JdbcTargetType.normalize(LocalDate.of(2024, 1, 15), Types.DATE);
        JdbcTargetType.normalize(java.sql.Date.valueOf("2024-01-15"), Types.DATE);
        JdbcTargetType.normalize(LocalTime.of(10, 30), Types.TIME);
        JdbcTargetType.normalize(LocalDateTime.of(2024, 1, 15, 10, 30), Types.TIMESTAMP);
        JdbcTargetType.normalize(Instant.now(), Types.TIMESTAMP_WITH_TIMEZONE);
        JdbcTargetType.normalize("text", Types.VARCHAR);
        JdbcTargetType.normalize(7L, Types.BIGINT);
        JdbcTargetType.normalize(new BigDecimal("1.25"), Types.DECIMAL);
        JdbcTargetType.normalize(Boolean.TRUE, Types.BOOLEAN);
        JdbcTargetType.normalize(new byte[]{1}, Types.VARBINARY);
        JdbcTargetType.normalize(java.util.UUID.randomUUID(), Types.OTHER);
    }

    @Test
    void fractionalValueCannotBindAnIntegerColumn() {
        assertThatThrownBy(() -> JdbcTargetType.normalize(1.5, Types.INTEGER))
                .isInstanceOf(java.sql.SQLException.class)
                .hasMessageContaining("exactly as INTEGER");
        assertThatThrownBy(() -> JdbcTargetType.normalize("2024-01-15", Types.DATE))
                .isInstanceOf(java.sql.SQLException.class)
                .hasMessageContaining("expected LocalDate or java.sql.Date");
    }

    @Test
    void unsupportedSqlTypesFailInsteadOfRenderingToString() {
        assertThatThrownBy(() -> JdbcTargetType.normalize(new Object(), Types.STRUCT))
                .isInstanceOf(java.sql.SQLFeatureNotSupportedException.class)
                .hasMessageContaining("Unsupported target SQL type");
        assertThatThrownBy(() -> JdbcTargetType.normalize("<x/>", Types.SQLXML))
                .isInstanceOf(java.sql.SQLFeatureNotSupportedException.class)
                .hasMessageContaining("SQLXML");
    }
}
