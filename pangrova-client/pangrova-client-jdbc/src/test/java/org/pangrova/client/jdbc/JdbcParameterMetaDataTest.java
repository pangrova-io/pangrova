package org.pangrova.client.jdbc;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.pangrova.client.http.PangrovaRestClient;

import com.sun.net.httpserver.HttpServer;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.sql.Date;
import java.sql.ParameterMetaData;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Parameter metadata reports the declaration the driver will render, not a default.
 *
 * <p>Every case pins two surfaces against one another: what {@code ParameterMetaData} answers, and the SQL text
 * the substitutor actually sends. A parameter whose metadata and literal disagree would make a BI tool plan a
 * column type the engine never receives.</p>
 */
@DisplayName("JdbcParameterMetaData")
class JdbcParameterMetaDataTest {

    private HttpServer server;
    private int port;

    @BeforeEach
    void setUp() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        port = server.getAddress().getPort();
        server.start();
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    static Stream<Arguments> boundValues() {
        return Stream.of(
                Arguments.of(true, Types.BOOLEAN, "BOOLEAN", Boolean.class.getName()),
                Arguments.of((byte) 1, Types.TINYINT, "TINYINT", Byte.class.getName()),
                Arguments.of((short) 1, Types.SMALLINT, "SMALLINT", Short.class.getName()),
                Arguments.of(1, Types.INTEGER, "INTEGER", Integer.class.getName()),
                Arguments.of(1L, Types.BIGINT, "BIGINT", Long.class.getName()),
                Arguments.of(1.5f, Types.REAL, "FLOAT", Float.class.getName()),
                Arguments.of(1.5d, Types.DOUBLE, "DOUBLE", Double.class.getName()),
                Arguments.of(new BigDecimal("12.34"), Types.DECIMAL, "DECIMAL(4,2)", BigDecimal.class.getName()),
                Arguments.of(new BigInteger("9"), Types.BIGINT, "BIGINT", Long.class.getName()),
                Arguments.of(new BigInteger("12345678901234567890123"), Types.DECIMAL, "DECIMAL(23,0)",
                        BigDecimal.class.getName()),
                Arguments.of("text", Types.VARCHAR, "VARCHAR", String.class.getName()),
                Arguments.of(new byte[]{1, 2}, Types.VARBINARY, "VARBINARY", byte[].class.getName()),
                Arguments.of(UUID.nameUUIDFromBytes(new byte[]{1}), Types.OTHER, "UUID", UUID.class.getName()),
                Arguments.of(LocalDate.of(2026, 12, 11), Types.DATE, "DATE", LocalDate.class.getName()),
                Arguments.of(Date.valueOf("2026-12-11"), Types.DATE, "DATE", LocalDate.class.getName()),
                Arguments.of(LocalTime.of(1, 2, 3), Types.TIME, "TIME(6)", LocalTime.class.getName()),
                Arguments.of(Time.valueOf("01:02:03"), Types.TIME, "TIME(6)", LocalTime.class.getName()),
                Arguments.of(LocalDateTime.of(2026, 12, 11, 1, 2, 3), Types.TIMESTAMP, "TIMESTAMP(6)",
                        LocalDateTime.class.getName()),
                Arguments.of(LocalDateTime.of(2026, 12, 11, 1, 2, 3, 123_456_789), Types.TIMESTAMP,
                        "TIMESTAMP(9)", LocalDateTime.class.getName()),
                Arguments.of(Timestamp.valueOf("2026-12-11 01:02:03"), Types.TIMESTAMP, "TIMESTAMP(6)",
                        LocalDateTime.class.getName()),
                Arguments.of(Instant.ofEpochSecond(1_700_000_000L), Types.TIMESTAMP_WITH_TIMEZONE,
                        "TIMESTAMP_TZ(6)", OffsetDateTime.class.getName()),
                Arguments.of(OffsetDateTime.parse("2026-12-11T01:02:03Z"), Types.TIMESTAMP_WITH_TIMEZONE,
                        "TIMESTAMP_TZ(6)", OffsetDateTime.class.getName()),
                Arguments.of(ZonedDateTime.parse("2026-12-11T01:02:03+08:00[Asia/Shanghai]"),
                        Types.TIMESTAMP_WITH_TIMEZONE, "TIMESTAMP_TZ(6)", OffsetDateTime.class.getName()));
    }

    @ParameterizedTest(name = "{0} is reported as {2}")
    @MethodSource("boundValues")
    void boundValueReportsTheDeclarationTheRendererWrites(Object value, int sqlType, String typeName,
            String className) throws SQLException {
        PangrovaPreparedStatement statement = prepare("SELECT * FROM t WHERE c = ?");
        statement.setObject(1, value);
        ParameterMetaData meta = statement.getParameterMetaData();
        assertThat(meta.getParameterType(1)).isEqualTo(sqlType);
        assertThat(meta.getParameterTypeName(1)).isEqualTo(typeName);
        assertThat(meta.getParameterClassName(1)).isEqualTo(className);
    }

    @ParameterizedTest(name = "{0} renders as a {2} literal")
    @MethodSource("typedLiterals")
    void literalCarriesTheProjectedDomain(Object value, String ignored, String literalFragment)
            throws SQLException {
        PangrovaPreparedStatement statement = prepare("SELECT * FROM t WHERE c = ?");
        statement.setObject(1, value);
        assertThat(statement.substituteParameters()).contains(literalFragment);
    }

    static Stream<Arguments> typedLiterals() {
        return Stream.of(
                Arguments.of(true, "BOOLEAN", "= TRUE"),
                Arguments.of(new byte[]{0, 1}, "VARBINARY", "= X'0001'"),
                Arguments.of(UUID.nameUUIDFromBytes(new byte[]{1}), "UUID", "= UUID '"),
                Arguments.of(LocalDate.of(2026, 12, 11), "DATE", "= DATE '2026-12-11'"),
                Arguments.of(LocalTime.of(1, 2, 3), "TIME(6)", "= TIME '01:02:03.000000'"),
                Arguments.of(LocalDateTime.of(2026, 12, 11, 1, 2, 3), "TIMESTAMP(6)",
                        "= TIMESTAMP '2026-12-11 01:02:03.000000'"),
                // A nanosecond value keeps its three extra digits rather than being padded into six.
                Arguments.of(LocalDateTime.of(2026, 12, 11, 1, 2, 3, 123_456_789), "TIMESTAMP(9)",
                        "= TIMESTAMP '2026-12-11 01:02:03.123456789'"),
                // Digits the value does not carry are still written out, so the width sent is the width declared.
                Arguments.of(LocalDateTime.of(2026, 12, 11, 1, 2, 3, 100_000_000), "TIMESTAMP(6)",
                        "= TIMESTAMP '2026-12-11 01:02:03.100000'"));
    }

    @Test
    @DisplayName("decimal reports the value's own digits")
    void decimalCarriesItsDigits() throws SQLException {
        PangrovaPreparedStatement statement = prepare("SELECT * FROM t WHERE c = ?");
        statement.setBigDecimal(1, new BigDecimal("12.340"));
        ParameterMetaData meta = statement.getParameterMetaData();
        assertThat(meta.getParameterTypeName(1)).isEqualTo("DECIMAL(5,3)");
        assertThat(meta.getPrecision(1)).isEqualTo(5);
        assertThat(meta.getScale(1)).isEqualTo(3);
        assertThat(meta.isSigned(1)).isTrue();
    }

    @Test
    @DisplayName("array reports its declared element declaration")
    void arrayReportsItsElement() throws SQLException {
        PangrovaPreparedStatement statement = prepare("SELECT * FROM t WHERE c = ?");
        statement.setArray(1, connection().createArrayOf("DECIMAL(10,2)", new Object[]{new BigDecimal("1.25")}));
        ParameterMetaData meta = statement.getParameterMetaData();
        assertThat(meta.getParameterType(1)).isEqualTo(Types.ARRAY);
        assertThat(meta.getParameterTypeName(1)).isEqualTo("ARRAY(DECIMAL(10,2))");
        assertThat(meta.getParameterClassName(1)).isEqualTo(List.class.getName());
    }

    @Test
    @DisplayName("a declared target type answers for a SQL null")
    void declaredTypeAnswersForNull() throws SQLException {
        PangrovaPreparedStatement statement = prepare("SELECT * FROM t WHERE a = ? AND b = ? AND c = ?");
        statement.setNull(1, Types.DATE);
        statement.setNull(2, Types.TIMESTAMP_WITH_TIMEZONE);
        statement.setNull(3, Types.FLOAT);
        ParameterMetaData meta = statement.getParameterMetaData();
        assertThat(meta.getParameterTypeName(1)).isEqualTo("DATE");
        assertThat(meta.getParameterTypeName(2)).isEqualTo("TIMESTAMP_TZ(6)");
        assertThat(meta.getParameterType(2)).isEqualTo(Types.TIMESTAMP_WITH_TIMEZONE);
        // JDBC defines Types.FLOAT as double precision; the engine's 32-bit FLOAT is Types.REAL.
        assertThat(meta.getParameterType(3)).isEqualTo(Types.DOUBLE);
        assertThat(meta.getParameterTypeName(3)).isEqualTo("DOUBLE");
        assertThat(statement.substituteParameters())
                .isEqualTo("SELECT * FROM t WHERE a = NULL AND b = NULL AND c = NULL");
    }

    @Test
    @DisplayName("a declared width is reported for a fixed-width domain")
    void declaredWidthIsReported() throws SQLException {
        PangrovaPreparedStatement statement = prepare("SELECT * FROM t WHERE a = ? AND b = ?");
        statement.setObject(1, null, Types.CHAR, 4);
        statement.setObject(2, "ab", Types.VARCHAR, 64);
        ParameterMetaData meta = statement.getParameterMetaData();
        assertThat(meta.getParameterTypeName(1)).isEqualTo("CHAR(4)");
        assertThat(meta.getPrecision(1)).isEqualTo(4);
        assertThat(meta.getParameterTypeName(2)).isEqualTo("VARCHAR");
    }

    @Test
    @DisplayName("an unmapped parameter is unknown rather than assumed to be a string")
    void unmappedParameterIsUnknown() throws SQLException {
        PangrovaPreparedStatement statement = prepare("SELECT * FROM t WHERE a = ? AND b = ?");
        assertThat(statement.getParameterMetaData().getParameterType(1)).isEqualTo(Types.OTHER);
        assertThat(statement.getParameterMetaData().getParameterTypeName(1)).isEqualTo("UNKNOWN");
        statement.setObject(2, "bound");
        assertThat(statement.getParameterMetaData().getParameterTypeName(1)).isEqualTo("UNKNOWN");
        assertThat(statement.getParameterMetaData().getParameterTypeName(2)).isEqualTo("VARCHAR");
    }

    @Test
    @DisplayName("clearing bindings returns a parameter to unknown")
    void clearParametersForgetsTheType() throws SQLException {
        PangrovaPreparedStatement statement = prepare("SELECT * FROM t WHERE a = ?");
        statement.setLong(1, 7L);
        assertThat(statement.getParameterMetaData().getParameterTypeName(1)).isEqualTo("BIGINT");
        statement.clearParameters();
        assertThat(statement.getParameterMetaData().getParameterTypeName(1)).isEqualTo("UNKNOWN");
    }

    @Test
    @DisplayName("nullability is unknown without a server-side prepare")
    void nullabilityIsUnknown() throws SQLException {
        PangrovaPreparedStatement statement = prepare("SELECT * FROM t WHERE a = ?");
        statement.setString(1, "x");
        assertThat(statement.getParameterMetaData().isNullable(1))
                .isEqualTo(ParameterMetaData.parameterNullableUnknown);
        assertThat(statement.getParameterMetaData().getParameterMode(1))
                .isEqualTo(ParameterMetaData.parameterModeIn);
    }

    @Test
    @DisplayName("a value with no SQL literal form is refused instead of stringified")
    void unrenderableValueIsRefused() throws SQLException {
        PangrovaPreparedStatement statement = prepare("SELECT * FROM t WHERE a = ?");
        Object arbitrary = new Object() {
            @Override public String toString() { return "2026-12-11"; }
        };
        statement.setObject(1, arbitrary);
        assertThatThrownBy(() -> statement.getParameterMetaData().getParameterType(1))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("has no SQL literal form");
        assertThatThrownBy(statement::substituteParameters)
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("has no SQL literal form");
    }

    @Test
    @DisplayName("a decimal wider than the engine publishes is refused, not truncated")
    void oversizedDecimalIsRefused() throws SQLException {
        PangrovaPreparedStatement statement = prepare("SELECT * FROM t WHERE a = ?");
        statement.setBigDecimal(1, new BigDecimal("1".repeat(40)));
        assertThatThrownBy(() -> statement.getParameterMetaData().getParameterType(1))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("DECIMAL(38)");
    }

    @Test
    @DisplayName("a temporal value finer than the domain declares is refused on both surfaces")
    void finerThanTheDeclaredScaleIsRefused() throws SQLException {
        PangrovaPreparedStatement statement = prepare("SELECT * FROM t WHERE a = ? AND b = ?");
        statement.setObject(1, LocalTime.of(1, 2, 3, 123_456_789));
        statement.setObject(2, Instant.ofEpochSecond(1_700_000_000L, 123_456_789L));
        assertThatThrownBy(() -> statement.getParameterMetaData().getParameterTypeName(1))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("TIME exceeds microsecond parameter precision");
        assertThatThrownBy(statement::substituteParameters)
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("microsecond parameter precision");
        assertThatThrownBy(() -> statement.getParameterMetaData().getParameterTypeName(2))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("TIMESTAMP WITH TIME ZONE exceeds microsecond parameter precision");
    }

    @Test
    @DisplayName("a timestamp element finer than its declaration is refused")
    void nanosecondTimestampElementNeedsTheNineDigitDeclaration() throws SQLException {
        // Element values are normalized when the array is built, so an over-precise element is refused before the
        // caller reaches execution rather than after the engine would have truncated it.
        assertThatThrownBy(() -> connection().createArrayOf("TIMESTAMP",
                new Object[]{LocalDateTime.of(2026, 12, 11, 1, 2, 3, 123_456_789)}))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("finer than the declared element type");
        PangrovaPreparedStatement widened = prepare("SELECT * FROM t WHERE a = ?");
        widened.setArray(1, connection().createArrayOf("TIMESTAMP(9)",
                new Object[]{LocalDateTime.of(2026, 12, 11, 1, 2, 3, 123_456_789)}));
        assertThat(widened.getParameterMetaData().getParameterTypeName(1)).isEqualTo("ARRAY(TIMESTAMP(9))");
        assertThat(widened.substituteParameters())
                .isEqualTo("SELECT * FROM t WHERE a = ARRAY[CAST(TIMESTAMP '2026-12-11 01:02:03.123456789'"
                        + " AS TIMESTAMP(9))]");
    }

    @Test
    @DisplayName("out-of-range parameter index is refused")
    void outOfRangeIndex() throws SQLException {
        PangrovaPreparedStatement statement = prepare("SELECT * FROM t WHERE a = ?");
        ParameterMetaData meta = statement.getParameterMetaData();
        assertThatThrownBy(() -> meta.getParameterType(2)).isInstanceOf(SQLException.class)
                .hasMessageContaining("out of range");
        assertThatThrownBy(() -> meta.getParameterTypeName(0)).isInstanceOf(SQLException.class)
                .hasMessageContaining("out of range");
    }

    private PangrovaPreparedStatement prepare(String sql) {
        return new PangrovaPreparedStatement(connection(), sql);
    }

    private PangrovaConnection connection() {
        PangrovaRestClient restClient = PangrovaRestClient.builder()
                .coordinatorHost("127.0.0.1")
                .coordinatorPort(port)
                .connectTimeout(Duration.ofSeconds(2))
                .requestTimeout(Duration.ofSeconds(2))
                .build();
        return new PangrovaConnection(restClient, null);
    }
    @Test
    void typedIntegerNormalizesExactValuesAndRejectsOverflowBeforeReplacingPreviousBinding() throws SQLException {
        try (var statement = prepare("SELECT ?")) {
            for (boolean scaled : List.of(false, true)) {
                bindInteger(statement, 2.0d, Types.INTEGER, scaled);
                assertThat(statement.getParameterMetaData().getParameterType(1)).isEqualTo(Types.INTEGER);
                assertThat(statement.substituteParameters()).isEqualTo("SELECT CAST(2 AS INTEGER)");

                bindInteger(statement, 127, Types.TINYINT, scaled);
                assertThat(statement.getParameterMetaData().getParameterType(1)).isEqualTo(Types.TINYINT);
                assertThat(statement.substituteParameters()).isEqualTo("SELECT CAST(127 AS TINYINT)");
                for (Number invalid : List.of(128, -129, 1.5, Double.NaN, Double.POSITIVE_INFINITY,
                        Float.NEGATIVE_INFINITY)) {
                    assertThatThrownBy(() -> bindInteger(statement, invalid, Types.TINYINT, scaled))
                            .isInstanceOfSatisfying(SQLException.class,
                                    e -> assertThat(e.getSQLState()).isEqualTo("22003"));
                }
                assertThat(statement.substituteParameters()).isEqualTo("SELECT CAST(127 AS TINYINT)");

                bindInteger(statement, new BigDecimal("-32768.0"), Types.SMALLINT, scaled);
                assertThat(statement.substituteParameters()).isEqualTo("SELECT CAST(-32768 AS SMALLINT)");
                bindInteger(statement, Math.nextDown(0x1.0p63), Types.BIGINT, scaled);
                assertThat(statement.substituteParameters()).isEqualTo("SELECT CAST(9223372036854774784 AS BIGINT)");
                assertThatThrownBy(() -> bindInteger(statement, 0x1.0p63, Types.BIGINT, scaled))
                        .isInstanceOfSatisfying(SQLException.class,
                                e -> assertThat(e.getSQLState()).isEqualTo("22003"));
                statement.setObject(1, 127);
                assertThat(statement.substituteParameters()).isEqualTo("SELECT 127");
                bindInteger(statement, null, Types.TINYINT, scaled);
                assertThat(statement.getParameterMetaData().getParameterType(1)).isEqualTo(Types.TINYINT);
                assertThat(statement.substituteParameters()).isEqualTo("SELECT NULL");
            }
        }
    }

    private static void bindInteger(PangrovaPreparedStatement statement, Number value, int type, boolean scaled)
            throws SQLException {
        if (scaled) {
            statement.setObject(1, value, type, 0);
        } else {
            statement.setObject(1, value, type);
        }
    }
}
