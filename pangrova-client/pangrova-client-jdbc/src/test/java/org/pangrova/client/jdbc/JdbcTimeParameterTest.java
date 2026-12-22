package org.pangrova.client.jdbc;

import org.junit.jupiter.api.Test;

import java.sql.Time;
import java.time.LocalTime;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** JDBC standard Java temporal parameter values preserve their exact SQL TIME spelling. */
class JdbcTimeParameterTest {
    @Test
    void localTimeAndJdbcTimeBindAsTypedSqlLiterals() throws Exception {
        var exact = LocalTime.of(23, 59, 59, 123_456_000);
        assertThat(SqlParameterSubstitutor.substitute("SELECT ?, ?, ?",
                Map.of(1, exact, 2, LocalTime.MIDNIGHT, 3, Time.valueOf("04:05:06"))))
                .isEqualTo("SELECT TIME '23:59:59.123456', TIME '00:00:00.000000', TIME '04:05:06.000000'");
    }
}
