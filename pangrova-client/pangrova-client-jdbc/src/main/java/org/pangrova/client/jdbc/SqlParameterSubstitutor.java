package org.pangrova.client.jdbc;

import org.pangrova.client.http.SqlParameters;
import org.pangrova.common.text.SqlText;

import java.sql.Date;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZonedDateTime;
import java.util.Map;

/**
 * Inlines bound parameter values into SQL text with SQL-safe escaping.
 * Package-private helper extracted from {@link PangrovaPreparedStatement}.
 *
 * <p>Parameter markers ({@code ?}) outside of comments, single-quoted string
 * literals, and quoted identifiers are replaced positionally with the
 * literal form of the bound value.</p>
 */
final class SqlParameterSubstitutor {

    /** Rough size estimate of one inlined literal, used for buffer sizing. */
    private static final int LITERAL_SIZE_ESTIMATE = 10;

    private SqlParameterSubstitutor() {}

    /**
     * Substitutes parameter markers with their bound literal values.
     * Returns the final SQL string ready for execution.
     *
     * @throws SQLException if a marker has no bound parameter
     */
    static String substitute(String sql, Map<Integer, Object> parameters) throws SQLException {
        if (parameters.isEmpty() && !sql.contains("?")) {
            return sql;
        }
        var result = new StringBuilder(sql.length() + parameters.size() * LITERAL_SIZE_ESTIMATE);
        int start = 0;
        int index = 1;
        for (int marker; (marker = SqlText.nextParameterMarker(sql, start)) >= 0; start = marker + 1) {
            if (!parameters.containsKey(index)) throw new SQLException("Parameter " + index + " not set", "07001");
            result.append(sql, start, marker);
            SqlParameters.appendLiteral(result, sql, marker, toLiteral(parameters.get(index++)));
        }
        if (parameters.size() != index - 1) throw new SQLException("Too many SQL parameters", "07001");
        return result.append(sql, start, sql.length()).toString();
    }

    static int countPlaceholders(String sql) {
        int count = 0;
        for (int i = SqlText.nextParameterMarker(sql, 0); i >= 0; i = SqlText.nextParameterMarker(sql, i + 1)) {
            count++;
        }
        return count;
    }

    private static String toLiteral(Object value) throws SQLException {
        if (value == null) {
            return "NULL";
        }
        String typed = toTypedLiteral(value);
        if (typed == null) {
            // Rendering toString() as a string literal would send a value the caller never chose a type for,
            // and the engine would either reject it or coerce it into a column of a different domain.
            throw new SQLException("A parameter of class " + value.getClass().getName()
                    + " has no SQL literal form in this driver; bind a value of an admitted class, or"
                    + " convert it to String, byte[] or a temporal type first", "07006");
        }
        return typed;
    }

    private static String toTypedLiteral(Object value) throws SQLException {
        if (value instanceof JdbcTargetType.JdbcIntegerLiteral integer) {
            return integer.render();
        }
        if (value instanceof JdbcArrayParameter array) {
            return array.render(SqlParameterSubstitutor::toLiteral);
        }
        if (value instanceof Number || value instanceof byte[] || value instanceof String
                || value instanceof Boolean || value instanceof java.util.UUID) {
            try {
                return SqlParameters.literal(value);
            } catch (ArithmeticException invalid) {
                throw new SQLException(invalid.getMessage(), "22003", invalid);
            } catch (IllegalArgumentException unsupported) {
                throw new SQLException(unsupported.getMessage(), "07006", unsupported);
            }
        }
        return toTemporalLiteral(value);
    }

    private static String toTemporalLiteral(Object value) throws SQLException {
        try {
            if (value instanceof LocalDate date) {
                return "DATE '" + date + "'";
            }
            if (value instanceof LocalDateTime timestamp) {
                return JdbcTemporalLiterals.timestamp(timestamp);
            }
            if (value instanceof Date d) {
                return "DATE '" + Date.valueOf(d.toLocalDate()) + "'";
            }
            if (value instanceof Timestamp ts) {
                return JdbcTemporalLiterals.timestamp(ts.toLocalDateTime());
            }
            if (value instanceof Time t) {
                return JdbcTemporalLiterals.time(t.toLocalTime());
            }
            if (value instanceof LocalTime time) {
                return JdbcTemporalLiterals.time(time);
            }
            if (value instanceof OffsetDateTime zoned) {
                return JdbcTemporalLiterals.timestampTz(zoned);
            }
            if (value instanceof ZonedDateTime zoned) {
                return JdbcTemporalLiterals.timestampTz(zoned.toInstant());
            }
            if (value instanceof Instant instant) {
                return JdbcTemporalLiterals.timestampTz(instant);
            }
            if (value instanceof OffsetTime) {
                // The engine stores time of day without a zone, so a zone-bearing time has no target type
                // and cannot be projected into SQL text without silently dropping its offset.
                throw new SQLException("TIME WITH TIME ZONE parameters have no SQL literal form", "07006");
            }
        } catch (RuntimeException failure) {
            throw new SQLException("Invalid temporal parameter", "07006", failure);
        }
        return null;
    }
}
