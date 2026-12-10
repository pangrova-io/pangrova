package org.pangrova.client.jdbc;

import org.pangrova.common.text.SqlNumericLiterals;

import java.math.BigDecimal;
import java.math.BigInteger;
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
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

/**
 * Inlines bound parameter values into SQL text with SQL-safe escaping.
 * Package-private helper extracted from {@link PangrovaPreparedStatement}.
 *
 * <p>Parameter markers ({@code ?}) outside of comments, single-quoted string
 * literals, and double-quoted identifiers are replaced positionally with the
 * literal form of the bound value.</p>
 */
final class SqlParameterSubstitutor {

    /** Rough size estimate of one inlined literal, used for buffer sizing. */
    private static final int LITERAL_SIZE_ESTIMATE = 10;
    private static final int TIME_PRECISION = 6;
    private static final int NANOS_PER_MICROSECOND = 1_000;
    private static final DateTimeFormatter TIME_FORMAT = new DateTimeFormatterBuilder()
            .appendPattern("HH:mm:ss").appendFraction(ChronoField.NANO_OF_SECOND, 0, TIME_PRECISION, true)
            .toFormatter(Locale.ROOT);
    /** Renders the instant in the documented canonical spelling, always with a numeric UTC offset. */
    private static final DateTimeFormatter INSTANT_FORMAT = new DateTimeFormatterBuilder()
            .appendPattern("yyyy-MM-dd HH:mm:ss").appendFraction(ChronoField.NANO_OF_SECOND, 0, TIME_PRECISION, true)
            .appendOffset("+HH:MM", "+00:00")
            .toFormatter(Locale.ROOT);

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
        SqlTextScanner scanner = new SqlTextScanner(sql);
        StringBuilder result = new StringBuilder(sql.length() + parameters.size() * LITERAL_SIZE_ESTIMATE);
        int paramIndex = 1;
        while (scanner.hasMoreText()) {
            result.append(scanner.nextSegment());
            if (scanner.foundParameterMarker()) {
                if (!parameters.containsKey(paramIndex)) {
                    throw new SQLException("Parameter " + paramIndex + " not set");
                }
                result.append(toLiteral(parameters.get(paramIndex)));
                paramIndex++;
            }
        }
        return result.toString();
    }

    /**
     * Counts the number of parameter placeholders in a SQL string,
     * ignoring question marks inside comments, single-quoted string literals,
     * and double-quoted identifiers.
     */
    static int countPlaceholders(String sql) {
        SqlTextScanner scanner = new SqlTextScanner(sql);
        int count = 0;
        while (scanner.hasMoreText()) {
            scanner.nextSegment();
            if (scanner.foundParameterMarker()) {
                count++;
            }
        }
        return count;
    }

    private static String toLiteral(Object value) throws SQLException {
        if (value == null) {
            return "NULL";
        }
        String typed = toTypedLiteral(value);
        if (typed != null) {
            return typed;
        }
        return "'" + value.toString().replace("'", "''") + "'";
    }

    private static String toTypedLiteral(Object value) throws SQLException {
        if (value instanceof JdbcArrayParameter array) {
            return array.render(SqlParameterSubstitutor::toLiteral);
        }
        if (value instanceof byte[] bytes) {
            return "X'" + HexFormat.of().formatHex(bytes) + "'";
        }
        if (value instanceof UUID uuid) {
            return "UUID '" + uuid + "'";
        }
        if (value instanceof Boolean b) {
            return b ? "TRUE" : "FALSE";
        }
        if (value instanceof Number number) {
            return toNumericLiteral(number);
        }
        if (value instanceof String s) {
            return "'" + s.replace("'", "''") + "'";
        }
        return toTemporalLiteral(value);
    }

    private static String toNumericLiteral(Number value) throws SQLException {
        Class<?> type = value.getClass();
        if (type == BigDecimal.class) {
            return exactDecimalLiteral((BigDecimal) value);
        }
        if (type == BigInteger.class) {
            BigInteger integer = (BigInteger) value;
            // The canonical parser's integer alternative is signed BIGINT.
            return integer.bitLength() <= Long.SIZE - 1
                    ? integer.toString() : exactDecimalLiteral(new BigDecimal(integer));
        }
        if (type == Byte.class || type == Short.class || type == Integer.class || type == Long.class) {
            return value.toString();
        }
        if (type == Float.class || type == Double.class) {
            if (!Double.isFinite(value.doubleValue())) {
                throw new SQLException("Non-finite numeric parameters have no SQL numeric literal", "22003");
            }
            return value.toString();
        }
        // Number (including BigDecimal/BigInteger) can be subclassed. Its virtual
        // rendering methods must never be allowed to produce executable SQL.
        throw new SQLException("Unsupported numeric parameter type: " + type.getName(), "07006");
    }

    private static String exactDecimalLiteral(BigDecimal value) throws SQLException {
        try {
            return SqlNumericLiterals.decimal(value);
        } catch (IllegalArgumentException invalid) {
            throw new SQLException("Decimal parameter exceeds DECIMAL(38) precision or scale", "22003", invalid);
        }
    }

    private static String toTemporalLiteral(Object value) throws SQLException {
        try {
            if (value instanceof LocalDate date) {
                return "DATE '" + date + "'";
            }
            if (value instanceof LocalDateTime timestamp) {
                return localTimestampLiteral(timestamp);
            }
            if (value instanceof Date d) {
                return "DATE '" + Date.valueOf(d.toLocalDate()) + "'";
            }
            if (value instanceof Timestamp ts) {
                return localTimestampLiteral(ts.toLocalDateTime());
            }
            if (value instanceof Time t) {
                return "TIME '" + TIME_FORMAT.format(t.toLocalTime()) + "'";
            }
            if (value instanceof LocalTime time) {
                return localTimeLiteral(time);
            }
            if (value instanceof OffsetDateTime zoned) {
                return instantLiteral(zoned.toInstant());
            }
            if (value instanceof ZonedDateTime zoned) {
                return instantLiteral(zoned.toInstant());
            }
            if (value instanceof Instant instant) {
                return instantLiteral(instant);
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

    private static String instantLiteral(Instant instant) throws SQLException {
        if (instant.getNano() % NANOS_PER_MICROSECOND != 0) {
            throw new SQLException("TIMESTAMP WITH TIME ZONE exceeds microsecond parameter precision", "22003");
        }
        return "TIMESTAMP WITH TIME ZONE '" + INSTANT_FORMAT.format(instant.atOffset(ZoneOffset.UTC)) + "'";
    }

    private static String localTimestampLiteral(LocalDateTime timestamp) {
        // Rendered from the value's own fields, never from a caller-overridden toString(), and kept at the
        // precision the value actually carries: TIMESTAMP defaults to 6 and TIMESTAMP_NS is the 9-digit spelling.
        return "TIMESTAMP '" + Timestamp.valueOf(timestamp) + "'";
    }

    private static String localTimeLiteral(LocalTime time) throws SQLException {
        if (time.getNano() % NANOS_PER_MICROSECOND != 0) {
            throw new SQLException("TIME exceeds microsecond parameter precision", "22003");
        }
        return "TIME '" + TIME_FORMAT.format(time) + "'";
    }

    /**
     * Walks a SQL string segment by segment, where each segment ends at an
     * unquoted parameter marker ({@code ?}) or at the end of the text.
     * Comments are copied into segments verbatim; quote state is tracked so
     * markers inside literals and identifiers are ignored.
     */
    private static final class SqlTextScanner {

        private final String sql;
        private int index;
        private boolean inSingleQuote;
        private boolean inDoubleQuote;
        private boolean markerFound;

        SqlTextScanner(String sql) {
            this.sql = sql;
        }

        boolean hasMoreText() {
            return index < sql.length();
        }

        boolean foundParameterMarker() {
            return markerFound;
        }

        /** Reads text up to (and consuming) the next unquoted '?' marker. */
        String nextSegment() {
            StringBuilder segment = new StringBuilder();
            markerFound = false;
            while (index < sql.length()) {
                if (appendCommentIfPresent(segment)) {
                    continue;
                }
                char c = sql.charAt(index);
                if (c == '\'' && !inDoubleQuote) {
                    appendSingleQuoteToken(segment);
                } else if (c == '"' && !inSingleQuote) {
                    inDoubleQuote = !inDoubleQuote;
                    segment.append(c);
                    index++;
                } else if (isParameterMarker(c)) {
                    index++;
                    markerFound = true;
                    return segment.toString();
                } else {
                    segment.append(c);
                    index++;
                }
            }
            return segment.toString();
        }

        private boolean isParameterMarker(char c) {
            return c == '?' && !inSingleQuote && !inDoubleQuote;
        }

        private boolean appendCommentIfPresent(StringBuilder segment) {
            boolean outsideQuotes = !inSingleQuote && !inDoubleQuote;
            char c = sql.charAt(index);
            if (outsideQuotes && c == '-' && nextCharIs('-')) {
                appendLineComment(segment);
                return true;
            }
            if (outsideQuotes && c == '/' && nextCharIs('*')) {
                appendBlockComment(segment);
                return true;
            }
            return false;
        }

        private boolean nextCharIs(char expected) {
            return index + 1 < sql.length() && sql.charAt(index + 1) == expected;
        }

        /** Appends a single-quote char, treating '' inside a literal as an escape. */
        private void appendSingleQuoteToken(StringBuilder segment) {
            if (inSingleQuote && nextCharIs('\'')) {
                segment.append("''");
                index += 2;
                return;
            }
            inSingleQuote = !inSingleQuote;
            segment.append('\'');
            index++;
        }

        private void appendLineComment(StringBuilder segment) {
            int newline = sql.indexOf('\n', index);
            if (newline < 0) {
                segment.append(sql, index, sql.length());
                index = sql.length();
                return;
            }
            segment.append(sql, index, newline + 1);
            index = newline + 1;
        }

        private void appendBlockComment(StringBuilder segment) {
            int end = sql.indexOf("*/", index + 2);
            if (end < 0) {
                segment.append(sql, index, sql.length());
                index = sql.length();
                return;
            }
            segment.append(sql, index, end + 2);
            index = end + 2;
        }
    }
}
