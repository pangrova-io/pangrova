package org.pangrova.parser.api.ast;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.time.temporal.ChronoField;
import java.util.Locale;
import java.util.Objects;

/**
 * Type-safe representation of SQL literal values.
 * Replaces raw Object in Literal record to enforce compile-time type safety.
 */
public sealed interface LiteralValue {

    record IntegerValue(long value) implements LiteralValue {}

    record DecimalValue(BigDecimal value) implements LiteralValue {
        public DecimalValue {
            Objects.requireNonNull(value, "decimal literal value must not be null");
        }
    }

    record StringValue(String value) implements LiteralValue {
        public StringValue {
            Objects.requireNonNull(value, "string literal value must not be null");
        }
    }

    record BooleanValue(boolean value) implements LiteralValue {}

    record UuidValue(java.util.UUID value) implements LiteralValue {
        public UuidValue {
            Objects.requireNonNull(value, "UUID literal value must not be null");
        }
    }

    record NullValue() implements LiteralValue {}

    /** A SQL DATE is a calendar day in canonical zero-padded spelling; the AST is where it stops being text. */
    record DateValue(String value) implements LiteralValue {
        private static final DateTimeFormatter FORMAT = DateTimeFormatter.ofPattern("uuuu-MM-dd")
                .withResolverStyle(ResolverStyle.STRICT);

        public DateValue {
            Objects.requireNonNull(value, "date literal value must not be null");
            try {
                LocalDate.parse(value, FORMAT);
            } catch (DateTimeParseException invalid) {
                throw new IllegalArgumentException("Invalid DATE literal '" + value + "'; expected 'YYYY-MM-DD'",
                        invalid);
            }
        }

        /** The calendar day as written. */
        public LocalDate parsedValue() {
            return LocalDate.parse(value, FORMAT);
        }
    }

    /** SQL TIME has a canonical precision of at most six fractional digits. */
    record TimeValue(String value) implements LiteralValue {
        private static final int MAX_PRECISION = 6;
        private static final DateTimeFormatter FORMAT = new DateTimeFormatterBuilder()
                .appendPattern("HH:mm:ss").appendFraction(ChronoField.NANO_OF_SECOND, 0, MAX_PRECISION, true)
                .toFormatter(Locale.ROOT).withResolverStyle(ResolverStyle.STRICT);

        public TimeValue {
            Objects.requireNonNull(value, "time literal value must not be null");
            if (value.endsWith(".")) throw new IllegalArgumentException("Invalid TIME literal");
            try {
                LocalTime.parse(value, FORMAT);
            } catch (DateTimeParseException invalid) {
                throw new IllegalArgumentException("Invalid TIME literal or fractional precision exceeds six", invalid);
            }
        }

        public LocalTime parsedValue() {
            return LocalTime.parse(value, FORMAT);
        }

        public int precision() {
            int point = value.indexOf('.');
            return point < 0 ? 0 : value.length() - point - 1;
        }
    }

    /**
     * A SQL TIMESTAMP is a wall-clock value carrying at most nine fractional digits: precision 6 is the
     * ordinary timestamp and precision 9 is the {@code TIMESTAMP_NS} spelling.
     */
    record TimestampValue(String value) implements LiteralValue {
        private static final int MAX_PRECISION = 9;
        private static final DateTimeFormatter FORMAT = new DateTimeFormatterBuilder()
                .appendPattern("uuuu-MM-dd HH:mm:ss").appendFraction(ChronoField.NANO_OF_SECOND, 0, MAX_PRECISION, true)
                .toFormatter(Locale.ROOT).withResolverStyle(ResolverStyle.STRICT);

        public TimestampValue {
            Objects.requireNonNull(value, "timestamp literal value must not be null");
            try {
                LocalDateTime.parse(withSpaceSeparator(value), FORMAT);
            } catch (DateTimeParseException invalid) {
                throw new IllegalArgumentException("Invalid TIMESTAMP literal '" + value
                        + "'; expected 'YYYY-MM-DD HH:MM:SS[.fffffffff]' with at most nine fractional digits",
                        invalid);
            }
        }

        /** The wall-clock value as written. */
        public LocalDateTime parsedValue() {
            return LocalDateTime.parse(withSpaceSeparator(value), FORMAT);
        }

        /** Fractional digits as written; the plan uses it as the declared timestamp precision. */
        public int precision() {
            return fractionalDigits(value);
        }
    }

    record IntervalValue(String expression, String fromUnit, String toUnit) implements LiteralValue {
        public IntervalValue {
            Objects.requireNonNull(expression, "interval expression must not be null");
            Objects.requireNonNull(fromUnit, "interval from-unit must not be null");
        }

        /** Single-unit interval (e.g., INTERVAL '1' DAY). */
        public IntervalValue(String expression, String unit) {
            this(expression, unit, null);
        }

        /** Returns true if this is a range interval (e.g., YEAR TO MONTH). */
        public boolean isRange() {
            return toUnit != null;
        }
    }

    record BinaryHexValue(String hexDigits) implements LiteralValue {
        public BinaryHexValue {
            Objects.requireNonNull(hexDigits, "hex literal value must not be null");
            if ((hexDigits.length() & 1) != 0 || !hexDigits.chars().allMatch(java.util.HexFormat::isHexDigit)) {
                throw new IllegalArgumentException("Binary literal requires pairs of ASCII hexadecimal digits");
            }
        }

        /** Returns a fresh array containing the literal's bytes. */
        public byte[] bytes() {
            return java.util.HexFormat.of().parseHex(hexDigits);
        }
    }

    /**
     * A zoned timestamp carries its own offset, so its instant is independent of any session time
     * zone. Storage is microsecond, therefore at most six fractional digits are admitted.
     */
    record TimestampWithTimeZoneValue(String value) implements LiteralValue {
        private static final int MAX_PRECISION = 6;
        private static final DateTimeFormatter FORMAT = new DateTimeFormatterBuilder()
                .appendPattern("uuuu-MM-dd HH:mm:ss").appendFraction(ChronoField.NANO_OF_SECOND, 0, MAX_PRECISION, true)
                .appendOffset("+HH:MM", "Z")
                .toFormatter(Locale.ROOT).withResolverStyle(ResolverStyle.STRICT);

        public TimestampWithTimeZoneValue {
            Objects.requireNonNull(value, "timestamp with time zone value must not be null");
            try {
                OffsetDateTime.parse(withSpaceSeparator(value), FORMAT);
            } catch (DateTimeParseException invalid) {
                throw new IllegalArgumentException("Invalid TIMESTAMP WITH TIME ZONE literal '" + value
                        + "'; expected 'YYYY-MM-DD HH:MM:SS[.ffffff]+HH:MM' with at most six fractional digits",
                        invalid);
            }
        }

        /** The instant as written, with its own offset. */
        public OffsetDateTime parsedValue() {
            return OffsetDateTime.parse(withSpaceSeparator(value), FORMAT);
        }

        /** Fractional digits as written; the plan uses it as the declared timestamp precision. */
        public int precision() {
            return fractionalDigits(value);
        }
    }

    /** ISO-8601 tooling emits the {@code T} separator; the canonical SQL spelling uses a space. */
    private static String withSpaceSeparator(String value) {
        final int separatorIndex = 10;
        return value.length() > separatorIndex && value.charAt(separatorIndex) == 'T'
                ? value.substring(0, separatorIndex) + " " + value.substring(separatorIndex + 1)
                : value;
    }

    /** The fractional digits a temporal literal actually writes, which is the precision it declares. */
    private static int fractionalDigits(String value) {
        int point = value.indexOf('.');
        if (point < 0) {
            return 0;
        }
        int end = point + 1;
        while (end < value.length() && Character.isDigit(value.charAt(end))) {
            end++;
        }
        return end - point - 1;
    }
}
