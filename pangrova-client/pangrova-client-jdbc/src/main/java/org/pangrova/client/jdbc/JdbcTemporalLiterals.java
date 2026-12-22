/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.client.jdbc;

import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.Locale;

/**
 * The temporal SQL literals this driver writes, and the scale each one declares.
 *
 * <p>Two surfaces must agree on one text: substitution renders the literal that reaches the engine, and
 * parameter metadata reports the domain of that same literal. A caller that binds a {@code LocalDateTime} and
 * reads back a type the driver did not send would plan against a column the engine never receives, so both
 * surfaces ask this class. The width comes from the value's own digits rather than from a fixed format, because
 * this engine stores microseconds but also reads the nanosecond timestamp a caller is given by a connector, and
 * padding a nanosecond value into six digits would silently discard three of them.</p>
 *
 * <p>Fractional digits are always written out to the declared width rather than to the shortest form the Java
 * {@code toString()} would choose. A whole-second {@code LocalDateTime} rendered as {@code .0} declares a
 * different width than the microsecond column it lands in, which is exactly the disagreement this removes.</p>
 */
final class JdbcTemporalLiterals {

    /** Fractional digits this engine stores, and the width a temporal declaration defaults to. */
    static final int MICROSECOND_SCALE = 6;

    /** Fractional digits of the nanosecond timestamp domain this engine also reads. */
    static final int NANOSECOND_SCALE = 9;

    private static final int NANOS_PER_MICROSECOND = 1_000;

    private static final DateTimeFormatter TIME = clock(MICROSECOND_SCALE);
    private static final DateTimeFormatter TIMESTAMP_MICRO = timestamp(MICROSECOND_SCALE);
    private static final DateTimeFormatter TIMESTAMP_NANO = timestamp(NANOSECOND_SCALE);
    private static final DateTimeFormatter TIMESTAMP_TZ = zoned(MICROSECOND_SCALE);

    private JdbcTemporalLiterals() {
    }

    /** The scale the engine is told for a bound time of day, which is the width its literal is written at. */
    static int declaredScale(LocalTime value) throws SQLException {
        requireMicrosecondPrecision(value.getNano(), "TIME");
        return MICROSECOND_SCALE;
    }

    /**
     * The scale the engine is told for a bound local timestamp. Six digits suffice when the value has none
     * below the microsecond, which is the three low-order nanosecond digits; a value that carries them is the
     * nanosecond domain, and trimming it to six would silently drop three digits the caller holds.
     */
    static int declaredScale(LocalDateTime value) {
        return value.getNano() % NANOS_PER_MICROSECOND == 0 ? MICROSECOND_SCALE : NANOSECOND_SCALE;
    }

    /** The scale the engine is told for a bound instant, which never carries nanoseconds. */
    static int declaredScale(Instant value) throws SQLException {
        requireMicrosecondPrecision(value.getNano(), "TIMESTAMP WITH TIME ZONE");
        return MICROSECOND_SCALE;
    }

    static String time(LocalTime value) throws SQLException {
        declaredScale(value);
        return "TIME '" + TIME.format(value) + "'";
    }

    static String timestamp(LocalDateTime value) {
        DateTimeFormatter format = declaredScale(value) == NANOSECOND_SCALE ? TIMESTAMP_NANO : TIMESTAMP_MICRO;
        return "TIMESTAMP '" + format.format(value) + "'";
    }

    static String timestampTz(Instant value) throws SQLException {
        declaredScale(value);
        return "TIMESTAMP WITH TIME ZONE '" + TIMESTAMP_TZ.format(value.atOffset(ZoneOffset.UTC)) + "'";
    }

    static String timestampTz(OffsetDateTime value) throws SQLException {
        return timestampTz(value.toInstant());
    }

    private static void requireMicrosecondPrecision(int nanoOfSecond, String subject) throws SQLException {
        if (nanoOfSecond % NANOS_PER_MICROSECOND != 0) {
            throw new SQLException(subject + " exceeds microsecond parameter precision", "22003");
        }
    }

    private static DateTimeFormatter clock(int scale) {
        return fraction("HH:mm:ss", scale).toFormatter(Locale.ROOT);
    }

    private static DateTimeFormatter timestamp(int scale) {
        return fraction("yyyy-MM-dd HH:mm:ss", scale).toFormatter(Locale.ROOT);
    }

    private static DateTimeFormatter zoned(int scale) {
        return fraction("yyyy-MM-dd HH:mm:ss", scale).appendOffset("+HH:MM", "+00:00")
                .toFormatter(Locale.ROOT);
    }

    /** A fixed-width fraction, so the digits sent are the digits declared. */
    private static DateTimeFormatterBuilder fraction(String pattern, int scale) {
        return new DateTimeFormatterBuilder().appendPattern(pattern)
                .appendFraction(ChronoField.NANO_OF_SECOND, scale, scale, true);
    }
}
