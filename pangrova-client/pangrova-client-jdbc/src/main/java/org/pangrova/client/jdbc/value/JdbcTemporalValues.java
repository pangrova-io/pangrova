package org.pangrova.client.jdbc.value;

import java.sql.Date;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.util.Calendar;

/** Exact java.time values and explicitly requested JDBC legacy calendar conversions. */
public final class JdbcTemporalValues {
    private static final String INVALID_VALUE = "22018";
    private static final String INVALID_DATETIME = "22008";
    private static final int NANOS_PER_MILLISECOND = 1_000_000;
    private static final LocalDate TIME_EPOCH = LocalDate.ofEpochDay(0);

    private JdbcTemporalValues() {}

    static <T> T exact(Object value, Class<T> type) throws SQLException {
        if (value == null) return null;
        if (!type.isInstance(value)) {
            throw new SQLException("Cannot convert result cell to " + type.getSimpleName(), INVALID_VALUE);
        }
        return type.cast(value);
    }

    static Instant instant(Object value) throws SQLException {
        OffsetDateTime timestamp = exact(value, OffsetDateTime.class);
        return timestamp == null ? null : timestamp.toInstant();
    }

    /** Converts a date using the requested JDBC calendar or the default zone. */
    public static Date date(Object value) throws SQLException {
        return dateAtZone(value, ZoneId.systemDefault());
    }

    /** Converts a date using the requested JDBC calendar or the default zone. */
    public static Date date(Object value, Calendar calendar) throws SQLException {
        return dateAtZone(value, requireZone(calendar));
    }

    private static Date dateAtZone(Object value, ZoneId zone) throws SQLException {
        LocalDate local = exact(value, LocalDate.class);
        if (local == null) return null;
        try {
            return new Date(resolve(local.atStartOfDay(), zone).toEpochMilli());
        } catch (DateTimeException | ArithmeticException failure) {
            throw datetime(failure);
        }
    }

    /** Converts a time using the requested JDBC calendar or the default zone. */
    public static Time time(Object value) throws SQLException {
        return timeAtZone(value, ZoneId.systemDefault());
    }

    /** Converts a time using the requested JDBC calendar or the default zone. */
    public static Time time(Object value, Calendar calendar) throws SQLException {
        return timeAtZone(value, requireZone(calendar));
    }

    private static Time timeAtZone(Object value, ZoneId zone) throws SQLException {
        LocalTime local = exact(value, LocalTime.class);
        if (local == null) return null;
        if (local.getNano() % NANOS_PER_MILLISECOND != 0) {
            throw new SQLException("TIME has sub-millisecond precision; use getObject(LocalTime.class)",
                    INVALID_DATETIME);
        }
        try {
            return new Time(resolve(TIME_EPOCH.atTime(local), zone).toEpochMilli());
        } catch (DateTimeException | ArithmeticException failure) {
            throw datetime(failure);
        }
    }

    /** Converts a timestamp using the requested JDBC calendar or the default zone. */
    public static Timestamp timestamp(Object value) throws SQLException {
        return timestampAtZone(value, null);
    }

    /** Converts a timestamp using the requested JDBC calendar or the default zone. */
    public static Timestamp timestamp(Object value, Calendar calendar) throws SQLException {
        return timestampAtZone(value, requireZone(calendar));
    }

    private static Timestamp timestampAtZone(Object value, ZoneId explicit) throws SQLException {
        if (value == null) return null;
        try {
            if (value instanceof OffsetDateTime aware) return Timestamp.from(aware.toInstant());
            LocalDateTime local = exact(value, LocalDateTime.class);
            // Only a requested legacy conversion needs a zone for a wall-clock timestamp.
            ZoneId zone = explicit == null ? ZoneId.systemDefault() : explicit;
            return Timestamp.from(resolve(local, zone));
        } catch (DateTimeException | ArithmeticException | IllegalArgumentException failure) {
            throw datetime(failure);
        }
    }

    private static ZoneId requireZone(Calendar calendar) throws SQLException {
        if (calendar == null) throw new SQLException("Calendar is required", "HY009");
        try {
            return calendar.getTimeZone().toZoneId();
        } catch (DateTimeException failure) {
            throw datetime(failure);
        }
    }

    private static Instant resolve(LocalDateTime local, ZoneId zone) throws SQLException {
        var offsets = zone.getRules().getValidOffsets(local);
        if (offsets.size() != 1) {
            throw new SQLException("Local date/time is ambiguous or nonexistent in the selected zone; "
                    + "request its exact java.time value", INVALID_DATETIME);
        }
        return local.toInstant(offsets.get(0));
    }

    private static SQLException datetime(Throwable cause) {
        return new SQLException("Temporal result cannot be represented exactly in the requested JDBC type",
                INVALID_DATETIME, cause);
    }
}
