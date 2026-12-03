package org.pangrova.transport.client;

import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.pangrova.transport.client.exception.TransportException;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;

/** Exact Arrow temporal normalization, preserving wall-clock vs instant semantics. */
final class ArrowTemporalValues {
    private static final long SECONDS_PER_DAY = 86_400;
    private static final long MILLISECONDS_PER_DAY = 86_400_000;
    private static final long NANOS_PER_SECOND = 1_000_000_000L;
    private static final long NANOS_PER_MILLISECOND = 1_000_000L;
    private static final LocalDate EPOCH_DATE = LocalDate.ofEpochDay(0);

    private ArrowTemporalValues() {}

    static boolean supports(ArrowType type) {
        return type instanceof ArrowType.Date || type instanceof ArrowType.Time || type instanceof ArrowType.Timestamp;
    }

    static boolean hasTimezone(ArrowType.Timestamp timestamp) {
        return timestamp.getTimezone() != null && !timestamp.getTimezone().isEmpty();
    }

    static int fractionalDigits(TimeUnit unit) {
        return switch (unit) {
            case SECOND -> 0;
            case MILLISECOND -> 3;
            case MICROSECOND -> 6;
            case NANOSECOND -> 9;
        };
    }

    static Object normalize(Object value, ArrowType type) {
        try {
            if (type instanceof ArrowType.Date date) return date(value, date.getUnit());
            if (type instanceof ArrowType.Time time) return time(value, time.getUnit());
            if (type instanceof ArrowType.Timestamp timestamp) return timestamp(value, timestamp);
            throw invalid(null);
        } catch (DateTimeException | ArithmeticException malformed) {
            throw invalid(malformed);
        }
    }

    private static LocalDate date(Object value, DateUnit unit) {
        if (value instanceof LocalDate local) return local;
        if (unit == DateUnit.DAY) return LocalDate.ofEpochDay(integer(value));
        if (value instanceof LocalDateTime local) {
            // Arrow Java's DateMilliVector materializes the midnight wall-clock value.
            if (!local.toLocalTime().equals(LocalTime.MIDNIGHT)) throw invalid(null);
            return local.toLocalDate();
        }
        long millis = integer(value);
        if (Math.floorMod(millis, MILLISECONDS_PER_DAY) != 0) throw invalid(null);
        return LocalDate.ofEpochDay(Math.floorDiv(millis, MILLISECONDS_PER_DAY));
    }

    private static LocalTime time(Object value, TimeUnit unit) {
        if (value instanceof LocalTime local) return local;
        if (unit == TimeUnit.MILLISECOND && value instanceof LocalDateTime local) {
            // Arrow Java's TimeMilliVector represents the time on the local epoch date.
            if (!local.toLocalDate().equals(EPOCH_DATE)) throw invalid(null);
            return local.toLocalTime();
        }
        return LocalTime.ofNanoOfDay(Math.multiplyExact(integer(value), nanosPerUnit(unit)));
    }

    private static Object timestamp(Object value, ArrowType.Timestamp type) {
        if (!hasTimezone(type) && value instanceof LocalDateTime local) return local;
        SecondsNanos parts = parts(integer(value), type.getUnit());
        if (hasTimezone(type)) {
            return Instant.ofEpochSecond(parts.seconds(), parts.nanos())
                    .atZone(ZoneId.of(type.getTimezone())).toOffsetDateTime();
        }
        // The timezone-less count uses the local calendar epoch, not a UTC instant.
        long day = Math.floorDiv(parts.seconds(), SECONDS_PER_DAY);
        long secondOfDay = Math.floorMod(parts.seconds(), SECONDS_PER_DAY);
        return LocalDateTime.of(LocalDate.ofEpochDay(day),
                LocalTime.ofSecondOfDay(secondOfDay).withNano(parts.nanos()));
    }

    private static SecondsNanos parts(long count, TimeUnit unit) {
        long unitsPerSecond = NANOS_PER_SECOND / nanosPerUnit(unit);
        long seconds = Math.floorDiv(count, unitsPerSecond);
        long nanos = Math.floorMod(count, unitsPerSecond) * nanosPerUnit(unit);
        return new SecondsNanos(seconds, Math.toIntExact(nanos));
    }

    private static long nanosPerUnit(TimeUnit unit) {
        return switch (unit) {
            case SECOND -> NANOS_PER_SECOND;
            case MILLISECOND -> NANOS_PER_MILLISECOND;
            case MICROSECOND -> 1_000L;
            case NANOSECOND -> 1L;
        };
    }

    private static long integer(Object value) {
        if (value instanceof Integer number) return number.longValue();
        if (value instanceof Long number) return number;
        throw invalid(null);
    }

    private static TransportException invalid(Throwable cause) {
        return new TransportException("DECODE_FAILED", "Invalid Arrow temporal value for its declared type", cause);
    }

    private record SecondsNanos(long seconds, int nanos) {}
}
