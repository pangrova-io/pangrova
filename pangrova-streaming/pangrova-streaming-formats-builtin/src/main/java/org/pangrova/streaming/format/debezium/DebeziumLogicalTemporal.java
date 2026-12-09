package org.pangrova.streaming.format.debezium;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.connect.data.Date;
import org.apache.kafka.connect.data.Time;
import org.apache.kafka.connect.data.Timestamp;
import org.pangrova.streaming.api.exception.CdcRecordConversionException;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;

/** Decodes explicitly declared, zone-free source temporal units into the neutral Java values. */
final class DebeziumLogicalTemporal {

    private static final long MILLIS_PER_SECOND = 1_000L;
    private static final long MICROS_PER_SECOND = 1_000_000L;
    private static final long NANOS_PER_SECOND = 1_000_000_000L;

    private DebeziumLogicalTemporal() {}

    static Object decode(JsonNode value, String name) {
        return switch (name) {
            case Date.LOGICAL_NAME -> Date.toLogical(Date.SCHEMA, Math.toIntExact(integer(value)))
                .toInstant().atOffset(ZoneOffset.UTC).toLocalDate();
            case Time.LOGICAL_NAME -> Time.toLogical(Time.SCHEMA, Math.toIntExact(integer(value)))
                .toInstant().atOffset(ZoneOffset.UTC).toLocalTime();
            case Timestamp.LOGICAL_NAME -> Timestamp.toLogical(Timestamp.SCHEMA, integer(value))
                .toInstant().atOffset(ZoneOffset.UTC).toLocalDateTime();
            case "io.debezium.time.Date" -> LocalDate.ofEpochDay(integer(value));
            case "io.debezium.time.Time" -> timeOfDay(integer(value), MILLIS_PER_SECOND);
            case "io.debezium.time.MicroTime" -> timeOfDay(integer(value), MICROS_PER_SECOND);
            case "io.debezium.time.NanoTime" -> timeOfDay(integer(value), NANOS_PER_SECOND);
            case "io.debezium.time.Timestamp" -> timestamp(integer(value), MILLIS_PER_SECOND);
            case "io.debezium.time.MicroTimestamp" -> timestamp(integer(value), MICROS_PER_SECOND);
            case "io.debezium.time.NanoTimestamp" -> timestamp(integer(value), NANOS_PER_SECOND);
            default -> null;
        };
    }

    private static long integer(JsonNode value) {
        if (!value.isIntegralNumber() || !value.canConvertToLong()) {
            throw new CdcRecordConversionException("Temporal logical value has no integral epoch or time unit", null);
        }
        return value.longValue();
    }

    private static LocalTime timeOfDay(long value, long unitsPerSecond) {
        return LocalTime.ofNanoOfDay(Math.multiplyExact(value, NANOS_PER_SECOND / unitsPerSecond));
    }

    private static LocalDateTime timestamp(long value, long unitsPerSecond) {
        long seconds = Math.floorDiv(value, unitsPerSecond);
        long nanos = Math.floorMod(value, unitsPerSecond) * (NANOS_PER_SECOND / unitsPerSecond);
        return LocalDateTime.ofEpochSecond(seconds, Math.toIntExact(nanos), ZoneOffset.UTC);
    }
}
