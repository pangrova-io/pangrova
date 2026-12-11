package org.pangrova.batch.arrow;

import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.FixedSizeBinaryVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeMilliVector;
import org.apache.arrow.vector.TimeNanoVector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.UuidVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.extension.UuidType;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.util.UuidUtility;
import org.pangrova.common.api.annotation.Internal;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Objects;
import java.util.UUID;

/**
 * Writes exact scalar values to an already owned Arrow vector. Does not create an allocator
 * or retain input records. Callers own the schema, vector, allocation and batch boundaries.
 */
@Internal
public final class ArrowScalarWriter {
    private static final long NANOS_PER_SECOND = 1_000_000_000L;
    private static final long NANOS_PER_MICROSECOND = 1_000L;
    private static final long NANOS_PER_MILLISECOND = 1_000_000L;

    private ArrowScalarWriter() {}

    @FunctionalInterface
    public interface Writer {
        void write(int row, Object value);
    }

    /** Binds the declared physical column once; unsupported kinds are not written as null. */
    public static Writer forVector(FieldVector vector) {
        Objects.requireNonNull(vector, "owned Arrow vector");
        var nonNull = scalarWriter(vector);
        boolean nullable = vector.getField().isNullable();
        return (row, value) -> {
            if (value != null) {
                nonNull.write(row, value);
            } else if (nullable) {
                vector.setNull(row);
            } else {
                throw new IllegalArgumentException("Required Arrow column cannot be null: " + vector.getName());
            }
        };
    }

    private static Writer scalarWriter(FieldVector vector) {
        if (vector instanceof TinyIntVector v) return (row, value) -> v.setSafe(row, (Byte) value);
        if (vector instanceof SmallIntVector v) return (row, value) -> v.setSafe(row, (Short) value);
        if (vector instanceof IntVector v) return (row, value) -> v.setSafe(row, (Integer) value);
        if (vector instanceof BigIntVector v) return (row, value) -> v.setSafe(row, (Long) value);
        if (vector instanceof Float4Vector v) return (row, value) -> v.setSafe(row, (Float) value);
        if (vector instanceof Float8Vector v) return (row, value) -> v.setSafe(row, (Double) value);
        if (vector instanceof BitVector v) return (row, value) -> v.setSafe(row, (Boolean) value ? 1 : 0);
        if (vector instanceof TimeMilliVector v) return (row, value) -> v.setSafe(row, timeMillis((LocalTime) value));
        if (vector instanceof TimeMicroVector v) return (row, value) -> v.setSafe(row, timeMicros((LocalTime) value));
        if (vector instanceof TimeNanoVector v) {
            return (row, value) -> v.setSafe(row, ((LocalTime) value).toNanoOfDay());
        }
        if (vector instanceof DateDayVector v) {
            return (row, value) -> v.setSafe(row, Math.toIntExact(((LocalDate) value).toEpochDay()));
        }
        if (vector instanceof TimeStampVector v) {
            var type = (ArrowType.Timestamp) v.getField().getType();
            return (row, value) -> v.setSafe(row, timestampUnits(value, type));
        }
        if (vector instanceof DecimalVector v) return (row, value) -> v.setSafe(row, exactDecimal(v, value));
        return binaryWriter(vector);
    }

    private static Writer binaryWriter(FieldVector vector) {
        if (vector instanceof VarCharVector v) {
            return (row, value) -> v.setSafe(row, ((CharSequence) value).toString().getBytes(StandardCharsets.UTF_8));
        }
        if (vector instanceof VarBinaryVector v) return (row, value) -> v.setSafe(row, binary(value));
        if (vector instanceof UuidVector v) return (row, value) -> v.setSafe(row, (UUID) value);
        if (vector instanceof FixedSizeBinaryVector v) {
            boolean uuid = UuidType.EXTENSION_NAME.equals(v.getField().getMetadata().get("ARROW:extension:name"));
            if (uuid) {
                UuidType.INSTANCE.deserialize(v.getField().getType(),
                        v.getField().getMetadata().getOrDefault("ARROW:extension:metadata", ""));
            }
            return (row, value) -> {
                byte[] bytes = uuid ? UuidUtility.getBytesFromUUID((UUID) value) : binary(value);
                if (bytes.length != v.getByteWidth()) {
                    throw new IllegalArgumentException("Fixed-width Arrow value differs from its declared byte width");
                }
                v.setSafe(row, bytes);
            };
        }
        throw new IllegalArgumentException("Unsupported scalar Arrow vector: " + vector.getClass().getSimpleName());
    }

    private static byte[] binary(Object value) {
        if (value instanceof byte[] bytes) return bytes;
        var buffer = ((ByteBuffer) value).duplicate();
        byte[] bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        return bytes;
    }

    private static BigDecimal exactDecimal(DecimalVector vector, Object value) {
        var decimal = ((BigDecimal) value).setScale(vector.getScale(), RoundingMode.UNNECESSARY);
        if (decimal.precision() > vector.getPrecision()) {
            throw new IllegalArgumentException("Decimal exceeds declared Arrow precision");
        }
        return decimal;
    }

    private static int timeMillis(LocalTime time) {
        long nanos = time.toNanoOfDay();
        if (nanos % NANOS_PER_MILLISECOND != 0) {
            throw new IllegalArgumentException("TIME exceeds millisecond result precision");
        }
        return Math.toIntExact(nanos / NANOS_PER_MILLISECOND);
    }

    private static long timeMicros(LocalTime time) {
        long nanos = time.toNanoOfDay();
        if (nanos % NANOS_PER_MICROSECOND != 0) {
            throw new IllegalArgumentException("TIME exceeds microsecond result precision");
        }
        return nanos / NANOS_PER_MICROSECOND;
    }

    private static long timestampUnits(Object value, ArrowType.Timestamp type) {
        var time = timestampValue(value, type);
        long divisor = switch (type.getUnit()) {
            case SECOND -> NANOS_PER_SECOND;
            case MILLISECOND -> NANOS_PER_MILLISECOND;
            case MICROSECOND -> NANOS_PER_MICROSECOND;
            case NANOSECOND -> 1L;
        };
        if (time.getNano() % divisor != 0) {
            throw new IllegalArgumentException("Timestamp exceeds declared Arrow precision");
        }
        long seconds = time.toEpochSecond(ZoneOffset.UTC);
        long units = NANOS_PER_SECOND / divisor;
        long fractional = time.getNano() / divisor;
        if (seconds < 0 && fractional > 0) {
            // The floor-second product can underflow even when the final
            // signed timestamp (for example Long.MIN_VALUE nanos) fits.
            return Math.subtractExact(Math.multiplyExact(seconds + 1, units), units - fractional);
        }
        return Math.addExact(Math.multiplyExact(seconds, units), fractional);
    }

    private static LocalDateTime timestampValue(Object value, ArrowType.Timestamp type) {
        if (value instanceof OffsetDateTime offset) {
            if (type.getTimezone() == null) {
                throw new IllegalArgumentException("Offset timestamp requires a declared Arrow timezone");
            }
            return offset.withOffsetSameInstant(ZoneOffset.UTC).toLocalDateTime();
        }
        // The shared typed row contract represents zoned timestamps as UTC wall values.
        return (LocalDateTime) value;
    }
}
