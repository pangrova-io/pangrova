package org.pangrova.connector.iceberg;

import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.pangrova.common.text.SqlNumericLiterals;
import org.pangrova.connector.api.enums.MaterializationSourceFailureReason;
import org.pangrova.connector.api.exception.MaterializationSourceException;
import org.pangrova.connector.api.materialization.SourceRef;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.Locale;

/** Renders exact official Iceberg identity partition values in the retained refresh SQL contract. */
final class IcebergMaterializationPartitionLiterals {
    private static final DateTimeFormatter SQL_TIME = DateTimeFormatter.ofPattern("HH:mm:ss.SSSSSS", Locale.ROOT);
    private static final DateTimeFormatter SQL_TIMESTAMP_MICROS =
            DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSS", Locale.ROOT);
    private static final DateTimeFormatter SQL_TIMESTAMP_NANOS =
            DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSSSSS", Locale.ROOT);

    private IcebergMaterializationPartitionLiterals() {}

    static String render(
            Types.NestedField field, Object value, SourceRef source) {
        if (value == null) {
            return null;
        }
        return switch (field.type().typeId()) {
            case INTEGER -> ((Number) value).longValue() + "";
            case LONG -> ((Number) value).longValue() + "";
            case DATE -> "DATE '" + LocalDate.ofEpochDay(((Number) value).longValue()) + "'";
            case TIME -> timePartitionLiteral(((Number) value).longValue());
            case TIMESTAMP -> timestampPartitionLiteral(field, ((Number) value).longValue(), source);
            case TIMESTAMP_NANO -> timestampNanoPartitionLiteral(field, ((Number) value).longValue(), source);
            case STRING -> "'" + value.toString().replace("'", "''") + "'";
            case BOOLEAN -> ((Boolean) value) ? "TRUE" : "FALSE";
            case DECIMAL -> decimalPartitionLiteral((BigDecimal) value, source);
            default -> throw unsupportedPartitionLiteral(field, source);
        };
    }

    /** Iceberg identity TIME values use microseconds from midnight, not milliseconds or instants. */
    private static String timePartitionLiteral(long micros) {
        return "TIME '" + LocalTime.ofNanoOfDay(Math.multiplyExact(micros, 1_000L)).format(SQL_TIME) + "'";
    }

    /** Identity timestamps preserve the SDK's exact local timeline and its declared physical precision. */
    private static String timestampPartitionLiteral(Types.NestedField field, long micros, SourceRef source) {
        if (((Types.TimestampType) field.type()).shouldAdjustToUTC()) {
            throw unsupportedPartitionLiteral(field, source);
        }
        return "TIMESTAMP '" + DateTimeUtil.timestampFromMicros(micros).format(SQL_TIMESTAMP_MICROS) + "'";
    }

    private static String timestampNanoPartitionLiteral(Types.NestedField field, long nanos, SourceRef source) {
        if (((Types.TimestampNanoType) field.type()).shouldAdjustToUTC()) {
            throw unsupportedPartitionLiteral(field, source);
        }
        return "TIMESTAMP '" + DateTimeUtil.timestampFromNanos(nanos).format(SQL_TIMESTAMP_NANOS) + "'";
    }

    private static MaterializationSourceException unsupportedPartitionLiteral(Types.NestedField field,
            SourceRef source) {
        return new MaterializationSourceException(MaterializationSourceFailureReason.CHANGESET_UNSUPPORTED,
                "Iceberg partition type " + field.type() + " of " + source.canonicalName()
                        + " cannot be expressed as a SQL literal");
    }

    private static String decimalPartitionLiteral(BigDecimal value, SourceRef source) {
        try {
            String exact = SqlNumericLiterals.decimal(value);
            if (value.scale() == 0) {
                try {
                    // Preserve the existing plan text for integral values already representable as BIGINT.
                    value.longValueExact();
                    return value.toPlainString();
                } catch (ArithmeticException outsideBigint) {
                    return exact;
                }
            }
            return exact;
        } catch (IllegalArgumentException invalid) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.CHANGESET_UNSUPPORTED,
                    "Iceberg decimal partition of " + source.canonicalName()
                            + " cannot be expressed as a supported exact SQL literal", invalid);
        }
    }
}
