package org.pangrova.connector.paimon;

import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.Domain;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.RowType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Converts SPI Constraint domains into Paimon Predicates for partition/bucket pruning.
 */
final class PaimonFilterBuilder {

    private static final Logger LOG = LoggerFactory.getLogger(PaimonFilterBuilder.class);
    private static final int NANOS_PER_MILLISECOND = 1_000_000;
    private static final float NEGATIVE_FLOAT_ZERO = -0.0f;
    private static final double NEGATIVE_DOUBLE_ZERO = -0.0d;

    private PaimonFilterBuilder() {}

    /**
     * Builds a Paimon Predicate from SPI constraint domains.
     * Returns null if no applicable predicates can be derived.
     */
    static Predicate build(RowType rowType, Constraint constraint) {
        List<Predicate> predicates = collectPredicates(rowType, constraint);
        if (predicates == null || predicates.isEmpty()) {
            return null;
        }
        return predicates.size() == 1
                ? predicates.get(0)
                : PredicateBuilder.and(predicates);
    }

    /**
     * Collects applicable predicates from constraint domains.
     * Returns null if constraint is empty or on error.
     */
    private static List<Predicate> collectPredicates(RowType rowType, Constraint constraint) {
        if (constraint == null || constraint == Constraint.EMPTY
                || constraint.getDomains().isEmpty()) {
            return null;
        }
        try {
            PredicateBuilder builder = new PredicateBuilder(rowType);
            List<Predicate> predicates = new ArrayList<>();
            for (var entry : constraint.getDomains().entrySet()) {
                addPredicateIfApplicable(builder, rowType, entry, predicates);
            }
            return predicates;
        } catch (Exception e) {
            LOG.warn("event=paimon_predicate_build_failed error={}", e.getMessage());
            return null;
        }
    }

    private static void addPredicateIfApplicable(
            PredicateBuilder builder, RowType rowType,
            Map.Entry<ColumnHandle, Domain> entry, List<Predicate> predicates) {
        String columnName = extractColumnName(entry.getKey());
        int fieldIndex = findFieldIndex(rowType, columnName);
        if (fieldIndex < 0) {
            return;
        }
        DataType fieldType = rowType.getFields().get(fieldIndex).type();
        Predicate pred = domainToPredicate(builder, fieldIndex, entry.getValue(), fieldType);
        if (pred != null) {
            predicates.add(pred);
        }
    }

    private static Predicate domainToPredicate(
            PredicateBuilder builder, int fieldIndex, Domain domain, DataType fieldType) {
        if (domain instanceof Domain.IsNull) {
            return builder.isNull(fieldIndex);
        }
        if (domain instanceof Domain.IsNotNull) {
            return builder.isNotNull(fieldIndex);
        }
        return convertBoundedDomain(builder, fieldIndex, domain, fieldType);
    }

    private static Predicate convertBoundedDomain(
            PredicateBuilder builder, int fieldIndex, Domain domain, DataType fieldType) {
        if (domain instanceof Domain.Range range) {
            return rangeToPredicate(builder, fieldIndex, range, fieldType);
        }
        if (domain instanceof Domain.RangeUnion union) {
            var predicates = union.ranges().stream()
                    .map(range -> rangeToPredicate(builder, fieldIndex, range, fieldType)).toList();
            return PredicateBuilder.or(predicates);
        }
        if (domain instanceof Domain.InList inList) {
            List<Object> coerced = new ArrayList<>();
            boolean addedZero = false;
            for (Object value : inList.values()) {
                if (isFloatingZero(value, fieldType)) {
                    if (!addedZero) {
                        coerced.add(signedZero(fieldType, true));
                        coerced.add(signedZero(fieldType, false));
                        addedZero = true;
                    }
                } else {
                    coerced.add(coerceToPaimonType(value, fieldType));
                }
            }
            return builder.in(fieldIndex, coerced);
        }
        return null;
    }

    private static Predicate rangeToPredicate(
            PredicateBuilder builder, int fieldIndex, Domain.Range range, DataType fieldType) {
        if (isEqualityRange(range)) {
            if (isFloatingZero(range.low(), fieldType)) {
                return PredicateBuilder.or(List.of(
                        builder.equal(fieldIndex, signedZero(fieldType, true)),
                        builder.equal(fieldIndex, signedZero(fieldType, false))));
            }
            return builder.equal(fieldIndex, coerceToPaimonType(range.low(), fieldType));
        }
        List<Predicate> parts = collectRangeBounds(builder, fieldIndex, range, fieldType);
        return combineParts(parts);
    }

    private static boolean isEqualityRange(Domain.Range range) {
        return range.low() != null && range.high() != null
                && range.low().equals(range.high())
                && range.lowInclusive() && range.highInclusive();
    }

    private static List<Predicate> collectRangeBounds(
            PredicateBuilder builder, int fieldIndex, Domain.Range range, DataType fieldType) {
        List<Predicate> parts = new ArrayList<>(2);
        if (range.low() != null) {
            Object low = isFloatingZero(range.low(), fieldType)
                    ? signedZero(fieldType, range.lowInclusive()) : coerceToPaimonType(range.low(), fieldType);
            parts.add(range.lowInclusive()
                    ? builder.greaterOrEqual(fieldIndex, low)
                    : builder.greaterThan(fieldIndex, low));
        }
        if (range.high() != null) {
            Object high = isFloatingZero(range.high(), fieldType)
                    ? signedZero(fieldType, !range.highInclusive()) : coerceToPaimonType(range.high(), fieldType);
            parts.add(range.highInclusive()
                    ? builder.lessOrEqual(fieldIndex, high)
                    : builder.lessThan(fieldIndex, high));
        }
        return parts;
    }

    /** SDK predicates order negative zero below positive zero; SQL regards them as equal. */
    private static boolean isFloatingZero(Object value, DataType type) {
        // The SQL planner can supply boxed Double literals for REAL/FLOAT. Zero is represented
        // exactly in either floating type; leave all other cross-wrapper values unchanged.
        return switch (type.getTypeRoot()) {
            case FLOAT, DOUBLE -> value instanceof Float single && single == 0.0f
                    || value instanceof Double doubled && doubled == 0.0d;
            default -> false;
        };
    }

    /** Preserve the SDK's exact scalar type and both representations at a zero boundary. */
    private static Object signedZero(DataType type, boolean negative) {
        return switch (type.getTypeRoot()) {
            case FLOAT -> negative ? NEGATIVE_FLOAT_ZERO : 0.0f;
            case DOUBLE -> negative ? NEGATIVE_DOUBLE_ZERO : 0.0d;
            default -> throw new IllegalArgumentException("Signed zero requires a floating column");
        };
    }

    private static Object coerceToPaimonType(Object value, DataType fieldType) {
        if (value == null) {
            return null;
        }
        if (fieldType.getTypeRoot().getFamilies().contains(DataTypeFamily.CHARACTER_STRING)) {
            if (value instanceof BinaryString) {
                return value;
            }
            return BinaryString.fromString(value.toString());
        }
        if (fieldType instanceof DecimalType decimal && value instanceof BigDecimal bound) {
            BigDecimal exact = bound.setScale(decimal.getScale(), RoundingMode.UNNECESSARY);
            Decimal converted = Decimal.fromBigDecimal(exact, decimal.getPrecision(), decimal.getScale());
            if (converted == null) {
                throw new IllegalArgumentException("Decimal predicate bound exceeds the declared precision");
            }
            return converted;
        }
        if (value instanceof LocalDate || value instanceof LocalDateTime
                || value instanceof Instant || value instanceof LocalTime) {
            return temporalLiteral(value, fieldType);
        }
        if (value instanceof Long bound) {
            // Runtime build ranges use signed 64-bit coordinates on the execution wire.
            return switch (fieldType.getTypeRoot()) {
                case TINYINT -> (byte) requireRange(bound, Byte.MIN_VALUE, Byte.MAX_VALUE);
                case SMALLINT -> (short) requireRange(bound, Short.MIN_VALUE, Short.MAX_VALUE);
                case INTEGER -> Math.toIntExact(bound);
                default -> bound;
            };
        }
        return exactFloatingWrapper(value, fieldType);
    }

    /** The SQL domain may use a different floating wrapper than the selected SDK type. */
    private static Object exactFloatingWrapper(Object value, DataType type) {
        // Only exchange wrappers for a finite nonzero value with an exact roundtrip.
        // Signed zero is normalized separately; never narrow an inexact bound or change
        // the existing unsupported handling of non-finite and other incompatible values.
        if (type.getTypeRoot() == DataTypeRoot.FLOAT
                && value instanceof Double bound && Double.isFinite(bound) && bound != 0.0d) {
            float narrowed = bound.floatValue();
            if ((double) narrowed == bound) {
                return narrowed;
            }
        } else if (type.getTypeRoot() == DataTypeRoot.DOUBLE
                && value instanceof Float bound && Float.isFinite(bound) && bound != 0.0f) {
            double widened = bound.doubleValue();
            if ((float) widened == bound) {
                return widened;
            }
        }
        return value;
    }

    private static Object temporalLiteral(Object value, DataType type) {
        boolean exact = switch (type.getTypeRoot()) {
            case DATE -> value instanceof LocalDate;
            case TIME_WITHOUT_TIME_ZONE -> value instanceof LocalTime time
                    && time.getNano() % NANOS_PER_MILLISECOND == 0;
            case TIMESTAMP_WITHOUT_TIME_ZONE -> value instanceof LocalDateTime;
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> value instanceof Instant;
            default -> false;
        };
        if (!exact) {
            throw new IllegalArgumentException("Predicate bound is not representable in the selected temporal type");
        }
        return PredicateBuilder.convertJavaObject(type, value);
    }

    private static long requireRange(long bound, long minimum, long maximum) {
        if (bound < minimum || bound > maximum) {
            throw new IllegalArgumentException("Predicate bound is outside the signed integer column range");
        }
        return bound;
    }

    private static Predicate combineParts(List<Predicate> parts) {
        if (parts.isEmpty()) {
            return null;
        }
        return parts.size() == 1 ? parts.get(0) : PredicateBuilder.and(parts);
    }

    private static String extractColumnName(ColumnHandle handle) {
        return handle.columnName();
    }

    private static int findFieldIndex(RowType rowType, String columnName) {
        List<DataField> fields = rowType.getFields();
        for (int i = 0; i < fields.size(); i++) {
            if (fields.get(i).name().equals(columnName)) {
                return i;
            }
        }
        return -1;
    }
}
