package org.pangrova.connector.iceberg;

import org.pangrova.connector.iceberg.enums.IcebergTemporalPartitionKind;
import java.util.List;
import java.util.Map;

import org.apache.iceberg.PartitionField;
import org.apache.iceberg.Table;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Projections;
import org.apache.iceberg.expressions.UnboundPredicate;
import org.apache.iceberg.transforms.Transform;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.pangrova.connector.api.enums.PartitionPredicateOperator;

/** Proves a typed temporal half-open interval is exactly a union of known transform partitions. */
final class IcebergTemporalPartitionRange {

    private IcebergTemporalPartitionRange() { }

    static IcebergTemporalPartitionKind requireAligned(Table table, Types.NestedField source,
            Map<PartitionPredicateOperator, Object> bounds) {
        var partitions = table.spec().fields().stream()
                .filter(field -> field.sourceId() == source.fieldId()).toList();
        if (partitions.size() != 1 || bounds.size() != 2) throw invalid();
        var partition = partitions.get(0);
        var lower = bounds.get(PartitionPredicateOperator.GREATER_THAN_OR_EQUAL);
        var upper = bounds.get(PartitionPredicateOperator.LESS_THAN);
        if (source.type().typeId() == Type.TypeID.DATE && lower instanceof Integer first
                && upper instanceof Integer last) {
            requireDate(table, source, partition, first, last);
            return IcebergTemporalPartitionKind.DATE;
        }
        if (source.type() instanceof Types.TimestampType timestamp && !timestamp.shouldAdjustToUTC()
                && lower instanceof Long first && upper instanceof Long last) {
            requireTimestamp(table, source, partition, first, last);
            return IcebergTemporalPartitionKind.TIMESTAMP;
        }
        throw invalid();
    }

    private static void requireDate(Table table, Types.NestedField source, PartitionField partition,
            int lower, int upper) {
        if (lower < 0 || lower >= upper) throw invalid();
        var transform = knownTransform(partition, source.type(), List.of(
                Transforms.<Integer>year(), Transforms.<Integer>month(), Transforms.<Integer>day()));
        requireBoundary(table, source, partition, transform, lower, Math.subtractExact(lower, 1), true);
        requireBoundary(table, source, partition, transform, upper, Math.subtractExact(upper, 1), false);
    }

    private static void requireTimestamp(Table table, Types.NestedField source, PartitionField partition,
            long lower, long upper) {
        if (lower < 0 || lower >= upper) throw invalid();
        // The SDK represents transform results as int. Hours over the entire microsecond
        // timestamp domain can wrap that representation, so hour is not qualified.
        var transform = knownTransform(partition, source.type(), List.of(
                Transforms.<Long>year(), Transforms.<Long>month(), Transforms.<Long>day()));
        requireBoundary(table, source, partition, transform, lower, Math.subtractExact(lower, 1L), true);
        requireBoundary(table, source, partition, transform, upper, Math.subtractExact(upper, 1L), false);
    }

    // Iceberg UnboundPartitionSpec.copyToBuilder uses the typed SDK representation.
    private static <T> Transform<T, Integer> knownTransform(PartitionField partition, Type sourceType,
            List<Transform<T, Integer>> candidates) {
        // Match actual SDK transforms, including the type-bound enum returned after metadata reload.
        // The names here come exclusively from known SDK candidates, not an arbitrary transform.
        for (var candidate : candidates) {
            if (candidate.equals(partition.transform())
                    || Transforms.fromString(sourceType, candidate.toString()).equals(partition.transform())) {
                return candidate;
            }
        }
        throw invalid();
    }

    private static <T> void requireBoundary(Table table, Types.NestedField source, PartitionField partition,
            Transform<T, Integer> transform, T boundary, T prior, boolean lower) {
        var apply = transform.bind(source.type());
        int value = apply.apply(boundary);
        int previous = apply.apply(prior);
        if ((long) previous + 1L != value) throw invalid();
        Expression predicate = lower ? Expressions.greaterThanOrEqual(source.name(), boundary)
                : Expressions.lessThan(source.name(), boundary);
        // Strict and inclusive projections must express the exact same partition cutoff.
        // This also rejects historical SDK compatibility projections that cannot prove exactness.
        var inclusive = Projections.inclusive(table.spec()).project(predicate);
        var strict = Projections.strict(table.spec()).project(predicate);
        if (cutoff(inclusive, partition.name(), lower) != value
                || cutoff(strict, partition.name(), lower) != value) {
            throw invalid();
        }
    }

    private static long cutoff(Expression projection, String partition, boolean lower) {
        if (!(projection instanceof UnboundPredicate<?> predicate) || !predicate.ref().name().equals(partition)
                || predicate.literal() == null || !(predicate.literal().value() instanceof Integer value)) {
            throw invalid();
        }
        return switch (predicate.op()) {
            case GT_EQ -> {
                if (!lower) throw invalid();
                yield value;
            }
            case GT -> {
                if (!lower) throw invalid();
                yield (long) value + 1L;
            }
            case LT -> {
                if (lower) throw invalid();
                yield value;
            }
            case LT_EQ -> {
                if (lower) throw invalid();
                yield (long) value + 1L;
            }
            default -> throw invalid();
        };
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Transformed RECLUSTER requires an exactly aligned "
                + "half-open DATE or timezone-free TIMESTAMP range on a single Iceberg year/month/day transform");
    }
}
