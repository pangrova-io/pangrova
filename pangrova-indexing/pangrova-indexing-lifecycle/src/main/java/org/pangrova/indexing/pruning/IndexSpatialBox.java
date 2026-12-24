package org.pangrova.indexing.pruning;

import org.pangrova.connector.api.enums.SpatialOp;
import org.pangrova.connector.api.index.predicate.IndexPredicate;
import org.pangrova.connector.api.index.predicate.RangeQuery;
import org.pangrova.connector.api.index.predicate.SpatialQuery;

import java.util.List;
import java.util.Optional;

/** Plans only bounded numeric point-index boxes. The original row predicates are never removed. */
final class IndexSpatialBox {
    private IndexSpatialBox() {}

    static Optional<SpatialQuery> fromOrderedAxes(List<String> columns, List<IndexPredicate> predicates) {
        if (columns.size() != 2 || columns.get(0).equals(columns.get(1))) return Optional.empty();
        String x = columns.get(0);
        var horizontal = axis(x, predicates);
        var vertical = axis(columns.get(1), predicates);
        if (horizontal.isEmpty() || vertical.isEmpty()) return Optional.empty();
        var xAxis = horizontal.orElseThrow();
        var yAxis = vertical.orElseThrow();
        return Optional.of(new SpatialQuery(x, xAxis.lower(), yAxis.lower(), xAxis.upper(), yAxis.upper(),
                SpatialOp.INTERSECTS));
    }

    private static Optional<AxisInterval> axis(String column, List<IndexPredicate> predicates) {
        double lower = Double.NEGATIVE_INFINITY;
        double upper = Double.POSITIVE_INFINITY;
        // Only top-level conjuncts are safe. An OR does not supply a mandatory endpoint.
        for (var candidate : predicates) {
            if (!(candidate instanceof RangeQuery range) || !column.equals(range.column())) continue;
            if (range.lower() != null) {
                double endpoint = finiteNumber(range.lower());
                if (!Double.isFinite(endpoint)) return Optional.empty();
                lower = Math.max(lower, endpoint);
            }
            if (range.upper() != null) {
                double endpoint = finiteNumber(range.upper());
                if (!Double.isFinite(endpoint)) return Optional.empty();
                upper = Math.min(upper, endpoint);
            }
        }
        if (!Double.isFinite(lower) || !Double.isFinite(upper) || lower > upper) return Optional.empty();
        // Numeric writer and query bounds convert to binary64. Widening one
        // representable unit also covers rounding; strict endpoint semantics
        // are left to the exact residual SQL predicate.
        return Optional.of(new AxisInterval(
                lower == -Double.MAX_VALUE ? lower : Math.nextDown(lower),
                upper == Double.MAX_VALUE ? upper : Math.nextUp(upper)));
    }

    private static double finiteNumber(Object value) {
        if (value instanceof Integer || value instanceof Long || value instanceof Double || value instanceof Float
                || value instanceof java.math.BigDecimal || value instanceof Short || value instanceof Byte) {
            return ((Number) value).doubleValue();
        }
        return Double.NaN;
    }

    private record AxisInterval(double lower, double upper) {}
}
