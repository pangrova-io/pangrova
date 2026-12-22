package org.pangrova.planner.analysis;

import com.google.common.collect.BoundType;
import com.google.common.collect.Range;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexUnknownAs;
import org.apache.calcite.sql.SqlCollation;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.DateString;
import org.apache.calcite.util.NlsString;
import org.apache.calcite.util.Sarg;
import org.apache.calcite.util.TimeString;
import org.apache.calcite.util.TimestampString;
import org.pangrova.connector.api.metadata.Domain;
import org.pangrova.planner.type.CalciteTimeValues;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;

/** Translates Calcite's normalized scalar SEARCH predicates to necessary connector pruning domains. */
final class CalciteSearchDomains {
    // Keep additional metadata expressions bounded; the original execution predicate always remains intact.
    private static final int MAX_SEARCH_RANGES = 128;

    private CalciteSearchDomains() {}

    static Domain from(RexInputRef column, RexLiteral literal) {
        if (literal.getTypeName() != SqlTypeName.SARG) {
            return null;
        }
        Sarg<?> sarg = literal.getValueAs(Sarg.class);
        if (sarg == null) {
            return null;
        }
        if (sarg.isAll()) {
            return sarg.nullAs == RexUnknownAs.TRUE ? null : new Domain.IsNotNull();
        }
        if (sarg.isNone()) {
            return sarg.nullAs == RexUnknownAs.TRUE ? new Domain.IsNull() : null;
        }
        // Existing SPI domains cannot include both NULL and a value range. Keep such
        // predicates in execution instead of dropping the NULL branch during pruning.
        if (sarg.nullAs == RexUnknownAs.TRUE || sarg.rangeSet.asRanges().size() > MAX_SEARCH_RANGES) {
            return null;
        }
        SqlTypeName columnType = column.getType().getSqlTypeName();
        SqlTypeName literalType = literal.getType().getSqlTypeName();
        if (columnType == SqlTypeName.VARCHAR && sarg.isPoints()
                && (literalType == SqlTypeName.VARCHAR || literalType == SqlTypeName.CHAR)) {
            return stringPoints(column, literal, sarg);
        }
        if (!supportsExactBounds(columnType, literalType)) {
            return null;
        }
        try {
            return boundedDomain(column, sarg);
        } catch (ArithmeticException invalidBound) {
            // A boundary that is not exactly representable in the selected column
            // type remains an execution predicate, never an approximated metadata bound.
            return null;
        }
    }

    /**
     * Existing VARCHAR equality is exact string comparison. Do not infer CHAR
     * column padding, custom collators or ordered string-range semantics here.
     */
    private static Domain stringPoints(RexInputRef column, RexLiteral literal, Sarg<?> sarg) {
        SqlCollation collation = column.getType().getCollation();
        if (!samePlainCollation(collation, literal.getType().getCollation())) {
            return null;
        }
        var values = new LinkedHashSet<String>();
        for (Range<?> point : sarg.rangeSet.asRanges()) {
            if (!(point.lowerEndpoint() instanceof NlsString text)
                    || !samePlainCollation(collation, text.getCollation())) {
                return null;
            }
            // The official SEARCH expansion preserves the original string bytes,
            // including case and trailing spaces, in its ordinary equality literals.
            values.add(text.getValue());
        }
        if (values.size() == 1) {
            String value = values.iterator().next();
            return new Domain.Range(value, value, true, true);
        }
        return new Domain.InList(Collections.unmodifiableSet(values));
    }

    private static boolean samePlainCollation(SqlCollation left, SqlCollation right) {
        return left != null && right != null && left.equals(right)
                && left.getCollator() == null && right.getCollator() == null;
    }

    private static boolean supportsExactBounds(SqlTypeName columnType, SqlTypeName literalType) {
        if (exactNumeric(columnType)) {
            return exactNumeric(literalType);
        }
        return columnType == literalType && switch (columnType) {
            case DATE, TIME, TIMESTAMP, TIMESTAMP_WITH_LOCAL_TIME_ZONE -> true;
            default -> false;
        };
    }

    private static boolean exactNumeric(SqlTypeName type) {
        return switch (type) {
            case TINYINT, SMALLINT, INTEGER, BIGINT, DECIMAL -> true;
            default -> false;
        };
    }

    private static Domain boundedDomain(RexInputRef column, Sarg<?> sarg) {
        var ranges = new ArrayList<Domain.Range>();
        for (Range<?> range : sarg.rangeSet.asRanges()) {
            Domain.Range converted = convertRange(column, range);
            if (converted == null) {
                return null;
            }
            ranges.add(converted);
        }
        if (ranges.size() == 1) {
            return ranges.get(0);
        }
        if (sarg.isPoints()) {
            var values = new LinkedHashSet<>();
            for (Domain.Range range : ranges) {
                values.add(range.low());
            }
            return new Domain.InList(Collections.unmodifiableSet(values));
        }
        return new Domain.RangeUnion(ranges);
    }

    private static Domain.Range convertRange(RexInputRef column, Range<?> range) {
        Comparable<?> low = range.hasLowerBound() ? exactBound(column, range.lowerEndpoint()) : null;
        Comparable<?> high = range.hasUpperBound() ? exactBound(column, range.upperEndpoint()) : null;
        if ((range.hasLowerBound() && low == null) || (range.hasUpperBound() && high == null)
                || (low == null && high == null)) {
            return null;
        }
        return new Domain.Range(low, high,
                range.hasLowerBound() && range.lowerBoundType() == BoundType.CLOSED,
                range.hasUpperBound() && range.upperBoundType() == BoundType.CLOSED);
    }

    private static Comparable<?> exactBound(RexInputRef column, Comparable<?> bound) {
        return switch (column.getType().getSqlTypeName()) {
            case TINYINT -> ((BigDecimal) bound).byteValueExact();
            case SMALLINT -> ((BigDecimal) bound).shortValueExact();
            case INTEGER -> ((BigDecimal) bound).intValueExact();
            case BIGINT -> ((BigDecimal) bound).longValueExact();
            case DECIMAL -> decimalBound(column, (BigDecimal) bound);
            case DATE -> LocalDate.parse(((DateString) bound).toString());
            case TIME -> CalciteTimeValues.decode((TimeString) bound);
            case TIMESTAMP -> localTimestamp((TimestampString) bound);
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> localTimestamp((TimestampString) bound).toInstant(ZoneOffset.UTC);
            default -> null;
        };
    }

    private static BigDecimal decimalBound(RexInputRef column, BigDecimal bound) {
        BigDecimal exact = bound.setScale(column.getType().getScale(), RoundingMode.UNNECESSARY);
        return exact.precision() <= column.getType().getPrecision() ? exact : null;
    }

    private static LocalDateTime localTimestamp(TimestampString bound) {
        return LocalDateTime.parse(bound.toString().replace(' ', 'T'));
    }
}
