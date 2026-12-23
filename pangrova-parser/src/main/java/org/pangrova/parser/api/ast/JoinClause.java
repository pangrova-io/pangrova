package org.pangrova.parser.api.ast;

import org.pangrova.parser.api.enums.SqlJoinType;

import java.util.List;
import java.util.Optional;

/**
 * Represents a JOIN clause between two table references.
 */
public record JoinClause(
        SqlJoinType joinType,
        TableRef right,
        Optional<Expression> condition,
        List<String> usingColumns,
        Optional<TemporalMatch> temporalMatch) {

    public JoinClause {
        usingColumns = List.copyOf(usingColumns);
        if (temporalMatch.isPresent() && (condition.isEmpty() || !usingColumns.isEmpty()
                || (joinType != SqlJoinType.INNER && joinType != SqlJoinType.LEFT))) {
            throw new IllegalArgumentException("Temporal match requires explicit ASOF grouping keys");
        }
    }

    public JoinClause(SqlJoinType joinType, TableRef right, Optional<Expression> condition, List<String> usingColumns) {
        this(joinType, right, condition, usingColumns, Optional.empty());
    }

    /** Explicit temporal arguments; the ON expression still owns partition equality. */
    public record TemporalMatch(Expression matchTime, Identifier observationSequence, Identifier observationId,
            long toleranceNs, boolean nearest, Optional<TemporalInputBudget> resourceBudget) {
        public TemporalMatch(Expression matchTime, Identifier observationSequence, Identifier observationId,
                long toleranceNs, boolean nearest) {
            this(matchTime, observationSequence, observationId, toleranceNs, nearest, Optional.empty());
        }
        public TemporalMatch {
            resourceBudget = java.util.Objects.requireNonNull(resourceBudget);
            if (toleranceNs < 0) throw new IllegalArgumentException("ASOF tolerance must be nonnegative");
            if (resourceBudget.isPresent() && resourceBudget.get().bucketWidthNs().isPresent()
                    && resourceBudget.get().bucketWidthNs().getAsLong() <= toleranceNs) {
                throw new IllegalArgumentException("ASOF time bucket must be wider than tolerance");
            }
        }
    }

    /** Explicit V2 scanned input limits, independent of subsequently admitted task resources. */
    public record TemporalInputBudget(long rows, long bytes, java.util.OptionalLong bucketWidthNs) {
        public TemporalInputBudget(long rows, long bytes) {
            this(rows, bytes, java.util.OptionalLong.empty());
        }
        public TemporalInputBudget {
            if (rows <= 0 || bytes <= 0) throw new IllegalArgumentException("ASOF resource budget must be positive");
            java.util.Objects.requireNonNull(bucketWidthNs);
            if (bucketWidthNs.isPresent() && (bucketWidthNs.getAsLong() < 2
                    || bucketWidthNs.getAsLong() > Long.MAX_VALUE / 2)) {
                throw new IllegalArgumentException(
                        "ASOF time bucket width must be between 2 and BIGINT_MAX/2 nanoseconds");
            }
        }
    }

    /** Creates a JOIN with ON condition. */
    public JoinClause(SqlJoinType joinType, TableRef right, Optional<Expression> condition) {
        this(joinType, right, condition, List.of());
    }

    /** Creates a JOIN with USING columns. */
    public static JoinClause withUsing(SqlJoinType joinType, TableRef right, List<String> usingColumns) {
        return new JoinClause(joinType, right, Optional.empty(), List.copyOf(usingColumns));
    }

}
