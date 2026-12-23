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
        }
    }

    /** Explicit V2 scanned input limits, independent of subsequently admitted task resources. */
    public record TemporalInputBudget(long rows, long bytes) {
        public TemporalInputBudget {
            if (rows <= 0 || bytes <= 0) throw new IllegalArgumentException("ASOF resource budget must be positive");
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
