package org.pangrova.connector.api.enums;

/** Qualified comparison operator for a partition maintenance predicate. */
public enum PartitionPredicateOperator {
    EQUAL, IS_NULL, GREATER_THAN, GREATER_THAN_OR_EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL;

    public boolean lowerBound() {
        return this == GREATER_THAN || this == GREATER_THAN_OR_EQUAL;
    }

    public boolean upperBound() {
        return this == LESS_THAN || this == LESS_THAN_OR_EQUAL;
    }

    public boolean range() {
        return lowerBound() || upperBound();
    }

    /** A conjunction has at most one lower and one upper bound for the same column. */
    public boolean compatibleWith(PartitionPredicateOperator other) {
        return (lowerBound() && other.upperBound()) || (upperBound() && other.lowerBound());
    }
}
