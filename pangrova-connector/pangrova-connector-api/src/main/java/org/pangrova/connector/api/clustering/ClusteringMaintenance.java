package org.pangrova.connector.api.clustering;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.enums.ClusteringMode;

import java.util.List;
import java.util.OptionalLong;
import java.util.UUID;

/** Clustering maintenance bound to one verified physical table. */
@Experimental
public interface ClusteringMaintenance {

    void setOrder(List<String> columns, ClusteringMode mode, Runnable requireAuthority);

    Status status();

    /** Exact connector revision that admission persists before the first write. */
    String revision();

    /** Binds exact partition constraints to the same revision used for staging, publication and recovery. */
    default String partitionRevision(List<PartitionTerm> terms) {
        throw new UnsupportedOperationException("Connector does not implement partition-scoped RECLUSTER");
    }

    record PartitionTerm(String column, LiteralKind kind, String text, PartitionOperator operator) {
        public PartitionTerm {
            java.util.Objects.requireNonNull(column);
            java.util.Objects.requireNonNull(kind);
            java.util.Objects.requireNonNull(text);
            java.util.Objects.requireNonNull(operator);
            if ((kind == LiteralKind.NULL) != (operator == PartitionOperator.IS_NULL)) {
                throw new IllegalArgumentException("IS NULL is the only null partition term");
            }
        }

        /** Preserves equality and IS NULL callers and their original serialized revision. */
        public PartitionTerm(String column, LiteralKind kind, String text) {
            this(column, kind, text, kind == LiteralKind.NULL ? PartitionOperator.IS_NULL : PartitionOperator.EQUAL);
        }
    }

    enum LiteralKind { NULL, STRING, BOOLEAN, INTEGER, DECIMAL, DATE, UUID, TIMESTAMP }

    enum PartitionOperator {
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
        public boolean compatibleWith(PartitionOperator other) {
            return (lowerBound() && other.upperBound()) || (upperBound() && other.lowerBound());
        }
    }

    /** Returns publication proof or an empty snapshot for a confirmed no-op. */
    OptionalLong rewrite(UUID runId, String expectedRevision, StageDispatcher dispatcher, Runnable requireAuthority);

    /** Stages replacement files for an exact revision without updating catalog state. */
    List<String> stage(String expectedRevision, UUID attemptId, Runnable requireActive);

    @FunctionalInterface
    interface StageDispatcher {
        StagedRewrite stage(String revision, Runnable requireAuthority);
    }

    record StagedRewrite(UUID attemptId, List<String> files) {
        public StagedRewrite {
            java.util.Objects.requireNonNull(attemptId, "attemptId");
            files = List.copyOf(files);
        }
    }

    /** Confirms publication or fences an uncommitted rewrite at the exact revision. */
    Recovery reconcile(UUID runId, String expectedRevision, Runnable requireAuthority);

    record Recovery(OptionalLong snapshot, boolean aborted) {
        public Recovery {
            if (snapshot.isPresent() && aborted) {
                throw new IllegalArgumentException("A published rewrite cannot be aborted");
            }
        }
    }

    record Status(List<String> columns, ClusteringMode mode, int totalFiles, int clusteredFiles) {
        public Status {
            columns = List.copyOf(columns);
        }
    }
}
