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

    /** Binds exact partition equalities to the same revision used for staging, publication and recovery. */
    default String partitionRevision(List<PartitionTerm> terms) {
        throw new UnsupportedOperationException("Connector does not implement partition-scoped RECLUSTER");
    }

    record PartitionTerm(String column, LiteralKind kind, String text) {
        public PartitionTerm {
            java.util.Objects.requireNonNull(column);
            java.util.Objects.requireNonNull(kind);
            java.util.Objects.requireNonNull(text);
        }
    }

    enum LiteralKind { NULL, STRING, BOOLEAN, INTEGER, DECIMAL, DATE, UUID }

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
