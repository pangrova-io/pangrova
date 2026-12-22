package org.pangrova.connector.iceberg;

import java.util.function.Consumer;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.pangrova.connector.api.enums.MaterializationSourceFailureReason;
import org.pangrova.connector.api.exception.MaterializationSourceException;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;

/** Bounded one-pass SDK history traversal for the connector's exact materialization proofs. */
final class IcebergMaterializationHistory {
    private IcebergMaterializationHistory() {}

    static void requireAppendOnly(
            Table table, long fromId, long toId, SourceRef source) {
        if (!appendOnly(table, fromId, toId, source)) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.PROOF_INCOMPLETE,
                    "Iceberg change interval " + fromId + ".." + toId + " of "
                            + source.canonicalName() + " is not append-only");
        }
    }

    static boolean appendOnly(Table table, long fromId, long toId, SourceRef source) {
        boolean[] complete = {true};
        visitSnapshotsAfter(table, fromId, toId, source, SplitPlanningBudget.standard(), snapshot -> {
            if (complete[0]) {
                complete[0] = "append".equals(snapshot.operation())
                        && snapshot.deleteManifests(table.io()).isEmpty();
            }
        });
        return complete[0];
    }

    /** Proves the complete ancestry while visiting one immutable SDK snapshot at a time. */
    static void visitSnapshotsAfter(Table table, long fromId, long toId, SourceRef source,
            SplitPlanningBudget budget, Consumer<Snapshot> visitor) {
        checkProofBudget(budget);
        requireSnapshot(table, fromId, source);
        Snapshot current = requireSnapshot(table, toId, source);
        while (current != null && current.snapshotId() != fromId) {
            checkProofBudget(budget);
            visitor.accept(current);
            checkProofBudget(budget);
            Long parent = current.parentId();
            current = parent == null ? null : table.snapshot(parent);
        }
        if (current == null) {
            throw new MaterializationSourceException(
                    MaterializationSourceFailureReason.CHANGESET_UNSUPPORTED,
                    "Iceberg snapshot " + fromId + " is not an ancestor of " + toId
                            + " for " + source.canonicalName());
        }
    }

    static void checkProofBudget(SplitPlanningBudget budget) {
        if (Thread.currentThread().isInterrupted() || budget.expired()) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.PROOF_INCOMPLETE,
                    "Iceberg materialization metadata proof was interrupted or exceeded its planning deadline");
        }
    }

    static Snapshot requireSnapshot(Table table, long id, SourceRef source) {
        Snapshot snapshot = table.snapshot(id);
        if (snapshot == null) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE,
                    "Iceberg snapshot " + id + " of " + source.canonicalName() + " is no longer available");
        }
        return snapshot;
    }

}
