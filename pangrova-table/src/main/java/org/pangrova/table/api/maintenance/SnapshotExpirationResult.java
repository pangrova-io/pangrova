package org.pangrova.table.api.maintenance;

import org.pangrova.table.api.enums.MaintenanceOutcome;
import java.util.Objects;
import java.util.OptionalLong;

/** Procedure disposition and independently reported work metrics. */
public record SnapshotExpirationResult(
    String tableName,
    MaintenanceOutcome outcome,
    OptionalLong snapshotsExpired
) {
    public SnapshotExpirationResult {
        Objects.requireNonNull(tableName, "tableName");
        MaintenanceMetrics.requireForOutcome(outcome, snapshotsExpired);
    }

    public static SnapshotExpirationResult completed(String tableName, long snapshotsExpired) {
        return new SnapshotExpirationResult(tableName, MaintenanceOutcome.COMPLETED,
                OptionalLong.of(snapshotsExpired));
    }

    public static SnapshotExpirationResult skipped(String tableName) {
        return new SnapshotExpirationResult(tableName, MaintenanceOutcome.SKIPPED,
                OptionalLong.empty());
    }
}
