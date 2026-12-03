package org.pangrova.streaming.maintenance;

import org.pangrova.streaming.maintenance.enums.MaintenanceOutcome;
import java.util.Objects;
import java.util.OptionalLong;

/** Procedure disposition and independently reported work metrics. */
public record OrphanCleanupResult(
    String tableName,
    MaintenanceOutcome outcome,
    OptionalLong filesRemoved,
    OptionalLong bytesReclaimed
) {
    public OrphanCleanupResult {
        Objects.requireNonNull(tableName, "tableName");
        MaintenanceMetrics.requireForOutcome(outcome, filesRemoved, bytesReclaimed);
    }

    public static OrphanCleanupResult completed(String tableName, long filesRemoved, long bytesReclaimed) {
        return new OrphanCleanupResult(tableName, MaintenanceOutcome.COMPLETED,
                OptionalLong.of(filesRemoved), OptionalLong.of(bytesReclaimed));
    }

    public static OrphanCleanupResult skipped(String tableName) {
        return new OrphanCleanupResult(tableName, MaintenanceOutcome.SKIPPED,
                OptionalLong.empty(), OptionalLong.empty());
    }
}
