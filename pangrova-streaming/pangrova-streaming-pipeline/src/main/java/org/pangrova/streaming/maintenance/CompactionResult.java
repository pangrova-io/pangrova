package org.pangrova.streaming.maintenance;

import org.pangrova.streaming.maintenance.enums.MaintenanceOutcome;
import java.util.Objects;
import java.util.OptionalLong;

/** Procedure disposition and independently reported work metrics. */
public record CompactionResult(
    String tableName,
    MaintenanceOutcome outcome,
    OptionalLong filesCompacted,
    OptionalLong filesProduced,
    OptionalLong bytesRewritten
) {
    public CompactionResult {
        Objects.requireNonNull(tableName, "tableName");
        MaintenanceMetrics.requireForOutcome(outcome, filesCompacted, filesProduced, bytesRewritten);
    }

    public static CompactionResult completed(String tableName, long filesCompacted,
            long filesProduced, long bytesRewritten) {
        return new CompactionResult(tableName, MaintenanceOutcome.COMPLETED,
                OptionalLong.of(filesCompacted), OptionalLong.of(filesProduced), OptionalLong.of(bytesRewritten));
    }

    public static CompactionResult skipped(String tableName) {
        return new CompactionResult(tableName, MaintenanceOutcome.SKIPPED,
                OptionalLong.empty(), OptionalLong.empty(), OptionalLong.empty());
    }
}
