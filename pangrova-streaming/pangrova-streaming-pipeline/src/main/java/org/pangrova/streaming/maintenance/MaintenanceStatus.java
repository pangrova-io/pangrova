package org.pangrova.streaming.maintenance;

import java.time.Instant;
import java.util.Objects;
import java.util.OptionalLong;

/**
 * Current maintenance status. Missing metric information is not a measured zero.
 * A connector's independently scannable work units are not physical file counts.
 * Attempt timestamps describe terminal history, not proof of completed physical work.
 */
public record MaintenanceStatus(
    String tableName,
    OptionalLong smallFilesCount,
    OptionalLong totalFilesCount,
    OptionalLong totalSizeBytes,
    OptionalLong snapshotCount,
    OptionalLong equalityDeleteFiles,
    OptionalLong equalityDeleteBytes,
    OptionalLong orphanFilesEstimate,
    Instant lastCompactionAttemptTime,
    Instant lastOrphanCleanupAttemptTime,
    Instant lastSnapshotExpireAttemptTime
) {
    public MaintenanceStatus {
        Objects.requireNonNull(tableName, "tableName");
        MaintenanceMetrics.requireNonNegative(smallFilesCount);
        MaintenanceMetrics.requireNonNegative(totalFilesCount);
        MaintenanceMetrics.requireNonNegative(totalSizeBytes);
        MaintenanceMetrics.requireNonNegative(snapshotCount);
        MaintenanceMetrics.requireNonNegative(equalityDeleteFiles);
        MaintenanceMetrics.requireNonNegative(equalityDeleteBytes);
        MaintenanceMetrics.requireNonNegative(orphanFilesEstimate);
    }

    public static MaintenanceStatus unavailable(String tableName) {
        OptionalLong unknown = OptionalLong.empty();
        return new MaintenanceStatus(tableName, unknown, unknown, unknown, unknown,
                unknown, unknown, unknown, null, null, null);
    }

    /** A complete observation without an associated attempt history. */
    public static MaintenanceStatus reported(String tableName, long smallFiles, long totalFiles,
            long totalSizeBytes, long snapshotCount, long equalityDeleteFiles,
            long equalityDeleteBytes, long orphanFilesEstimate) {
        return new MaintenanceStatus(tableName, OptionalLong.of(smallFiles), OptionalLong.of(totalFiles),
                OptionalLong.of(totalSizeBytes), OptionalLong.of(snapshotCount), OptionalLong.of(equalityDeleteFiles),
                OptionalLong.of(equalityDeleteBytes), OptionalLong.of(orphanFilesEstimate), null, null, null);
    }
}
