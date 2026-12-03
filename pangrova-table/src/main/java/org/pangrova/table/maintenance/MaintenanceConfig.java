package org.pangrova.table.maintenance;

import java.time.Duration;

/**
 * Configuration for maintenance scheduling.
 */
public record MaintenanceConfig(
    Duration compactionInterval,
    Duration orphanCleanupInterval,
    Duration snapshotExpirationInterval,
    Duration compactionScanInterval,
    Duration orphanCleanupScanInterval,
    int minFilesToCompact,
    int maxEqualityDeleteFiles,
    Duration orphanFileAge,
    Duration snapshotRetention,
    int snapshotRetainCount,
    int threads,
    int maxConcurrentTasks,
    int taskQueueCapacity,
    Duration taskTimeout
) {
    private static final Duration DEFAULT_COMPACTION_INTERVAL = Duration.ofMinutes(60);
    private static final Duration DEFAULT_ORPHAN_INTERVAL = Duration.ofHours(6);
    private static final Duration DEFAULT_EXPIRATION_INTERVAL = Duration.ofHours(12);
    private static final Duration DEFAULT_COMPACTION_SCAN_INTERVAL = Duration.ofMinutes(60);
    private static final Duration DEFAULT_ORPHAN_SCAN_INTERVAL = Duration.ofHours(24);
    private static final int DEFAULT_MIN_FILES = 5;
    private static final int DEFAULT_MAX_EQUALITY_DELETE_FILES = 10;
    private static final Duration DEFAULT_ORPHAN_AGE = Duration.ofDays(3);
    private static final Duration DEFAULT_SNAPSHOT_RETENTION = Duration.ofDays(7);
    private static final int DEFAULT_SNAPSHOTS_RETAINED = 100;
    private static final int DEFAULT_THREADS = 4;
    private static final int DEFAULT_MAX_CONCURRENT_TASKS = 4;
    private static final int DEFAULT_QUEUE_CAPACITY = 16;
    private static final Duration DEFAULT_TASK_TIMEOUT = Duration.ofMinutes(30);

    /** Returns the current default maintenance scheduling configuration. */
    public static MaintenanceConfig defaults() {
        return new MaintenanceConfig(
            DEFAULT_COMPACTION_INTERVAL, DEFAULT_ORPHAN_INTERVAL,
            DEFAULT_EXPIRATION_INTERVAL, DEFAULT_COMPACTION_SCAN_INTERVAL,
            DEFAULT_ORPHAN_SCAN_INTERVAL, DEFAULT_MIN_FILES, DEFAULT_MAX_EQUALITY_DELETE_FILES,
            DEFAULT_ORPHAN_AGE, DEFAULT_SNAPSHOT_RETENTION, DEFAULT_SNAPSHOTS_RETAINED,
            DEFAULT_THREADS, DEFAULT_MAX_CONCURRENT_TASKS, DEFAULT_QUEUE_CAPACITY, DEFAULT_TASK_TIMEOUT
        );
    }
}
