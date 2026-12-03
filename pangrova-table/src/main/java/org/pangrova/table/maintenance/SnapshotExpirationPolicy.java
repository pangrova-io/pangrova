package org.pangrova.table.maintenance;

import java.time.Duration;

/**
 * Policy defining snapshot expiration rules for a table.
 *
 * @param retentionPeriod how long snapshots are retained before expiration
 * @param retainCount minimum number of snapshots to keep regardless of age
 * @param expirationInterval cooldown between consecutive expiration runs
 */
public record SnapshotExpirationPolicy(
    Duration retentionPeriod,
    int retainCount,
    Duration expirationInterval
) {
    private static final Duration DEFAULT_RETENTION_PERIOD = Duration.ofDays(7);
    private static final int DEFAULT_RETAIN_COUNT = 100;
    private static final Duration DEFAULT_EXPIRATION_INTERVAL = Duration.ofHours(12);

    /** Returns the current default snapshot expiration policy. */
    public static SnapshotExpirationPolicy defaults() {
        return new SnapshotExpirationPolicy(DEFAULT_RETENTION_PERIOD, DEFAULT_RETAIN_COUNT,
                DEFAULT_EXPIRATION_INTERVAL);
    }
}
