package org.pangrova.table.maintenance;

import java.time.Duration;

/**
 * Policy defining when and how compaction should be triggered for a table.
 *
 * @param minFilesToCompact minimum number of small files before compaction triggers
 * @param maxEqualityDeleteFiles threshold of equality delete files triggering urgent compaction
 * @param compactionInterval cooldown between consecutive compaction runs
 * @param targetFileSizeBytes desired output file size after compaction
 */
public record CompactionPolicy(
    int minFilesToCompact,
    int maxEqualityDeleteFiles,
    Duration compactionInterval,
    long targetFileSizeBytes
) {
    private static final int DEFAULT_MIN_FILES = 5;
    private static final int DEFAULT_MAX_EQUALITY_DELETE_FILES = 10;
    private static final Duration DEFAULT_COMPACTION_INTERVAL = Duration.ofMinutes(60);
    private static final long DEFAULT_TARGET_FILE_SIZE_BYTES = 128 * 1024 * 1024L;

    /** Returns the current default compaction policy. */
    public static CompactionPolicy defaults() {
        return new CompactionPolicy(DEFAULT_MIN_FILES, DEFAULT_MAX_EQUALITY_DELETE_FILES,
                DEFAULT_COMPACTION_INTERVAL, DEFAULT_TARGET_FILE_SIZE_BYTES);
    }
}
