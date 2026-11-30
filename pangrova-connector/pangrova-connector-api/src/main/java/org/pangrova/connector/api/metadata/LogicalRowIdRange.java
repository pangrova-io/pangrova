package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

/** An incarnation-scoped, non-reusable range for a single logical writer across attempt retries. */
@Experimental
public record LogicalRowIdRange(String logicalWriterId, int rangeSequence, long firstId, long endExclusive) {
    public static final long MAX_RANGE_SIZE = 1_000_000_000L;

    public enum Operation { APPEND, OVERWRITE, MERGE_INSERT }

    public LogicalRowIdRange {
        requireWriter(logicalWriterId, rangeSequence);
        if (firstId <= 0 || endExclusive <= firstId || endExclusive - firstId > MAX_RANGE_SIZE) {
            throw new IllegalArgumentException("Invalid logical row identity range");
        }
    }

    /** Validates the canonical retry-stable writer and range sequence. */
    public static void requireWriter(String writer, int sequence) {
        if (writer == null || writer.length() > 128
                || !writer.matches("stage:(0|[1-9][0-9]*):partition:(0|[1-9][0-9]*):plan:(0|[1-9][0-9]*)")
                || sequence < 0) {
            throw new IllegalArgumentException("Invalid logical writer identity");
        }
    }
}
