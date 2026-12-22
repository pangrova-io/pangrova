package org.pangrova.connector.api.metadata.table;

import org.pangrova.common.api.annotation.Experimental;

/** Neutral per-original-write envelope; a connector must explicitly support the actual frozen input. */
@Experimental
public record NativeOriginalInputLimits(long maximumRows, long maximumObjectBytes,
        long maximumTotalBytes, int maximumObjects) {
    private static final long MIB = 1024L * 1024;
    private static final long MAX_ROWS = 4096;
    private static final long MAX_TOTAL_BYTES = 256 * MIB;
    private static final long MAX_OBJECT_BYTES = 64 * MIB - 64 * 1024;
    private static final int MAX_OBJECTS = 256;

    public NativeOriginalInputLimits {
        if (maximumRows <= 0 || maximumRows > MAX_ROWS
                || maximumObjectBytes <= 0 || maximumObjectBytes > MAX_OBJECT_BYTES
                || maximumObjectBytes > maximumTotalBytes || maximumTotalBytes > MAX_TOTAL_BYTES
                || maximumObjects <= 0 || maximumObjects > MAX_OBJECTS) {
            throw new IllegalArgumentException("Original input requires bounded producer grants");
        }
    }
}
