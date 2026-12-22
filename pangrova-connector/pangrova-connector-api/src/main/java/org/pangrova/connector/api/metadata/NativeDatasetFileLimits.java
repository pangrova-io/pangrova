package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

/** Bounds for each original managed Dataset file, its bounded roster and transaction metadata. */
@Experimental
public record NativeDatasetFileLimits(long maximumFileBytes, long maximumTransactionBytes, long writerCacheBytes,
        int maximumFiles) {
    public NativeDatasetFileLimits(long maximumFileBytes, long maximumTransactionBytes, long writerCacheBytes) {
        this(maximumFileBytes, maximumTransactionBytes, writerCacheBytes, 1);
    }

    public NativeDatasetFileLimits {
        if (maximumFileBytes <= 0 || maximumTransactionBytes <= 0 || writerCacheBytes <= 0
                || writerCacheBytes > maximumFileBytes || maximumFiles <= 0 || maximumFiles > 256) {
            throw new IllegalArgumentException("Invalid bounded Dataset file limits");
        }
        if (maximumFileBytes > (Long.MAX_VALUE - maximumTransactionBytes) / maximumFiles) {
            throw new ArithmeticException("long overflow");
        }
    }
}
