package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

/** Bounds for one original managed Dataset file and its transaction metadata. No provider authority. */
@Experimental
public record NativeDatasetFileLimits(long maximumFileBytes, long maximumTransactionBytes, long writerCacheBytes) {
    public NativeDatasetFileLimits {
        if (maximumFileBytes <= 0 || maximumTransactionBytes <= 0 || writerCacheBytes <= 0
                || writerCacheBytes > maximumFileBytes) {
            throw new IllegalArgumentException("Invalid bounded Dataset file limits");
        }
        if (maximumFileBytes > Long.MAX_VALUE - maximumTransactionBytes) {
            throw new ArithmeticException("long overflow");
        }
    }
}
