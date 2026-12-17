package org.pangrova.worker.catalog;

import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;

import java.util.Objects;

/** Joins each sequential provider range against the original Native finalization budget. */
final class LanceFinalizationRangeJoin {
    private final LanceCompactionFinalTransfer.ReadAccounting accounting;
    private long remaining;
    private long active;

    LanceFinalizationRangeJoin(long bytes, LanceCompactionFinalTransfer.ReadAccounting accounting) {
        if (bytes <= 0) throw new IllegalArgumentException("Final object readback needs a positive extent");
        this.remaining = bytes;
        this.accounting = Objects.requireNonNull(accounting);
    }

    void reserve(long bytes) {
        // The transfer asks for the next range only after fully reading and closing the previous range.
        finishActive();
        long next = Math.min(remaining, ExactObjectRangeTransfer.MAX_RANGE_BYTES);
        if (next <= 0 || bytes != next) {
            throw new IllegalStateException("Unexpected original Lance final object verification range");
        }
        accounting.begin(bytes);
        active = bytes;
        remaining -= bytes;
    }

    void complete() {
        if (active == 0 || remaining != 0) {
            throw new IllegalStateException("Original Lance final object readback did not cover its full extent");
        }
        finishActive();
    }

    void abort() {
        if (active != 0) {
            accounting.abort();
            active = 0;
        }
    }

    private void finishActive() {
        if (active != 0) {
            accounting.finish(active);
            active = 0;
        }
    }
}
