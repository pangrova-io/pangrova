package org.pangrova.worker.catalog;

import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;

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

    static int expectedRanges(LanceCompactionFinalJoin.Frozen frozen) {
        int count = Math.addExact(ranges(frozen.manifest().bytes()), ranges(frozen.transaction().bytes()));
        if (frozen.index() != null) {
            for (var member : frozen.index().members()) count = Math.addExact(count, ranges(member.bytes()));
        }
        return count;
    }

    static int expectedRanges(long[] orderedExtents) {
        int count = 0;
        for (long extent : orderedExtents) count = Math.addExact(count, ranges(extent));
        return count;
    }

    private static int ranges(long extent) {
        if (extent <= 0) throw new IllegalArgumentException("Final object readback needs a positive extent");
        return Math.toIntExact(1 + (extent - 1) / ExactObjectRangeTransfer.MAX_RANGE_BYTES);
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
