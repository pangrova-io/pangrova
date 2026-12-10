package org.pangrova.coordinator.maintenance;

import org.pangrova.coordinator.indexing.lifecycle.gc.IndexGarbageCollector;
import org.pangrova.coordinator.indexing.lifecycle.gc.GcResult;

import java.time.Duration;
import java.util.Objects;
import org.pangrova.coordinator.maintenance.enums.GcDomain;

/**
 * Adapts the existing {@link IndexGarbageCollector} to the unified
 * {@link PhysicalGcExecutor} SPI.
 *
 * <p>Delegates to the index GC's internal runGc() method and extracts the
 * distinct orphan mapping and fully purged index counts. The index GC already implements
 * exact physical GC with referential integrity checks via generation fencing
 * and lifecycle locks, and it keeps applying its own grace period; the declared
 * minimum retention exists so the coordinator can refuse to grant a looser floor.</p>
 */
public final class IndexGcExecutor implements PhysicalGcExecutor {

    private final IndexGarbageCollector delegate;
    private final Duration minimumRetention;

    /**
     * Creates an executor wrapping the existing index GC.
     *
     * @param delegate          the existing index garbage collector
     * @param minimumRetention  the collector's configured grace period, so the coordinator
     *                          cannot grant a floor that would delete a still-grace-period index
     */
    public IndexGcExecutor(IndexGarbageCollector delegate, Duration minimumRetention) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        if (minimumRetention == null || minimumRetention.isNegative() || minimumRetention.isZero()) {
            throw new IllegalArgumentException("minimumRetention must be positive");
        }
        this.minimumRetention = minimumRetention;
    }

    @Override
    public GcDomain domain() {
        return GcDomain.INDEX;
    }

    @Override
    public Duration minimumRetention() {
        return minimumRetention;
    }

    @Override
    public Result collectExact(ExactGcContext context) {
        Objects.requireNonNull(context, "context");
        GcResult result = delegate.runGc();
        return new Result(result.orphanedCount(), result.purgedCount(), result.dropped().failedCount());
    }
}
