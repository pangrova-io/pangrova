package org.pangrova.coordinator.maintenance;

import org.pangrova.coordinator.indexing.lifecycle.gc.IndexGarbageCollector;
import org.pangrova.coordinator.indexing.lifecycle.gc.GcResult;

import java.util.Objects;
import org.pangrova.coordinator.maintenance.enums.GcDomain;

/**
 * Adapts the existing {@link IndexGarbageCollector} to the unified
 * {@link PhysicalGcExecutor} SPI.
 *
 * <p>Delegates to the index GC's internal runGc() method and extracts the
 * distinct orphan mapping and fully purged index counts. The index GC already implements
 * exact physical GC with referential integrity checks via generation fencing
 * and lifecycle locks.</p>
 */
public final class IndexGcExecutor implements PhysicalGcExecutor {

    private final IndexGarbageCollector delegate;

    /**
     * Creates an executor wrapping the existing index GC.
     *
     * @param delegate the existing index garbage collector
     */
    public IndexGcExecutor(IndexGarbageCollector delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    @Override
    public GcDomain domain() {
        return GcDomain.INDEX;
    }

    @Override
    public Result collectExact(ExactGcContext context) {
        GcResult result = delegate.runGc();
        return new Result(result.orphanedCount(), result.purgedCount(), result.dropped().failedCount());
    }
}
