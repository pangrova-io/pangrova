package org.pangrova.coordinator.maintenance;

import org.pangrova.coordinator.maintenance.contract.ExactGcContext;

import java.time.Duration;
import java.util.Objects;
import java.util.function.Function;
import org.pangrova.coordinator.maintenance.enums.GcDomain;

/**
 * Adapts the existing index collector to the unified
 * {@link PhysicalGcExecutor} SPI.
 *
 * <p>Delegates to the index GC’s bounded scheduled action. The index GC already implements
 * exact physical GC with referential integrity checks via generation fencing
 * and lifecycle locks, and it keeps applying its own grace period; the declared
 * minimum retention exists so the coordinator can refuse to grant a looser floor.</p>
 */
public final class IndexGcExecutor implements PhysicalGcExecutor {

    private final Function<ExactGcContext, Result> delegate;
    private final Duration minimumRetention;

    /**
     * Creates an executor wrapping the existing index GC.
     *
     * @param delegate          the existing index garbage collector
     * @param minimumRetention  the collector's configured grace period, so the coordinator
     *                          cannot grant a floor that would delete a still-grace-period index
     */
    public IndexGcExecutor(Function<ExactGcContext, Result> delegate, Duration minimumRetention) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        if (minimumRetention == null || minimumRetention.isNegative()) {
            throw new IllegalArgumentException("minimumRetention must be nonnegative");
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
        return delegate.apply(context);
    }
}
