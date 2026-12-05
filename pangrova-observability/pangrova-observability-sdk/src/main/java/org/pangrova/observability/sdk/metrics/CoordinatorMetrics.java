package org.pangrova.observability.sdk.metrics;

import org.pangrova.observability.api.metrics.MetricsProvider;

import java.util.function.Supplier;

/**
 * Coordinator-level active worker gauge.
 *
 * <p>Query lifecycle counters ({@code pangrova.coordinator.queries.submitted},
 * {@code .completed} and {@code .failed}) are owned and recorded by the query
 * runtime; this class registers only the gauge that observes the live worker count.</p>
 */
public final class CoordinatorMetrics {

    /**
     * Registers the active-worker gauge against the live worker count supplier.
     */
    public CoordinatorMetrics(MetricsProvider provider, Supplier<Double> activeWorkerSupplier) {
        provider.createGauge(
                "pangrova.coordinator.workers.active", "Active workers", "workers", activeWorkerSupplier);
    }
}
