package org.pangrova.coordinator.maintenance;

import org.pangrova.coordinator.maintenance.contract.ExactGcContext;
import org.pangrova.materialization.usecase.GcPolicy;
import org.pangrova.materialization.usecase.GcReport;
import org.pangrova.materialization.usecase.GenerationGarbageCollector;

import java.time.Duration;
import java.util.Objects;
import java.util.function.Consumer;
import org.pangrova.coordinator.maintenance.enums.GcDomain;

/**
 * Adapts the existing {@link GenerationGarbageCollector} to the unified
 * {@link PhysicalGcExecutor} SPI.
 *
 * <p>Delegates to the materialization GC's runOnce() method and extracts the
 * collected and failed counts. The materialization GC already implements exact physical GC
 * via the two-phase ledger pattern with crash-safe retry.</p>
 */
public final class MaterializationGcExecutor implements PhysicalGcExecutor {

    private final GenerationGarbageCollector delegate;
    private final GcPolicy policy;
    private final Consumer<GcReport> observe;

    /**
     * Creates an executor wrapping the existing materialization GC.
     *
     * @param delegate the existing materialization garbage collector
     * @param policy   retention and batch policy
     */
    public MaterializationGcExecutor(GenerationGarbageCollector delegate, GcPolicy policy) {
        this(delegate, policy, ignored -> {});
    }

    /** Preserves the domain's scheduled GC telemetry. */
    public MaterializationGcExecutor(GenerationGarbageCollector delegate, GcPolicy policy,
            Consumer<GcReport> observe) {
        this.observe = Objects.requireNonNull(observe, "observe");
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.policy = Objects.requireNonNull(policy, "policy");
    }

    @Override
    public GcDomain domain() {
        return GcDomain.MATERIALIZATION;
    }

    /**
     * Returns the retention of the wrapped {@link GcPolicy}: a generation settled for less
     * than this stays protected no matter what the coordinator grants.
     */
    @Override
    public Duration minimumRetention() {
        return policy.retention();
    }

    @Override
    public Result collectExact(ExactGcContext context) {
        Objects.requireNonNull(context, "context");
        GcReport report = delegate.runOnce(policy, context.requireCurrent());
        observe.accept(report);
        return new Result(report.collected(), 0, report.failed());
    }
}
