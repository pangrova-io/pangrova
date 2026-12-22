package org.pangrova.server.coordinator.bootstrap;

import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

/** Coalesces hints into at most one pending pass on the existing CDC reconciler. */
final class CdcReconcileSignals {
    private final Executor executor;
    private final BooleanSupplier active;
    private final Runnable reconcile;
    private final AtomicBoolean queued = new AtomicBoolean();

    CdcReconcileSignals(Executor executor, BooleanSupplier active, Runnable reconcile) {
        this.executor = Objects.requireNonNull(executor);
        this.active = Objects.requireNonNull(active);
        this.reconcile = Objects.requireNonNull(reconcile);
    }

    void request() {
        if (!active.getAsBoolean() || !queued.compareAndSet(false, true)) return;
        try {
            executor.execute(() -> {
                // A new committed definition or completed batch during this pass may request one successor.
                queued.set(false);
                if (active.getAsBoolean()) reconcile.run();
            });
        } catch (RejectedExecutionException stopped) {
            // The periodic owner remains the fallback. Shutdown must not fail a successful CDC batch.
            queued.set(false);
        }
    }
}
