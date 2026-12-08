package org.pangrova.coordinator.materialization;

import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.pangrova.common.concurrency.ExecutorDrain;

/** Bounded scheduler callback ownership; no queued catalog claims and no new admission after sealing. */
final class MaterializationRefreshAdmission {
    private final ExecutorService executor;
    private final Semaphore slots;
    private final int capacity;
    private final AtomicBoolean accepting = new AtomicBoolean(true);

    MaterializationRefreshAdmission(ExecutorService executor, int capacity) {
        this.executor = Objects.requireNonNull(executor, "executor");
        if (capacity < 1) throw new IllegalArgumentException("Refresh capacity must be positive");
        this.capacity = capacity;
        slots = new Semaphore(capacity);
    }

    void offer(BooleanSupplier active, Runnable refresh) {
        // Freeze this tick's budget. A fast callback cannot create an unbounded admission loop.
        int budget = slots.availablePermits();
        for (int i = 0; i < budget; i++) {
            if (!accepting.get() || !active.getAsBoolean() || !slots.tryAcquire()) return;
            var ticket = new Ticket();
            try {
                executor.execute(() -> ExecutorDrain.runOwned(executor, () -> {
                    try {
                        // Leadership/shutdown can change between reservation, submission and real CPU execution.
                        if (accepting.get() && active.getAsBoolean()) refresh.run();
                    } finally {
                        ticket.release();
                    }
                }));
            } catch (RejectedExecutionException rejected) {
                ticket.release();
                return;
            } catch (RuntimeException | Error failure) {
                ticket.release();
                throw failure;
            }
        }
    }

    int inFlight() {
        return capacity - slots.availablePermits();
    }

    void seal() {
        accepting.set(false);
    }

    void drain(long timeoutMs) {
        seal();
        // Wait for the actual callbacks and executor threads, not their logical status or a cancellation Future.
        ExecutorDrain.shutdownAndAwait(executor, timeoutMs);
    }

    private final class Ticket {
        private final AtomicBoolean released = new AtomicBoolean();

        void release() {
            if (released.compareAndSet(false, true)) slots.release();
        }
    }
}
