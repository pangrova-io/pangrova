package org.pangrova.coordinator.materialization;

import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.pangrova.common.concurrency.ExecutorDrain;

/** Bounded scheduler callback ownership; no queued catalog claims and no new admission after sealing. */
final class MaterializationRefreshAdmission {
    private final ExecutorService executor;
    private final Executor wakeExecutor;
    private final Semaphore slots;
    private final int capacity;
    private final AtomicBoolean accepting = new AtomicBoolean(true);
    private final AtomicBoolean wakePending = new AtomicBoolean();

    MaterializationRefreshAdmission(ExecutorService executor, Executor wakeExecutor, int capacity) {
        this.executor = Objects.requireNonNull(executor, "executor");
        this.wakeExecutor = Objects.requireNonNull(wakeExecutor, "wakeExecutor");
        if (capacity < 1) throw new IllegalArgumentException("Refresh capacity must be positive");
        this.capacity = capacity;
        slots = new Semaphore(capacity);
    }

    void offer(BooleanSupplier active, BooleanSupplier refresh) {
        // Freeze this tick's budget. A fast callback cannot create an unbounded admission loop.
        int budget = slots.availablePermits();
        for (int i = 0; i < budget; i++) {
            if (!accepting.get() || !active.getAsBoolean() || !slots.tryAcquire()) return;
            var ticket = new Ticket();
            try {
                executor.execute(() -> ExecutorDrain.runOwned(executor, () -> {
                    boolean progressed;
                    try {
                        // Leadership/shutdown can change between reservation, submission and real CPU execution.
                        progressed = accepting.get() && active.getAsBoolean() && refresh.getAsBoolean();
                    } finally {
                        ticket.release();
                    }
                    // Only a durably settled callback requests another pass. An idle probe, lost claim
                    // or failed/rejected submission must not produce a spinning polling loop.
                    if (progressed) wake(active, refresh);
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

    private void wake(BooleanSupplier active, BooleanSupplier refresh) {
        if (!accepting.get() || !active.getAsBoolean() || !wakePending.compareAndSet(false, true)) return;
        try {
            // Borrow the serial maintenance ticker; never run a refresh inline on its predecessor.
            // At most one queued continuation exists even when several real slots settle concurrently.
            wakeExecutor.execute(() -> {
                wakePending.set(false);
                offer(active, refresh);
            });
        } catch (RejectedExecutionException rejected) {
            wakePending.set(false); // The ordinary periodic tick remains the recovery path.
        } catch (RuntimeException | Error failure) {
            wakePending.set(false);
            throw failure;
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
