package org.pangrova.common.lifecycle;

import org.pangrova.common.concurrency.ThreadSafe;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * One process startup and shutdown. The startup owner rolls back on failure.
 * After a successful handoff the interrupted main thread and JVM hook share one cleanup.
 * Only the thread that actually runs cleanup can signal its completion.
 */
@ThreadSafe
public final class ProcessShutdown implements Runnable {
    private final long joinNanos;
    private final CountDownLatch exitedStartup = new CountDownLatch(1);
    private final CountDownLatch exitedCleanup = new CountDownLatch(1);
    private final LifecycleGuard cancellation = new LifecycleGuard();
    private final Object handoff = new Object();
    private final AtomicReference<Phase> phase = new AtomicReference<>(new Starting(Thread.currentThread()));

    private sealed interface Phase permits Starting, Running, Cleaning, Finished {}

    private record Starting(Thread owner) implements Phase {}

    private record Running(Runnable close) implements Phase {}

    private record Cleaning(Thread owner) implements Phase {}

    private enum Finished implements Phase { INSTANCE }

    /** Register this thread as the only owner of process startup. */
    public ProcessShutdown() {
        this(Duration.ofMinutes(1));
    }

    ProcessShutdown(Duration joinBudget) {
        joinNanos = joinBudget.toNanos();
        if (joinNanos <= 0) throw new IllegalArgumentException("Process join timeout must be positive");
    }

    /** Publish the running server's process-exit action after startup has returned. */
    public void started(Runnable close) {
        endStartup(new Running(Objects.requireNonNull(close, "close")));
    }

    /** Keep the startup failure and complete rollback before allowing a joining hook to return. */
    public void failed(Throwable failure, Runnable... rollback) {
        endStartup(new Cleaning(Thread.currentThread()));
        boolean interrupted = Thread.interrupted();
        try {
            clean(() -> ResourceCloser.closeAll(failure, rollback));
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    private void endStartup(Phase next) {
        synchronized (handoff) {
            if (!(phase.get() instanceof Starting startup) || startup.owner() != Thread.currentThread()) {
                throw new IllegalStateException("Only the process startup owner can complete startup");
            }
            phase.set(next);
        }
        exitedStartup.countDown();
    }

    private void cancelStartup() {
        // A late interrupt must never escape into the next task on a reused startup thread.
        synchronized (handoff) {
            if (!(phase.get() instanceof Starting startup)) return;
            if (startup.owner() == Thread.currentThread()) {
                throw new IllegalStateException("The startup owner cannot join its own startup");
            }
            if (cancellation.tryActivate()) startup.owner().interrupt();
        }
    }

    private void clean(Runnable close) {
        try {
            close.run();
        } finally {
            phase.set(Finished.INSTANCE);
            exitedCleanup.countDown();
        }
    }

    @Override
    public void run() {
        boolean interrupted = Thread.interrupted();
        long startedAt = System.nanoTime();
        try {
            while (true) {
                Phase current = phase.get();
                if (current == Finished.INSTANCE
                        || current instanceof Cleaning cleanup && cleanup.owner() == Thread.currentThread()) {
                    return;
                }
                if (current instanceof Running running) {
                    if (phase.compareAndSet(current, new Cleaning(Thread.currentThread()))) {
                        clean(running.close());
                        return;
                    }
                    continue;
                }
                boolean starting = current instanceof Starting;
                if (starting) cancelStartup();
                var completion = starting ? exitedStartup : exitedCleanup;
                long remaining = joinNanos - (System.nanoTime() - startedAt);
                try {
                    if (completion.getCount() != 0
                            && (remaining <= 0 || !completion.await(remaining, TimeUnit.NANOSECONDS))) {
                        throw new IllegalStateException("Timed out joining process "
                                + (starting ? "startup" : "shutdown"));
                    }
                } catch (InterruptedException failure) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }
}
