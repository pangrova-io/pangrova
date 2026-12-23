package org.pangrova.ai.worker.blob;

import org.pangrova.ai.api.invocation.ClientExchange;
import org.pangrova.ai.api.invocation.ExchangeRegistration;
import org.pangrova.filesystem.api.object.ExactObjectReadStream;

import java.io.IOException;
import java.io.InputStream;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** Owns one task-scoped inline FILE read without issuing or charging an AI model send. */
final class GovernedBlobReadExchange implements ClientExchange {
    private final Thread reader = Thread.currentThread();
    private final CountDownLatch terminated = new CountDownLatch(1);
    private final CountDownLatch cancellationFinished = new CountDownLatch(1);
    private volatile boolean cancelled;
    private volatile boolean expired;
    private boolean finished;
    private volatile Clock clock;
    private volatile Instant cutoff;
    private ScheduledFuture<?> alarm;
    private ExactObjectReadStream exactResponse;
    private Runnable openingAbort;
    private IOException cancellationFailure;

    void attach(InputStream response) throws IOException {
        synchronized (this) {
            if (!cancelled) {
                // Keep the exact request handle until the reader has closed the response.
                if (response instanceof ExactObjectReadStream exact) exactResponse = exact;
                return;
            }
        }
        // The synchronous storage open may only return after cancellation was requested.
        response.close();
        requireActive();
    }

    void bindOpeningAbort(Runnable abort) {
        synchronized (this) {
            if (!cancelled && !finished) {
                // The synchronous SDK may prepare its next attempt after the last one has yielded.
                openingAbort = abort;
                return;
            }
        }
        abort.run();
    }

    ExchangeRegistration ownRegistration(Supplier<ExchangeRegistration> register) {
        final ExchangeRegistration owned;
        try {
            owned = register.get();
        } catch (RuntimeException | Error failure) {
            finish();
            throw failure;
        }
        return () -> {
            finish();
            // A failed abort stays registered, so task cleanup cannot report a successful drain.
            owned.close();
        };
    }

    void arm(ScheduledExecutorService scheduler, Clock sourceClock, Instant deadline) {
        clock = sourceClock;
        cutoff = deadline;
        Duration remaining = Duration.between(sourceClock.instant(), deadline);
        if (remaining.isNegative() || remaining.isZero()) {
            terminate(true);
            return;
        }
        long delay = Long.MAX_VALUE;
        try {
            delay = remaining.toNanos();
        } catch (ArithmeticException overflow) {
            // A deadline outside the nanosecond range still has a finite timer upper bound.
        }
        alarm = scheduler.schedule(() -> terminate(true), delay, TimeUnit.NANOSECONDS);
    }

    boolean expired() {
        return expired;
    }

    boolean cancelled() {
        return cancelled;
    }

    void requireActive() throws IOException {
        if (cutoff != null && !clock.instant().isBefore(cutoff)) terminate(true);
        if (cancelled) {
            throw new IOException(expired ? "Governed FILE read deadline expired" : "Governed FILE read was cancelled");
        }
    }

    @Override
    public void cancel() {
        terminate(false);
    }

    private void terminate(boolean deadlineReached) {
        ExactObjectReadStream response;
        Runnable pending;
        synchronized (this) {
            if (cancelled || finished) return;
            expired = deadlineReached;
            cancelled = true;
            // The timer only signals the exact SDK request; it never drains or joins a body.
            response = deadlineReached ? null : exactResponse;
            pending = openingAbort;
        }
        try {
            if (response != null) {
                response.close();
            } else if (pending != null) {
                pending.run();
            }
        } catch (IOException | RuntimeException failure) {
            synchronized (this) {
                cancellationFailure = new IOException("Could not close the governed FILE provider response", failure);
            }
        } finally {
            cancellationFinished.countDown();
        }
    }

    void finish() {
        synchronized (this) {
            finished = true;
            openingAbort = null;
            exactResponse = null;
        }
        if (alarm != null) alarm.cancel(false);
        try {
            if (cancelled) join(cancellationFinished);
            requireVerifiedCancellation();
        } finally {
            terminated.countDown();
        }
    }

    @Override
    public void awaitTermination() {
        if (Thread.currentThread() == reader && terminated.getCount() != 0) {
            throw new IllegalStateException("A governed FILE reader cannot join itself");
        }
        join(terminated);
        requireVerifiedCancellation();
    }

    private synchronized void requireVerifiedCancellation() {
        if (cancellationFailure != null) {
            throw new IllegalStateException("Governed FILE cancellation did not verify provider cleanup",
                    cancellationFailure);
        }
    }

    private static void join(CountDownLatch completion) {
        boolean interrupted = false;
        try {
            while (true) {
                try {
                    completion.await();
                    return;
                } catch (InterruptedException failure) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }
}
