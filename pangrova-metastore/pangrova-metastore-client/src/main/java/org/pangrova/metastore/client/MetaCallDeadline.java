package org.pangrova.metastore.client;

import io.grpc.Status;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.function.Supplier;
import java.util.function.LongSupplier;

/** One monotonic transport cap for the original absolute request deadline. */
@org.pangrova.common.api.annotation.Internal
public final class MetaCallDeadline {
    private Instant absolute;
    private final long started;
    private long budget;
    private Instant lastWall;
    private boolean failed;
    private final Supplier<Instant> wallClock;
    private final LongSupplier monotonicClock;

    private MetaCallDeadline(Instant absolute, Duration cap, Supplier<Instant> wallClock, LongSupplier monotonicClock) {
        this.absolute = Objects.requireNonNull(absolute);
        this.wallClock = Objects.requireNonNull(wallClock);
        this.monotonicClock = Objects.requireNonNull(monotonicClock);
        started = monotonicClock.getAsLong();
        lastWall = wallClock.get();
        Duration remaining = Duration.between(lastWall, absolute);
        if (remaining.isNegative() || remaining.isZero() || cap.isNegative() || cap.isZero()) {
            throw Status.DEADLINE_EXCEEDED.asRuntimeException();
        }
        budget = (remaining.compareTo(cap) > 0 ? cap : remaining).toNanos();
    }

    /** An exact known receipt uses the original local request sample, not response time. */
    static MetaCallDeadline fromOriginalSample(Instant absolute, Duration cap, Instant originalWall,
            long originalNanos, Instant latestWall, Supplier<Instant> wallClock, LongSupplier monotonicClock) {
        return new MetaCallDeadline(absolute, cap, originalWall, originalNanos, latestWall, wallClock, monotonicClock);
    }

    private MetaCallDeadline(Instant absolute, Duration cap, Instant originalWall, long originalNanos,
            Instant latestWall, Supplier<Instant> wallClock, LongSupplier monotonicClock) {
        this.absolute = Objects.requireNonNull(absolute);
        this.wallClock = Objects.requireNonNull(wallClock);
        this.monotonicClock = Objects.requireNonNull(monotonicClock);
        started = originalNanos;
        lastWall = Objects.requireNonNull(latestWall);
        Duration remaining = Duration.between(originalWall, absolute);
        if (latestWall.isBefore(originalWall) || remaining.isNegative() || remaining.isZero()
                || cap.isNegative() || cap.isZero()) throw Status.DEADLINE_EXCEEDED.asRuntimeException();
        budget = (remaining.compareTo(cap) > 0 ? cap : remaining).toNanos();
        requireLive();
    }

    /** Sample a new caller budget once at wire precision. Never use this to extend a running operation. */
    public static Instant absoluteAfter(Duration budget) {
        if (budget.isNegative() || budget.isZero()) throw Status.DEADLINE_EXCEEDED.asRuntimeException();
        return Instant.now().plus(budget).truncatedTo(ChronoUnit.MICROS);
    }

    /** One actual absolute deadline and monotonic cap. */
    public static MetaCallDeadline start(Instant absolute, Duration cap) {
        return new MetaCallDeadline(absolute, cap, Instant::now, System::nanoTime);
    }

    /** Remaining monotonic time; reject a wall rollback or absolute expiry. */
    public synchronized long remainingNanos() {
        Instant now = wallClock.get();
        long elapsed = monotonicClock.getAsLong() - started;
        if (failed || elapsed < 0 || elapsed >= budget || now.isBefore(lastWall) || !now.isBefore(absolute)) {
            failed = true;
            throw Status.DEADLINE_EXCEEDED.asRuntimeException();
        }
        lastWall = now;
        long remaining = budget - elapsed;
        Duration wallRemaining = Duration.between(now, absolute);
        if (wallRemaining.compareTo(Duration.ofNanos(remaining)) < 0) {
            // A wall jump may shorten the remaining operation, never lengthen the original monotonic cap.
            budget = elapsed + wallRemaining.toNanos();
        }
        return budget - elapsed;
    }

    public void requireLive() { remainingNanos(); }

    /** Shrinks the same budget to an authenticated narrower authority expiry; never reanchors it. */
    public synchronized void limit(Instant expiry) {
        Objects.requireNonNull(expiry);
        long remaining = remainingNanos();
        if (expiry.isBefore(absolute)) {
            var narrowed = Duration.between(lastWall, expiry);
            if (narrowed.isNegative() || narrowed.isZero()) {
                failed = true;
                throw Status.DEADLINE_EXCEEDED.asRuntimeException();
            }
            if (narrowed.compareTo(Duration.ofNanos(remaining)) < 0) {
                budget -= remaining - narrowed.toNanos();
            }
            absolute = expiry;
        }
        requireLive();
    }
}
