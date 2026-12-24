package org.pangrova.metastore.client;

import io.grpc.Status;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/** One monotonic transport cap for the original absolute request deadline. */
final class MetaCallDeadline {
    private final Instant absolute;
    private final long started;
    private final long budget;
    private Instant lastWall;

    private MetaCallDeadline(Instant absolute, Duration cap) {
        this.absolute = Objects.requireNonNull(absolute);
        started = System.nanoTime();
        lastWall = Instant.now();
        Duration remaining = Duration.between(lastWall, absolute);
        if (remaining.isNegative() || remaining.isZero() || cap.isNegative() || cap.isZero()) {
            throw Status.DEADLINE_EXCEEDED.asRuntimeException();
        }
        budget = (remaining.compareTo(cap) > 0 ? cap : remaining).toNanos();
    }

    static MetaCallDeadline start(Instant absolute, Duration cap) {
        return new MetaCallDeadline(absolute, cap);
    }

    long remainingNanos() {
        Instant now = Instant.now();
        long elapsed = System.nanoTime() - started;
        if (elapsed < 0 || elapsed >= budget || now.isBefore(lastWall) || !now.isBefore(absolute)) {
            throw Status.DEADLINE_EXCEEDED.asRuntimeException();
        }
        lastWall = now;
        return budget - elapsed;
    }

    void requireLive() { remainingNanos(); }
}
