package org.pangrova.server.coordinator.bootstrap;

import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Status;
import org.pangrova.metastore.client.MetaCallDeadline;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiFunction;

/** Orders whole-roster takeovers and yields against in-flight execution operations. */
final class ExecutionRosterGate {
    private static final Duration OPERATION_BUDGET = Duration.ofSeconds(8);
    private static final long CANCELLATION_CHECK_NANOS = TimeUnit.MILLISECONDS.toNanos(50);
    private final ReentrantReadWriteLock roster = new ReentrantReadWriteLock(true);
    private final ReentrantReadWriteLock leases = new ReentrantReadWriteLock(true);

    <T> T shared(BiFunction<Instant, MetaCallDeadline, T> action) {
        return shared(Instant.MAX, action);
    }

    <T> T shared(Instant horizon, BiFunction<Instant, MetaCallDeadline, T> action) {
        return run(roster.readLock(), horizon, action);
    }

    // The SDK can overlap a roster renewal with reads and work markers only. Independent
    // acquisitions and releases share the lease gate. Both waits consume the original deadline.
    <T> T changeLease(BiFunction<Instant, MetaCallDeadline, T> action) {
        return shared((absolute, budget) -> enter(leases.readLock(), absolute, budget, action));
    }

    <T> T renewLeases(BiFunction<Instant, MetaCallDeadline, T> action) {
        return shared((absolute, budget) -> enter(leases.writeLock(), absolute, budget, action));
    }

    <T> T exclusive(BiFunction<Instant, MetaCallDeadline, T> action) {
        return run(roster.writeLock(), Instant.MAX, action);
    }

    // Start the deadline before queueing. The owner must publish any unresolved or withheld
    // grant before returning, so that the next caller sees it after acquiring its turn.
    private static <T> T run(Lock turn, Instant horizon, BiFunction<Instant, MetaCallDeadline, T> action) {
        Instant cap = Instant.now().plus(OPERATION_BUDGET);
        Instant absolute = (cap.isBefore(horizon) ? cap : horizon).truncatedTo(ChronoUnit.MICROS);
        return enter(turn, absolute, MetaCallDeadline.start(absolute, OPERATION_BUDGET), action);
    }

    private static <T> T enter(Lock turn, Instant absolute, MetaCallDeadline budget,
            BiFunction<Instant, MetaCallDeadline, T> action) {
        var context = Context.current();
        try {
            // A cancelled gRPC context does not interrupt a waiting thread. Limit each wait
            // without restarting the operation budget or interrupting the caller's executor.
            while (true) {
                requireActive(context);
                long wait = budget.remainingNanos();
                if (context.getDeadline() != null) {
                    wait = Math.min(wait, context.getDeadline().timeRemaining(TimeUnit.NANOSECONDS));
                }
                if (wait <= 0) {
                    throw Status.DEADLINE_EXCEEDED.asRuntimeException();
                }
                if (context != Context.ROOT) {
                    wait = Math.min(wait, CANCELLATION_CHECK_NANOS);
                }
                if (turn.tryLock(wait, TimeUnit.NANOSECONDS)) {
                    break;
                }
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted waiting for execution roster",
                    Status.CANCELLED.withCause(interrupted).asRuntimeException());
        }
        try {
            requireActive(context);
            budget.requireLive();
            return action.apply(absolute, budget);
        } finally {
            turn.unlock();
        }
    }

    private static void requireActive(Context context) {
        var cancelled = Contexts.statusFromCancelled(context);
        if (cancelled != null) {
            throw new IllegalStateException("Cancelled before execution roster admission",
                    cancelled.asRuntimeException());
        }
    }
}
