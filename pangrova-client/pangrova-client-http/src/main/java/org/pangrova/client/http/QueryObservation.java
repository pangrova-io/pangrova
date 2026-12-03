package org.pangrova.client.http;

import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.common.enums.ResultDisposition;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/** One monotonic observation and result-consumption budget for an existing query. Never resubmits or cancels. */
public final class QueryObservation {
    private static final long MIN_OBSERVATION_INTERVAL_NANOS = TimeUnit.MILLISECONDS.toNanos(20);

    @FunctionalInterface
    interface StatusReader {
        QueryStatusResponse awaitStatus(QueryWaitTarget target, long deadlineEpochMillis);
    }

    private final long budgetNanos;
    private final long startedNanos;

    /** Starts one bounded monotonic budget before the first observation. */
    public QueryObservation(Duration timeout) {
        this(requireBudget(timeout), System.nanoTime());
    }

    private QueryObservation(long budgetNanos, long startedNanos) {
        this.budgetNanos = budgetNanos;
        this.startedNanos = startedNanos;
    }

    private static long requireBudget(Duration timeout) {
        Objects.requireNonNull(timeout, "Query observation timeout");
        long nanos;
        try {
            nanos = timeout.toNanos();
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("Query observation timeout is too large");
        }
        if (nanos <= 0) throw new IllegalArgumentException("Query observation timeout must be positive");
        return nanos;
    }

    /** A bounded diagnostic sub-budget that cannot extend the original monotonic deadline. */
    public QueryObservation capped(Duration maximum) {
        long cap = requireBudget(maximum);
        long now = System.nanoTime();
        return new QueryObservation(Math.min(cap, remainingNanos(now)), now);
    }

    /** Converts the remaining monotonic budget at the existing SDK HTTP/Flight deadline boundary. */
    public long deadlineEpochMillis() {
        return System.currentTimeMillis() + Math.max(1, TimeUnit.NANOSECONDS.toMillis(remainingNanos()));
    }

    public void checkActive() {
        remainingNanos();
    }

    /** Waits for the specified real owner milestone without resubmitting or cancelling. */
    public QueryStatusResponse await(QueryExecution execution, QueryWaitTarget target) {
        Objects.requireNonNull(execution, "Query execution");
        return awaitStatus(execution::awaitStatus, target);
    }

    QueryStatusResponse awaitStatus(StatusReader reader, QueryWaitTarget target) {
        Objects.requireNonNull(reader, "Query status reader");
        Objects.requireNonNull(target, "Query wait target");
        while (true) {
            var status = reader.awaitStatus(target, deadlineEpochMillis());
            long remaining = remainingNanos();
            if (reached(status, target)) return status;
            try {
                TimeUnit.NANOSECONDS.sleep(Math.min(remaining, MIN_OBSERVATION_INTERVAL_NANOS));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new PangrovaClientException("QUERY_OBSERVATION_INTERRUPTED",
                        "Query observation was interrupted", interrupted);
            }
        }
    }

    private long remainingNanos() {
        return remainingNanos(System.nanoTime());
    }

    private long remainingNanos(long now) {
        long remaining = budgetNanos - (now - startedNanos);
        if (remaining <= 0) {
            throw new PangrovaClientException("QUERY_STATUS_DEADLINE_EXCEEDED",
                    "Query observation deadline expired", null);
        }
        if (Thread.currentThread().isInterrupted()) {
            throw new PangrovaClientException("QUERY_OBSERVATION_INTERRUPTED",
                    "Query observation was interrupted", null);
        }
        return remaining;
    }

    private static boolean reached(QueryStatusResponse status, QueryWaitTarget target) {
        return switch (target) {
            case NEXT_VERSION -> true;
            case TERMINAL -> terminal(status);
            case DRAINED -> terminal(status) && Boolean.TRUE.equals(status.drained());
            case RESULT_OR_TERMINAL -> terminal(status) || status.resultDisposition() == ResultDisposition.STREAM
                    && ("RUNNING".equals(status.state()) || "FINISHING".equals(status.state()));
        };
    }

    static boolean terminal(QueryStatusResponse status) {
        return switch (status.state()) {
            case "FINISHED", "FAILED", "CANCELLED" -> true;
            default -> false;
        };
    }
}
