package org.pangrova.query.runtime;

import org.pangrova.query.runtime.enums.AdmissionRejection;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.observability.api.metrics.DoubleHistogram;
import org.pangrova.observability.api.metrics.LongCounter;
import org.pangrova.observability.api.metrics.LongUpDownCounter;
import org.pangrova.observability.api.metrics.MetricAttributes;
import org.pangrova.observability.api.metrics.MetricsProvider;

import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Measures exact local lifecycle boundaries without implying remote retirement. */
final class QueryLifecycleMetrics {
    private static final Logger LOG = LoggerFactory.getLogger(QueryLifecycleMetrics.class);
    private static final List<Double> LATENCY_BUCKETS_MS =
            List.of(0.1, 1.0, 10.0, 50.0, 100.0, 500.0, 1_000.0, 5_000.0, 30_000.0, 120_000.0);
    private static final List<Double> DURATION_BUCKETS_SECONDS =
            List.of(0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 30.0, 120.0);
    private final AtomicBoolean timeoutMetricFailed = new AtomicBoolean();
    private final AtomicBoolean releaseMetricFailed = new AtomicBoolean();
    private final AtomicBoolean admissionMetricFailed = new AtomicBoolean();
    private final AtomicBoolean dispatchMetricFailed = new AtomicBoolean();
    private final AtomicBoolean runningMetricFailed = new AtomicBoolean();
    private final AtomicBoolean durationMetricFailed = new AtomicBoolean();
    private final LongCounter timedOut;
    private final DoubleHistogram localRelease;
    private final LongCounter admissionRejections;
    private final DoubleHistogram dispatchQueue;
    private final LongUpDownCounter runningQueries;
    private final DoubleHistogram queryDuration;
    private final LongSupplier clock;

    QueryLifecycleMetrics(MetricsProvider provider, LongSupplier clock) {
        this.clock = clock;
        timedOut = provider == null ? null : provider.createCounter("pangrova.coordinator.queries.timed_out",
                "Queries whose timeout won the terminal transition", "queries");
        localRelease = provider == null ? null : provider.createHistogram(
                "pangrova.coordinator.queries.terminal_cleanup.local_release_ms",
                "Time from terminal cleanup entry until local ownership release", "ms",
                LATENCY_BUCKETS_MS);
        admissionRejections = provider == null ? null : provider.createCounter(
                "pangrova.coordinator.queries.admission.rejections",
                "Requests rejected by query admission or dispatch enqueue", "queries");
        dispatchQueue = provider == null ? null : provider.createHistogram(
                "pangrova.coordinator.queries.dispatch.queue_ms",
                "Time before the accepted dispatch executor callback starts", "ms", LATENCY_BUCKETS_MS);
        runningQueries = provider == null ? null : provider.createUpDownCounter(
                "pangrova.coordinator.queries.running",
                "Accepted queries without published logical terminal effects", "queries");
        queryDuration = provider == null ? null : provider.createHistogram(
                "pangrova.coordinator.query.duration",
                "Time from accepted submission until logical terminal publication", "s",
                DURATION_BUCKETS_SECONDS);
    }

    /**
     * Pairs this query's single running increment with the terminal publication that follows.
     *
     * <p>A recording failure releases the claim immediately so the terminal never records a
     * decrement for an increment that was never observed.</p>
     */
    void observeRunningStart(QueryStateMachine state) {
        if (runningQueries == null) return;
        if (!state.claimRunningObservation(clock.getAsLong())) return;
        try {
            runningQueries.add(1, tenantAttributes(state));
        } catch (RuntimeException failure) {
            state.releaseRunningObservation();
            warnOnce(runningMetricFailed, failure);
        }
    }

    /** Records the paired decrement and duration exactly once for the claiming query. */
    void observeTerminal(QueryStateMachine state) {
        if (runningQueries == null) return;
        OptionalLong startedAt = state.releaseRunningObservation();
        if (startedAt.isEmpty()) return;
        MetricAttributes attributes = tenantAttributes(state);
        try {
            runningQueries.add(-1, attributes);
        } catch (RuntimeException failure) {
            warnOnce(runningMetricFailed, failure);
        }
        try {
            queryDuration.record(elapsedSeconds(startedAt.getAsLong()), attributes);
        } catch (RuntimeException failure) {
            warnOnce(durationMetricFailed, failure);
        }
    }

    private double elapsedSeconds(long startedAtNanos) {
        return (double) (clock.getAsLong() - startedAtNanos) / TimeUnit.SECONDS.toNanos(1);
    }

    private static MetricAttributes tenantAttributes(QueryStateMachine state) {
        String tenantId = state.getTenantId();
        return tenantId == null ? MetricAttributes.empty() : MetricAttributes.of("tenant_id", tenantId);
    }

    void recordTimeout() {
        if (timedOut == null) return;
        try {
            timedOut.add(1);
        } catch (RuntimeException failure) {
            warnOnce(timeoutMetricFailed, failure);
        }
    }

    void recordLocalRelease(long nanos) {
        if (localRelease == null) return;
        try {
            localRelease.record((double) nanos / TimeUnit.MILLISECONDS.toNanos(1));
        } catch (RuntimeException failure) {
            warnOnce(releaseMetricFailed, failure);
        }
    }

    void recordRejection(AdmissionRejection reason) {
        if (admissionRejections == null) return;
        try {
            admissionRejections.add(1, reason.attributes());
        } catch (RuntimeException failure) {
            warnOnce(admissionMetricFailed, failure);
        }
    }

    long dispatchEnqueuedAt() {
        return dispatchQueue == null ? 0 : clock.getAsLong();
    }

    void recordDispatchStarted(long queuedAt) {
        if (dispatchQueue == null) return;
        try {
            dispatchQueue.record((double) (clock.getAsLong() - queuedAt) / TimeUnit.MILLISECONDS.toNanos(1));
        } catch (RuntimeException failure) {
            warnOnce(dispatchMetricFailed, failure);
        }
    }

    private static void warnOnce(AtomicBoolean reported, RuntimeException failure) {
        if (reported.compareAndSet(false, true)) {
            LOG.warn("event=query_lifecycle_metric_recording_failed", failure);
        }
    }
}
