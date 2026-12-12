package org.pangrova.observability.sdk.metrics.runtime;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.observability.api.metrics.MetricAttributes;
import org.pangrova.observability.api.metrics.MetricsProvider;
import org.pangrova.observability.metrics.MetricsScope;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.OptionalDouble;
import java.util.OptionalLong;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/** Publishes Native measurements and freshness from one immutable observation, retaining its own gauges only. */
@ThreadSafe
public final class NativeMetricsPublisher {
    private static final Logger LOG = LoggerFactory.getLogger(NativeMetricsPublisher.class);
    private static final String PREFIX = "pangrova.native.";

    private final NativeMetricsPuller puller;
    private final MetricsScope metrics;
    private volatile boolean stopped;
    private boolean started;
    private ScheduledFuture<?> nextPull;

    /** Registers owned gauges using the borrowed puller and metrics provider. */
    public NativeMetricsPublisher(NativeMetricsPuller puller, MetricsProvider metricsProvider) {
        this.puller = Objects.requireNonNull(puller);
        this.metrics = new MetricsScope(metricsProvider);
        try {
            registerGauges();
        } catch (RuntimeException | Error failure) {
            try {
                metrics.close();
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private void registerGauges() {
        registerLong("memory_used_bytes", "Native engine current memory usage in bytes", "bytes",
                NativeMetricsSample::memoryUsedBytes);
        registerLong("operator_rows_processed", "Total rows processed by native operators", "rows",
                NativeMetricsSample::operatorRowsProcessed);
        registerLong("io_bytes_read", "Total I/O bytes read by native engine", "bytes",
                NativeMetricsSample::ioBytesRead);
        metrics.createObservedGauge(PREFIX + "cache_hit_ratio",
                "Native RAM cache reuse ratio from hit and new-entry counters", "ratio",
                MetricAttributes.empty(), () -> puller.lastSample().map(NativeMetricsSample::cacheHitRatio)
                        .orElse(OptionalDouble.empty()));
        registerLong("peak_memory_used_bytes", "Native engine peak memory usage in bytes", "bytes",
                NativeMetricsSample::peakMemoryUsedBytes);
        registerLong("spill_bytes", "Native engine spill bytes", "bytes", NativeMetricsSample::spillBytes);
        metrics.createGauge(PREFIX + "sample_available", "Most recent Native measurement is available and fresh",
                "1", () -> puller.isAvailable() ? 1.0 : 0.0);
        metrics.createGauge(PREFIX + "sample_stale", "No Native measurement within the freshness threshold",
                "1", () -> puller.isStale() ? 1.0 : 0.0);
        metrics.createGauge(PREFIX + "consecutive_failures", "Consecutive unsuccessful Native measurement pulls",
                "1", () -> (double) puller.getConsecutiveFailures());
        metrics.createObservedGauge(PREFIX + "sample_age_seconds", "Age of the last real Native measurement",
                "s", MetricAttributes.empty(), puller::sampleAgeSeconds);
        metrics.createObservedGauge(PREFIX + "last_success_epoch_seconds", "Time of last successful Native measurement",
                "s", MetricAttributes.empty(), () -> asSeconds(puller.lastSuccessEpochMillis()));
    }

    private void registerLong(String name, String description, String unit,
            Function<NativeMetricsSample, OptionalLong> field) {
        metrics.createObservedGauge(PREFIX + name, description, unit, MetricAttributes.empty(),
                () -> asDouble(puller.lastSample().map(field).orElse(OptionalLong.empty())));
    }

    private static OptionalDouble asDouble(OptionalLong value) {
        return value.isPresent() ? OptionalDouble.of(value.getAsLong()) : OptionalDouble.empty();
    }

    private static OptionalDouble asSeconds(OptionalLong millis) {
        return millis.isPresent() ? OptionalDouble.of(millis.getAsLong() / 1000.0) : OptionalDouble.empty();
    }

    /** Start an adaptive self-rescheduling loop, borrowing the Worker-owned executor. */
    public synchronized void start(ScheduledExecutorService executor) {
        if (started || stopped) throw new IllegalStateException("Native metrics publisher cannot be started twice");
        Objects.requireNonNull(executor);
        started = true;
        scheduleNext(executor, 0);
    }

    private synchronized void scheduleNext(ScheduledExecutorService executor, long delayMillis) {
        if (stopped || executor.isShutdown()) return;
        try {
            nextPull = executor.schedule(() -> {
                pullAndPublish();
                scheduleNext(executor, puller.getNextPullDelayMs());
            }, delayMillis, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException failure) {
            // Owner shutdown can race with a completed pull; never replenish a drained scheduler.
            if (!stopped && !executor.isShutdown()) throw failure;
        }
    }

    /** Pull one observation immediately; gauge suppliers read the newly published snapshot without blocking. */
    public void pullAndPublish() {
        if (!stopped) puller.pull();
    }

    /** Stops this publisher, unregistering its gauges without closing the borrowed provider or executor. */
    public synchronized void stop() {
        stopped = true;
        if (nextPull != null) {
            nextPull.cancel(false);
            nextPull = null;
        }
        metrics.close();
        LOG.info("NativeMetricsPublisher stopped");
    }
}
