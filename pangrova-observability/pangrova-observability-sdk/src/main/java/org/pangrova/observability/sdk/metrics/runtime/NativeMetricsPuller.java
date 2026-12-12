package org.pangrova.observability.sdk.metrics.runtime;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Pulls an already decoded, immutable Native observation without depending on the Native bridge or wire protocol.
 * The last successful sample and its freshness state are published together.
 */
public final class NativeMetricsPuller {
    private static final Logger LOG = LoggerFactory.getLogger(NativeMetricsPuller.class);
    private static final long DEFAULT_PULL_INTERVAL_MS = 1000L;
    private static final long MAX_BACKOFF_MULTIPLIER = 60L;

    private final Supplier<NativeMetricsSample> statsSupplier;
    private final long pullIntervalMs;
    private final long staleThresholdNanos;
    private final Clock clock;
    private final LongSupplier ticker;

    private volatile Observation observation = new Observation(Optional.empty(), 0, 0, 0);

    public NativeMetricsPuller(Supplier<NativeMetricsSample> statsSupplier) {
        this(statsSupplier, DEFAULT_PULL_INTERVAL_MS);
    }

    public NativeMetricsPuller(Supplier<NativeMetricsSample> statsSupplier, long pullIntervalMs) {
        this(statsSupplier, pullIntervalMs, Clock.systemUTC(), System::nanoTime);
    }

    NativeMetricsPuller(Supplier<NativeMetricsSample> statsSupplier, long pullIntervalMs,
            Clock clock, LongSupplier ticker) {
        if (pullIntervalMs <= 0 || pullIntervalMs > Long.MAX_VALUE / MAX_BACKOFF_MULTIPLIER) {
            throw new IllegalArgumentException("Native metric interval must be positive and allow bounded backoff");
        }
        this.statsSupplier = Objects.requireNonNull(statsSupplier);
        this.pullIntervalMs = pullIntervalMs;
        this.staleThresholdNanos = TimeUnit.MILLISECONDS.toNanos(pullIntervalMs * 3);
        this.clock = Objects.requireNonNull(clock);
        this.ticker = Objects.requireNonNull(ticker);
    }

    /** Attempt one actual observation; failures retain the complete previous sample, if any. */
    public synchronized void pull() {
        try {
            var sample = statsSupplier.get();
            if (sample == null || !sample.hasMeasurements()) {
                recordFailure("Native returned no measurements");
                return;
            }
            observation = new Observation(Optional.of(sample), clock.millis(), ticker.getAsLong(), 0);
        } catch (Exception e) {
            recordFailure(e.getMessage());
        }
    }

    private void recordFailure(String reason) {
        var previous = observation;
        long failures = previous.consecutiveFailures() == Long.MAX_VALUE
                ? Long.MAX_VALUE : previous.consecutiveFailures() + 1;
        observation = new Observation(previous.sample(), previous.successEpochMillis(),
                previous.successTickNanos(), failures);
        LOG.warn("Native stats pull failed (consecutive failures: {}): {}", failures, reason);
    }

    /** A sample is current only if the most recent pull succeeded and it has not aged out. */
    boolean isAvailable() {
        var current = observation;
        return current.consecutiveFailures() == 0 && !isStale(current);
    }

    public boolean isStale() {
        return isStale(observation);
    }

    private boolean isStale(Observation current) {
        return current.sample().isEmpty() || elapsedNanos(current) > staleThresholdNanos;
    }

    private long elapsedNanos(Observation current) {
        return Math.max(0, ticker.getAsLong() - current.successTickNanos());
    }

    OptionalDouble sampleAgeSeconds() {
        var current = observation;
        return current.sample().isEmpty() ? OptionalDouble.empty()
                : OptionalDouble.of(elapsedNanos(current) / (double) TimeUnit.SECONDS.toNanos(1));
    }

    OptionalLong lastSuccessEpochMillis() {
        var current = observation;
        return current.sample().isEmpty() ? OptionalLong.empty() : OptionalLong.of(current.successEpochMillis());
    }

    /** Computes the next pull delay with saturated exponential backoff, capped at 60x the base interval. */
    public long getNextPullDelayMs() {
        long failures = observation.consecutiveFailures();
        long multiplier = failures >= 6 ? MAX_BACKOFF_MULTIPLIER : 1L << failures;
        return pullIntervalMs * multiplier;
    }

    public Optional<NativeMetricsSample> lastSample() {
        return observation.sample();
    }

    public long getConsecutiveFailures() {
        return observation.consecutiveFailures();
    }

    private record Observation(Optional<NativeMetricsSample> sample, long successEpochMillis,
            long successTickNanos, long consecutiveFailures) {}
}
