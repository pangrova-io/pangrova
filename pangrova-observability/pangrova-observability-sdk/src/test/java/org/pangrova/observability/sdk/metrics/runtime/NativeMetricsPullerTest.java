package org.pangrova.observability.sdk.metrics.runtime;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.OptionalDouble;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class NativeMetricsPullerTest {
    static NativeMetricsSample sample(long memory, long rows, long bytes, double ratio) {
        return new NativeMetricsSample(OptionalLong.of(memory), OptionalLong.of(rows), OptionalLong.of(bytes),
                OptionalDouble.of(ratio), OptionalLong.of(memory), OptionalLong.of(0));
    }

    @Test
    void absentObservationDoesNotInventSuccessOrZero() {
        var puller = new NativeMetricsPuller(() -> null);
        assertThat(puller.lastSample()).isEmpty();
        assertThat(puller.isStale()).isTrue();
        assertThat(puller.isAvailable()).isFalse();
        puller.pull();
        assertThat(puller.lastSample()).isEmpty();
        assertThat(puller.getConsecutiveFailures()).isOne();
        assertThat(puller.lastSuccessEpochMillis()).isEmpty();
        assertThat(puller.sampleAgeSeconds()).isEmpty();
    }

    @Test
    void emptyDecodedObservationIsAlsoUnavailable() {
        var empty = OptionalLong.empty();
        var puller = new NativeMetricsPuller(() ->
                new NativeMetricsSample(empty, empty, empty, OptionalDouble.empty(), empty, empty));
        puller.pull();
        assertThat(puller.lastSample()).isEmpty();
        assertThat(puller.getConsecutiveFailures()).isOne();
    }

    @Test
    void completeSampleSurvivesUnavailableAndExceptionThenActualZeroRecovers() {
        var initial = sample(1024, 9, 128, 0.5);
        var result = new AtomicReference<>(initial);
        var fail = new java.util.concurrent.atomic.AtomicBoolean();
        var puller = new NativeMetricsPuller(() -> {
            if (fail.get()) throw new IllegalStateException("temporarily unavailable");
            return result.get();
        });
        puller.pull();
        assertThat(puller.lastSample()).contains(initial);
        assertThat(puller.isAvailable()).isTrue();
        result.set(null);
        puller.pull();
        assertThat(puller.lastSample()).contains(initial);
        assertThat(puller.isAvailable()).isFalse();
        assertThat(puller.getNextPullDelayMs()).isEqualTo(2000L);
        fail.set(true);
        puller.pull();
        assertThat(puller.lastSample()).contains(initial);
        assertThat(puller.getConsecutiveFailures()).isEqualTo(2L);
        assertThat(puller.getNextPullDelayMs()).isEqualTo(4000L);
        fail.set(false);
        var zero = sample(0, 0, 0, 0);
        result.set(zero);
        puller.pull();
        assertThat(puller.lastSample()).contains(zero);
        assertThat(puller.isAvailable()).isTrue();
        assertThat(puller.getConsecutiveFailures()).isZero();
        assertThat(puller.getNextPullDelayMs()).isEqualTo(1000L);
    }

    @Test
    void staleAgeIsMonotonicAndIndependentOfWallClock() {
        var ticker = new AtomicLong();
        var clock = Clock.fixed(Instant.ofEpochMilli(123_456), ZoneOffset.UTC);
        var puller = new NativeMetricsPuller(() -> sample(0, 0, 0, 0), 1000L, clock, ticker::get);
        puller.pull();
        assertThat(puller.lastSuccessEpochMillis()).hasValue(123_456);
        assertThat(puller.sampleAgeSeconds()).hasValue(0);
        ticker.set(TimeUnit.SECONDS.toNanos(3));
        assertThat(puller.isStale()).isFalse();
        assertThat(puller.sampleAgeSeconds()).hasValue(3);
        ticker.incrementAndGet();
        assertThat(puller.isStale()).isTrue();
        assertThat(puller.isAvailable()).isFalse();
    }

    @Test
    void delaySaturatesEvenAfterMoreThanAWordOfFailures() {
        var puller = new NativeMetricsPuller(() -> null, 1000L);
        for (int i = 1; i <= 100; i++) {
            puller.pull();
        }
        assertThat(puller.getConsecutiveFailures()).isEqualTo(100);
        assertThat(puller.getNextPullDelayMs()).isEqualTo(60_000L);
    }
}
