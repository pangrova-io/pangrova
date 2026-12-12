package org.pangrova.observability.sdk.metrics.runtime;

import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import org.junit.jupiter.api.Test;
import org.pangrova.observability.sdk.metrics.otel.OtelMetricsProvider;
import org.pangrova.observability.noop.NoOpMetricsProvider;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.OptionalDouble;
import java.util.OptionalLong;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

class NativeMetricsPublisherTest {
    private static final String PREFIX = "pangrova.native.";

    @Test
    void exportedMeasurementsDistinguishAbsentStaleAndActualZero() {
        var reader = InMemoryMetricReader.create();
        var ticker = new AtomicLong();
        var clock = Clock.fixed(Instant.ofEpochSecond(100), ZoneOffset.UTC);
        var values = new AtomicReference<NativeMetricsSample>();
        var puller = new NativeMetricsPuller(values::get, 1000L, clock, ticker::get);
        try (var sdk = SdkMeterProvider.builder().registerMetricReader(reader).build()) {
            var publisher = new NativeMetricsPublisher(puller, new OtelMetricsProvider(sdk.get("native")));
            try {
                Map<String, Double> before = measurements(reader);
                assertThat(before).containsEntry("sample_available", 0.0).containsEntry("sample_stale", 1.0)
                        .doesNotContainKeys("memory_used_bytes", "last_success_epoch_seconds", "sample_age_seconds");
                var sample = new NativeMetricsSample(OptionalLong.of(20), OptionalLong.empty(),
                        OptionalLong.empty(), OptionalDouble.of(0.5), OptionalLong.of(30), OptionalLong.of(0));
                values.set(sample);
                publisher.pullAndPublish();
                assertThat(measurements(reader)).containsEntry("memory_used_bytes", 20.0)
                        .containsEntry("peak_memory_used_bytes", 30.0).containsEntry("spill_bytes", 0.0)
                        .containsEntry("cache_hit_ratio", 0.5).containsEntry("sample_available", 1.0)
                        .containsEntry("sample_stale", 0.0).containsEntry("last_success_epoch_seconds", 100.0)
                        .doesNotContainKeys("operator_rows_processed", "io_bytes_read");
                values.set(null);
                ticker.set(TimeUnit.SECONDS.toNanos(4));
                publisher.pullAndPublish();
                assertThat(measurements(reader)).containsEntry("memory_used_bytes", 20.0)
                        .containsEntry("sample_available", 0.0).containsEntry("sample_stale", 1.0)
                        .containsEntry("sample_age_seconds", 4.0).containsEntry("consecutive_failures", 1.0);
                values.set(NativeMetricsPullerTest.sample(0, 0, 0, 0));
                publisher.pullAndPublish();
                assertThat(measurements(reader)).containsEntry("memory_used_bytes", 0.0)
                        .containsEntry("operator_rows_processed", 0.0).containsEntry("io_bytes_read", 0.0)
                        .containsEntry("sample_stale", 0.0).containsEntry("sample_available", 1.0)
                        .containsEntry("consecutive_failures", 0.0);
            } finally {
                publisher.stop();
            }
            assertThat(reader.collectAllMetrics()).isEmpty();
        }
    }

    @Test
    void realScheduledExecutorReschedulesAndRetainsOwner() throws InterruptedException {
        var calls = new AtomicLong();
        var delays = new CopyOnWriteArrayList<Long>();
        var scheduled = new CountDownLatch(3);
        var puller = new NativeMetricsPuller(() -> {
            long current = calls.incrementAndGet();
            return current == 1 ? null : NativeMetricsPullerTest.sample(1, 0, 0, 0);
        }, 5);
        var publisher = new NativeMetricsPublisher(puller, new NoOpMetricsProvider());
        var executor = new ScheduledThreadPoolExecutor(1) {
            @Override
            public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
                delays.add(unit.toMillis(delay));
                var future = super.schedule(command, delay, unit);
                scheduled.countDown();
                return future;
            }
        };
        try {
            publisher.start(executor);
            assertThat(scheduled.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(java.util.List.copyOf(delays).subList(0, 3)).containsExactly(0L, 10L, 5L);
            assertThat(calls.get()).isGreaterThanOrEqualTo(2);
            assertThat(puller.lastSample()).isPresent();
            publisher.stop();
            assertThat(executor.isShutdown()).isFalse();
        } finally {
            publisher.stop();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void stopCancelsPendingPullBeforeAnotherPublisherUsesTheSameExecutor() throws Exception {
        var reader = InMemoryMetricReader.create();
        var executor = new ScheduledThreadPoolExecutor(1);
        executor.setRemoveOnCancelPolicy(true);
        try (var sdk = SdkMeterProvider.builder().registerMetricReader(reader).build()) {
            var provider = new OtelMetricsProvider(sdk.get("native"));
            for (int cycle = 0; cycle < 2; cycle++) {
                var observed = new CountDownLatch(1);
                var puller = new NativeMetricsPuller(() -> {
                    observed.countDown();
                    return NativeMetricsPullerTest.sample(1, 0, 0, 0);
                }, TimeUnit.HOURS.toMillis(1));
                var publisher = new NativeMetricsPublisher(puller, provider);
                try {
                    publisher.start(executor);
                    assertThat(observed.await(5, TimeUnit.SECONDS)).isTrue();
                    // The first pull must finish registering its delayed successor before stop.
                    executor.submit(() -> {}).get(5, TimeUnit.SECONDS);
                    assertThat(executor.getQueue()).hasSize(1);
                    assertThat(measurements(reader)).containsEntry("sample_available", 1.0);
                } finally {
                    publisher.stop();
                }
                assertThat(executor.getQueue()).isEmpty();
                assertThat(reader.collectAllMetrics()).isEmpty();
            }
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static Map<String, Double> measurements(InMemoryMetricReader reader) {
        return reader.collectAllMetrics().stream().collect(Collectors.toMap(
                metric -> metric.getName().substring(PREFIX.length()),
                metric -> metric.getDoubleGaugeData().getPoints().iterator().next().getValue()));
    }
}
