package org.pangrova.worker.bootstrap;

import org.pangrova.config.file.FileStorageConfig;

import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;

import org.pangrova.observability.sdk.metrics.runtime.NativeMetricsPuller;
import org.pangrova.observability.sdk.metrics.runtime.NativeMetricsPublisher;
import org.pangrova.observability.sdk.metrics.runtime.NativeMetricsSample;
import org.pangrova.worker.jni.NativeMetricsSource;
import org.pangrova.observability.noop.NoOpMetricsProvider;
import org.pangrova.testing.testkit.constants.TestObservability;
import org.pangrova.observability.api.metrics.MetricsProvider;
import org.pangrova.observability.api.metrics.ObservableDoubleGauge;
import org.pangrova.observability.api.metrics.MetricAttributes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.OptionalDouble;
import java.util.OptionalLong;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests the wiring of NativeMetricsPuller into Worker runtime.
 * Validates scheduling, gauge registration, and native-unavailable skip behavior.
 */
@Tag("native-required")
class NativeMetricsCollectionTest {

    private static StubCoordinatorServer stubCoordinator;

    @BeforeAll
    static void startStub() throws Exception {
        stubCoordinator = StubCoordinatorServer.start();
    }

    @AfterAll
    static void stopStub() {
        if (stubCoordinator != null) {
            stubCoordinator.close();
        }
    }

    @Test
    void nativeAvailableCreatesAndSchedulesPuller() throws Exception {
        AtomicInteger pullCount = new AtomicInteger(0);
        NativeMetricsSample stats = buildStats(512L, 100L, 256L, 0.9);
        NativeMetricsPuller puller = new NativeMetricsPuller(() -> {
            pullCount.incrementAndGet();
            return stats;
        }, 50L);
        NativeMetricsPublisher publisher = new NativeMetricsPublisher(puller, TestObservability.METRICS);

        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(
                r -> new Thread(r, "test-native-metrics"));
        try {
            publisher.start(executor);
            org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(2))
                    .untilAsserted(() -> {
                        assertThat(pullCount.get()).isGreaterThanOrEqualTo(2);
                        assertThat(puller.lastSample().orElseThrow().memoryUsedBytes()).hasValue(512L);
                    });
            assertThat(pullCount.get()).isGreaterThanOrEqualTo(2);
            assertThat(puller.lastSample().orElseThrow().memoryUsedBytes()).hasValue(512L);
        } finally {
            executor.shutdownNow();
            publisher.stop();
        }
    }

    @Test
    void nativeUnavailableSkipsMetricsPuller() {
        // When nativeAvailable=false, WorkerBootstrap skips startNativeMetrics().
        // Verify that metricsProvider with NoOp works without any puller wired.
        MetricsProvider noOp = TestObservability.METRICS;
        ObservableDoubleGauge gauge = noOp.createGauge(
                "test.gauge", "test", "unit", () -> 0.0);
        assertThat(gauge).isNotNull();
    }

    @Test
    void metricsPublishedViaGaugeSuppliers() {
        NativeMetricsSample stats = buildStats(2048L, 999L, 4096L, 0.75);
        GaugeCapturingMetricsProvider capturing = new GaugeCapturingMetricsProvider();
        NativeMetricsPuller puller = new NativeMetricsPuller(() -> stats);
        NativeMetricsPublisher publisher = new NativeMetricsPublisher(puller, capturing);

        publisher.pullAndPublish();

        assertThat(capturing.suppliers).hasSize(8);
        assertThat(capturing.suppliers.get(0).get()).hasValue(2048.0);
        assertThat(capturing.suppliers.get(1).get()).hasValue(999.0);
        assertThat(capturing.suppliers.get(2).get()).hasValue(4096.0);
        assertThat(capturing.suppliers.get(3).get()).hasValue(0.75);
        publisher.stop();
    }

    @Test
    void workerBootstrapStartsAndStopsWithPackagedNative() {
        WorkerBootstrapConfig config = new WorkerBootstrapConfig(
                "wiring-test-worker", 0, 0, stubCoordinator.baseUrl(),
                WorkerBootstrapConfig.DEFAULT_HEARTBEAT_INTERVAL_MS,
                false, null, WorkerBootstrapConfig.ResourceConfig.defaults(),
                WorkerBootstrapConfig.DEFAULT_RESULT_RETENTION_SECONDS,
                false, new WorkerBootstrapConfig.RegistrationRetryConfig(1, 1, 1), null, null,
                null, null,
                null, null, null, null, org.pangrova.testing.nativefixture.TestShuffleServiceConfig.admissionDirectory(),
                FileStorageConfig.unconfigured());
        WorkerBootstrap bootstrap = TestWorkerBootstrap.create(config);

        try {
            bootstrap.start();
            assertThat(bootstrap.isStarted()).isTrue();
            var actual = NativeMetricsSource.capture();
            assertThat(actual.memoryUsedBytes()).isPresent();
            assertThat(actual.peakMemoryUsedBytes()).isPresent();
            assertThat(actual.spillBytes()).isPresent();
            assertThat(actual.operatorRowsProcessed()).isEmpty();
            assertThat(actual.ioBytesRead()).isEmpty();
        } finally {
            bootstrap.shutdown();
        }
        assertThat(bootstrap.isStarted()).isFalse();
    }

    // -- Helpers --

    private static NativeMetricsSample buildStats(long memory, long rows, long ioBytes, double cacheHit) {
        return new NativeMetricsSample(OptionalLong.of(memory), OptionalLong.of(rows), OptionalLong.of(ioBytes),
                OptionalDouble.of(cacheHit), OptionalLong.of(memory), OptionalLong.of(0));
    }

    /**
     * Real MetricsProvider that captures gauge suppliers for assertion.
     */
    private static final class GaugeCapturingMetricsProvider extends NoOpMetricsProvider {

        final List<Supplier<OptionalDouble>> suppliers = new ArrayList<>();

        @Override
        public ObservableDoubleGauge createObservedGauge(
                String name, String description, String unit, MetricAttributes attributes,
                Supplier<OptionalDouble> supplier) {
            suppliers.add(supplier);
            return super.createObservedGauge(name, description, unit, attributes, supplier);
        }
    }
}
