package org.pangrova.query.runtime;

import org.junit.jupiter.api.Test;
import org.pangrova.observability.api.metrics.DoubleHistogram;
import org.pangrova.observability.api.metrics.LongCounter;
import org.pangrova.observability.api.metrics.LongUpDownCounter;
import org.pangrova.observability.api.metrics.MetricAttributes;
import org.pangrova.observability.api.metrics.MetricsProvider;
import org.pangrova.observability.api.metrics.ObservableDoubleGauge;
import org.pangrova.query.lifecycle.QueryStateMachine;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * Proves the running observation is paired exactly once per accepted query.
 *
 * <p>The increment happens on the submission path and the decrement on the single logical
 * terminal publication, so an unpaired increment or decrement would be permanent drift.</p>
 */
class QueryLifecycleRunningObservationTest {
    private static final String RUNNING = "pangrova.coordinator.queries.running";
    private static final String DURATION = "pangrova.coordinator.query.duration";

    @Test
    void acceptedQueryPairsItsIncrementWithExactlyOneTerminalObservation() {
        var provider = new AttributeRecordingProvider();
        var clock = new AtomicLong(1_000L);
        var metrics = new QueryLifecycleMetrics(provider, clock::get);
        var state = new QueryStateMachine();
        state.setTenantId("tenant-a");

        metrics.observeRunningStart(state);
        assertThat(provider.upDown(RUNNING)).isOne();

        clock.set(1_000L + TimeUnit.MILLISECONDS.toNanos(250));
        metrics.observeTerminal(state);
        metrics.observeTerminal(state);

        assertThat(provider.upDown(RUNNING)).isZero();
        assertThat(provider.durations(DURATION)).containsExactly(0.25);
        assertThat(provider.upDownAttributes(RUNNING))
                .containsExactly(MetricAttributes.of("tenant_id", "tenant-a"),
                        MetricAttributes.of("tenant_id", "tenant-a"));
    }

    @Test
    void terminalPublishedBeforeTheClaimLeavesNoUnpairedIncrement() {
        var provider = new AttributeRecordingProvider();
        var metrics = new QueryLifecycleMetrics(provider, new AtomicLong()::get);
        var state = new QueryStateMachine();
        state.setTenantId("tenant-a");
        state.claimTerminalEffects();

        metrics.observeRunningStart(state);
        metrics.observeTerminal(state);

        assertThat(provider.upDown(RUNNING)).isZero();
        assertThat(provider.durations(DURATION)).isEmpty();
    }

    @Test
    void providerWithoutDimensionalSupportReleasesTheClaimSoTheTerminalRecordsNothing() {
        var provider = new PlainOnlyProvider();
        var metrics = new QueryLifecycleMetrics(provider, new AtomicLong()::get);
        var state = new QueryStateMachine();
        state.setTenantId("tenant-a");

        metrics.observeRunningStart(state);
        metrics.observeTerminal(state);

        assertThat(provider.upDown(RUNNING)).isZero();
        assertThat(provider.durations(DURATION)).isEmpty();
    }

    @Test
    void queryWithoutTenantRecordsOnThePlainInstrument() {
        var provider = new PlainOnlyProvider();
        var clock = new AtomicLong(0L);
        var metrics = new QueryLifecycleMetrics(provider, clock::get);
        var state = new QueryStateMachine();

        metrics.observeRunningStart(state);
        clock.set(TimeUnit.SECONDS.toNanos(2));
        metrics.observeTerminal(state);

        assertThat(provider.upDown(RUNNING)).isZero();
        assertThat(provider.durations(DURATION)).containsExactly(2.0);
    }

    @Test
    void terminalWithoutAClaimRecordsNothing() {
        var provider = new AttributeRecordingProvider();
        var metrics = new QueryLifecycleMetrics(provider, new AtomicLong()::get);

        metrics.observeTerminal(new QueryStateMachine());

        assertThat(provider.upDown(RUNNING)).isZero();
        assertThat(provider.durations(DURATION)).isEmpty();
    }

    @Test
    void nullProviderIsANoOp() {
        var metrics = new QueryLifecycleMetrics(null, new AtomicLong()::get);
        var state = new QueryStateMachine();
        state.setTenantId("tenant-a");

        assertThatCode(() -> {
            metrics.observeRunningStart(state);
            metrics.observeTerminal(state);
        }).doesNotThrowAnyException();
    }

    /** Records both plain and dimensional recordings so attribute pairing is observable. */
    private static final class AttributeRecordingProvider implements MetricsProvider {
        private final ConcurrentHashMap<String, AtomicLong> upDownCounters = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, ConcurrentLinkedQueue<Double>> histograms =
                new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, ConcurrentLinkedQueue<MetricAttributes>> upDownAttributes =
                new ConcurrentHashMap<>();

        long upDown(String name) {
            AtomicLong value = upDownCounters.get(name);
            return value == null ? 0L : value.get();
        }

        List<Double> durations(String name) {
            return List.copyOf(histograms.getOrDefault(name, new ConcurrentLinkedQueue<>()));
        }

        List<MetricAttributes> upDownAttributes(String name) {
            return List.copyOf(upDownAttributes.getOrDefault(name, new ConcurrentLinkedQueue<>()));
        }

        @Override
        public LongCounter createCounter(String name, String description, String unit) {
            return value -> { };
        }

        @Override
        public LongUpDownCounter createUpDownCounter(String name, String description, String unit) {
            AtomicLong total = upDownCounters.computeIfAbsent(name, ignored -> new AtomicLong());
            ConcurrentLinkedQueue<MetricAttributes> attributes =
                    upDownAttributes.computeIfAbsent(name, ignored -> new ConcurrentLinkedQueue<>());
            return new LongUpDownCounter() {
                @Override
                public void add(long value) {
                    total.addAndGet(value);
                }

                @Override
                public void add(long value, MetricAttributes recorded) {
                    total.addAndGet(value);
                    attributes.add(recorded);
                }
            };
        }

        @Override
        public DoubleHistogram createHistogram(String name, String description, String unit,
                                               List<Double> boundaries) {
            ConcurrentLinkedQueue<Double> values =
                    histograms.computeIfAbsent(name, ignored -> new ConcurrentLinkedQueue<>());
            return new DoubleHistogram() {
                @Override
                public void record(double value) {
                    values.add(value);
                }

                @Override
                public void record(double value, MetricAttributes attributes) {
                    values.add(value);
                }
            };
        }

        @Override
        public ObservableDoubleGauge createGauge(String name, String description, String unit,
                                                 Supplier<Double> supplier) {
            return () -> { };
        }
    }

    /** Implements only the plain methods, so dimensional recording inherits the throwing default. */
    private static final class PlainOnlyProvider implements MetricsProvider {
        private final ConcurrentHashMap<String, AtomicLong> upDownCounters = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, ConcurrentLinkedQueue<Double>> histograms =
                new ConcurrentHashMap<>();

        long upDown(String name) {
            AtomicLong value = upDownCounters.get(name);
            return value == null ? 0L : value.get();
        }

        List<Double> durations(String name) {
            return List.copyOf(histograms.getOrDefault(name, new ConcurrentLinkedQueue<>()));
        }

        @Override
        public LongCounter createCounter(String name, String description, String unit) {
            return value -> { };
        }

        @Override
        public LongUpDownCounter createUpDownCounter(String name, String description, String unit) {
            return upDownCounters.computeIfAbsent(name, ignored -> new AtomicLong())::addAndGet;
        }

        @Override
        public DoubleHistogram createHistogram(String name, String description, String unit,
                                               List<Double> boundaries) {
            return value -> histograms.computeIfAbsent(name, ignored -> new ConcurrentLinkedQueue<>()).add(value);
        }

        @Override
        public ObservableDoubleGauge createGauge(String name, String description, String unit,
                                                 Supplier<Double> supplier) {
            return () -> { };
        }
    }
}
