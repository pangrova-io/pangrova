package org.pangrova.coordinator.coordination;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import org.pangrova.observability.api.metrics.DoubleHistogram;
import org.pangrova.observability.api.metrics.LongCounter;
import org.pangrova.observability.api.metrics.LongUpDownCounter;
import org.pangrova.observability.api.metrics.MetricAttributes;
import org.pangrova.observability.api.metrics.MetricsProvider;
import org.pangrova.observability.api.metrics.ObservableDoubleGauge;

/**
 * In-memory MetricsProvider that records values for test assertions.
 * Supports counters (with and without attributes) and gauge supplier capture.
 */
public final class RecordingMetricsProvider implements MetricsProvider {
    private final ConcurrentHashMap<String, AtomicLong> counters = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> attrCounters = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Supplier<Double>> gauges = new ConcurrentHashMap<>();

    public long counter(String name) {
        AtomicLong v = counters.get(name);
        return v == null ? 0L : v.get();
    }

    public long counterWithAttr(String name, String attrKey, String attrValue) {
        AtomicLong v = attrCounters.get(name + ":" + attrKey + "=" + attrValue);
        return v == null ? 0L : v.get();
    }

    Supplier<Double> gaugeSupplier(String name) {
        return gauges.get(name);
    }

    @Override
    public LongCounter createCounter(String name, String description, String unit) {
        AtomicLong v = counters.computeIfAbsent(name, k -> new AtomicLong());
        return new LongCounter() {
            @Override
            public void add(long value) {
                v.addAndGet(value);
            }

            @Override
            public void add(long value, MetricAttributes attributes) {
                v.addAndGet(value);
                // Also track by attribute
                for (var entry : attributes.asMap().entrySet()) {
                    String key = name + ":" + entry.getKey() + "=" + entry.getValue();
                    attrCounters.computeIfAbsent(key, k -> new AtomicLong()).addAndGet(value);
                }
            }
        };
    }

    @Override
    public LongUpDownCounter createUpDownCounter(String name, String description, String unit) {
        AtomicLong v = counters.computeIfAbsent(name, k -> new AtomicLong());
        return v::addAndGet;
    }

    @Override
    public DoubleHistogram createHistogram(String name, String description,
                                           String unit, List<Double> boundaries) {
        return value -> {};
    }

    @Override
    public ObservableDoubleGauge createGauge(String name, String description,
                                             String unit, Supplier<Double> supplier) {
        gauges.put(name, supplier);
        return () -> gauges.remove(name, supplier);
    }
}
