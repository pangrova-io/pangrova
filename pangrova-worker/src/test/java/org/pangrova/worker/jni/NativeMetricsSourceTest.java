package org.pangrova.worker.jni;

import com.google.protobuf.Any;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import org.junit.jupiter.api.Test;
import org.pangrova.observability.sdk.metrics.otel.OtelMetricsProvider;
import org.pangrova.observability.sdk.metrics.runtime.NativeMetricsPublisher;
import org.pangrova.observability.sdk.metrics.runtime.NativeMetricsPuller;
import org.pangrova.protocol.v2.CacheMetrics;
import org.pangrova.protocol.v2.MemorySnapshot;
import org.pangrova.protocol.v2.NativeMetricsSnapshot;
import org.pangrova.protocol.v2.ResourceUsage;
import org.pangrova.protocol.v2.RuntimeCommandResponse;

import java.util.OptionalDouble;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Native producer wire fixture, using the generated canonical messages rather than a legacy struct layout. */
class NativeMetricsSourceTest {
    @Test
    void canonicalGetMetricsAndMemorySnapshotPreserveRealValues() {
        var stats = NativeMetricsSnapshot.newBuilder().setSchemaVersion(1)
                .setResourceUsage(ResourceUsage.newBuilder().setPeakNativeMemoryBytes(900).setSpillBytes(100))
                .setCache(CacheMetrics.newBuilder().setRamHits(1).setRamMisses(3)
                        .setPrefetchHitRate(0.9)).build();
        var memory = MemorySnapshot.newBuilder().setCurrentUsedBytes(200).setPeakUsedBytes(901)
                .setSpillBytes(101).build();
        var sample = NativeMetricsSource.decode(response(stats), memory.toByteArray());
        assertThat(sample.memoryUsedBytes()).hasValue(200);
        assertThat(sample.peakMemoryUsedBytes()).hasValue(901);
        assertThat(sample.spillBytes()).hasValue(101);
        assertThat(sample.cacheHitRatio()).hasValue(0.25);
        assertThat(sample.operatorRowsProcessed()).isEmpty();
        assertThat(sample.ioBytesRead()).isEmpty();
    }

    @Test
    void zeroMemoryIsObservedButEmptyCacheHasNoReuseRatio() {
        var withCache = NativeMetricsSnapshot.newBuilder().setSchemaVersion(1)
                .setCache(CacheMetrics.getDefaultInstance()).build();
        var zero = NativeMetricsSource.decode(response(withCache), MemorySnapshot.getDefaultInstance().toByteArray());
        assertThat(zero.memoryUsedBytes()).hasValue(0);
        assertThat(zero.peakMemoryUsedBytes()).hasValue(0);
        assertThat(zero.spillBytes()).hasValue(0);
        assertThat(zero.cacheHitRatio()).isEmpty();

        var missing = NativeMetricsSource.decode(response(
                NativeMetricsSnapshot.newBuilder().setSchemaVersion(1).build()), null);
        assertThat(missing.hasMeasurements()).isFalse();
    }

    @Test
    void legacyPrefetchAloneIsNotAReuseObservation() {
        var stats = NativeMetricsSnapshot.newBuilder().setSchemaVersion(1)
                .setCache(CacheMetrics.newBuilder().setPrefetchHitRate(0.8)).build();
        assertThat(NativeMetricsSource.decode(response(stats), null).cacheHitRatio()).isEmpty();
    }

    @Test
    void observedHitsAndMissesDistinguishRealZeroFromNoObservation() {
        assertThat(reuseRatio(0, 10)).hasValue(0.0);
        assertThat(reuseRatio(10, 0)).hasValue(1.0);
        assertThat(reuseRatio(1, 3)).hasValue(0.25);
        assertThat(reuseRatio(Long.MAX_VALUE, Long.MAX_VALUE)).hasValue(0.5);
        // Generated uint64 values preserve the same unsigned counter bits.
        assertThat(reuseRatio(-1L, -1L)).hasValue(0.5);
    }

    private static OptionalDouble reuseRatio(long hits, long misses) {
        var stats = NativeMetricsSnapshot.newBuilder().setSchemaVersion(1)
                .setCache(CacheMetrics.newBuilder().setRamHits(hits).setRamMisses(misses)).build();
        return NativeMetricsSource.decode(response(stats), null).cacheHitRatio();
    }

    @Test
    void actualResourceObservationCanProvidePeakAndSpillWithoutCurrentMemory() {
        var stats = NativeMetricsSnapshot.newBuilder().setSchemaVersion(1)
                .setResourceUsage(ResourceUsage.newBuilder().setPeakNativeMemoryBytes(40)).build();
        var sample = NativeMetricsSource.decode(response(stats), null);
        assertThat(sample.memoryUsedBytes()).isEmpty();
        assertThat(sample.peakMemoryUsedBytes()).hasValue(40);
        assertThat(sample.spillBytes()).hasValue(0);
        assertThat(sample.cacheHitRatio()).isEmpty();
    }

    @Test
    void canonicalCommandWireBecomesActualOtelMeasurementsWithoutInventedRows() {
        var stats = NativeMetricsSnapshot.newBuilder().setSchemaVersion(1)
                .setCache(CacheMetrics.newBuilder().setRamHits(3).setRamMisses(1)
                        .setPrefetchHitRate(0.1)).build();
        var memory = MemorySnapshot.newBuilder().setCurrentUsedBytes(100).setPeakUsedBytes(200).build();
        var reader = InMemoryMetricReader.create();
        try (var sdk = SdkMeterProvider.builder().registerMetricReader(reader).build()) {
            var puller = new NativeMetricsPuller(() -> NativeMetricsSource.decode(
                    response(stats), memory.toByteArray()));
            var publisher = new NativeMetricsPublisher(puller, new OtelMetricsProvider(sdk.get("worker")));
            try {
                publisher.pullAndPublish();
                var metrics = reader.collectAllMetrics().stream().collect(Collectors.toMap(
                        metric -> metric.getName(),
                        metric -> metric.getDoubleGaugeData().getPoints().iterator().next().getValue()));
                assertThat(metrics).containsEntry("pangrova.native.memory_used_bytes", 100.0)
                        .containsEntry("pangrova.native.peak_memory_used_bytes", 200.0)
                        .containsEntry("pangrova.native.cache_hit_ratio", 0.75)
                        .containsEntry("pangrova.native.spill_bytes", 0.0)
                        .containsEntry("pangrova.native.sample_available", 1.0)
                        .doesNotContainKeys("pangrova.native.operator_rows_processed", "pangrova.native.io_bytes_read");
            } finally {
                publisher.stop();
            }
            assertThat(reader.collectAllMetrics()).isEmpty();
        }
    }

    @Test
    void otelOmitsUnobservedCacheRatioButPublishesGenuineZero() {
        var cache = CacheMetrics.newBuilder().setPrefetchHitRate(0.75).build();
        var stats = new AtomicReference<>(
                NativeMetricsSnapshot.newBuilder().setSchemaVersion(1).setCache(cache).build());
        var memory = MemorySnapshot.newBuilder().setCurrentUsedBytes(100).build();
        var reader = InMemoryMetricReader.create();
        try (var sdk = SdkMeterProvider.builder().registerMetricReader(reader).build()) {
            var puller = new NativeMetricsPuller(() -> NativeMetricsSource.decode(
                    response(stats.get()), memory.toByteArray()));
            var publisher = new NativeMetricsPublisher(puller, new OtelMetricsProvider(sdk.get("worker")));
            try {
                publisher.pullAndPublish();
                assertThat(reader.collectAllMetrics()).extracting(metric -> metric.getName())
                        .doesNotContain("pangrova.native.cache_hit_ratio");
                stats.set(stats.get().toBuilder().setCache(cache.toBuilder().setRamMisses(10)).build());
                publisher.pullAndPublish();
                var ratio = reader.collectAllMetrics().stream()
                        .filter(metric -> metric.getName().equals("pangrova.native.cache_hit_ratio"))
                        .findFirst().orElseThrow();
                assertThat(ratio.getDoubleGaugeData().getPoints().iterator().next().getValue()).isEqualTo(0.0);
            } finally {
                publisher.stop();
            }
        }
    }

    private static byte[] response(NativeMetricsSnapshot snapshot) {
        return RuntimeCommandResponse.newBuilder().setSuccess(true).setPayload(Any.pack(snapshot))
                .build().toByteArray();
    }
}
