package org.pangrova.worker.jni;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.observability.sdk.metrics.runtime.NativeMetricsSample;
import org.pangrova.protocol.v2.MemorySnapshot;
import org.pangrova.protocol.v2.NativeMetricsSnapshot;

import java.util.OptionalDouble;
import java.util.OptionalLong;

/** Worker owns the Native protocol translation; the observability SDK only receives typed measurements. */
public final class NativeMetricsSource {
    private static final double UNSIGNED_LONG_HIGH_BIT = 0x1.0p63;

    private NativeMetricsSource() {}

    /** Observe the current process-wide Native metrics and memory, using only canonical Native messages. */
    public static NativeMetricsSample capture() {
        byte[] response = NativeRuntime.nativeCommand(0, NativeCommandBuilder.getMetrics());
        return decode(response, NativeRuntime.nativeGetMemorySnapshot());
    }

    static NativeMetricsSample decode(byte[] response, byte[] memory) {
        try {
            var envelope = NativeCommandBuilder.requireSuccess(response, "Native GET_METRICS");
            if (!envelope.hasPayload() || !envelope.getPayload().is(NativeMetricsSnapshot.class)) {
                throw new IllegalStateException("Native GET_METRICS did not return its declared metrics message");
            }
            var metrics = envelope.getPayload().unpack(NativeMetricsSnapshot.class);
            if (metrics.getSchemaVersion() != 1) {
                throw new IllegalStateException("Unsupported Native metrics schema: " + metrics.getSchemaVersion());
            }
            var memorySnapshot = memory == null ? null : MemorySnapshot.parseFrom(memory);
            var present = memorySnapshot != null;
            var current = present ? OptionalLong.of(memorySnapshot.getCurrentUsedBytes()) : OptionalLong.empty();
            var peak = OptionalLong.empty();
            var spill = OptionalLong.empty();
            if (present) {
                peak = OptionalLong.of(memorySnapshot.getPeakUsedBytes());
                spill = OptionalLong.of(memorySnapshot.getSpillBytes());
            } else if (metrics.hasResourceUsage()) {
                peak = OptionalLong.of(metrics.getResourceUsage().getPeakNativeMemoryBytes());
                spill = OptionalLong.of(metrics.getResourceUsage().getSpillBytes());
            }
            var cacheHit = observedCacheReuseRatio(metrics);
            // Current GET_METRICS producer does not populate rows_processed or bytes_read. The
            // fields are implicit-presence proto3 scalars: zero cannot establish an observation.
            return new NativeMetricsSample(current, OptionalLong.empty(), OptionalLong.empty(), cacheHit, peak, spill);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("Native metrics returned an undecodable message", e);
        }
    }

    /** Ratio of the Native RAM reuse/new-entry counters, not a prefetch hit rate. */
    private static OptionalDouble observedCacheReuseRatio(NativeMetricsSnapshot metrics) {
        if (!metrics.hasCache()) {
            return OptionalDouble.empty();
        }
        var cache = metrics.getCache();
        long hits = cache.getRamHits();
        long misses = cache.getRamMisses();
        if (hits == 0 && misses == 0) {
            return OptionalDouble.empty();
        }
        // The generated uint64 values use signed Java long storage. Convert each
        // count independently, avoiding integer overflow when summing counters.
        double hitCount = unsignedCounter(hits);
        double missCount = unsignedCounter(misses);
        return OptionalDouble.of(hitCount / (hitCount + missCount));
    }

    private static double unsignedCounter(long value) {
        return value >= 0 ? (double) value : (double) (value & Long.MAX_VALUE) + UNSIGNED_LONG_HIGH_BIT;
    }
}
