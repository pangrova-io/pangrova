package org.pangrova.observability.sdk.metrics.runtime;

import java.util.Objects;
import java.util.OptionalDouble;
import java.util.OptionalLong;

/** Immutable, protocol-independent Native measurements; absence is not a zero observation. */
public record NativeMetricsSample(
        OptionalLong memoryUsedBytes,
        OptionalLong operatorRowsProcessed,
        OptionalLong ioBytesRead,
        OptionalDouble cacheHitRatio,
        OptionalLong peakMemoryUsedBytes,
        OptionalLong spillBytes) {

    public NativeMetricsSample {
        requireNonNegative(memoryUsedBytes);
        requireNonNegative(operatorRowsProcessed);
        requireNonNegative(ioBytesRead);
        requireNonNegative(peakMemoryUsedBytes);
        requireNonNegative(spillBytes);
        Objects.requireNonNull(cacheHitRatio);
        if (cacheHitRatio.isPresent()) {
            double ratio = cacheHitRatio.getAsDouble();
            if (!Double.isFinite(ratio) || ratio < 0 || ratio > 1) {
                throw new IllegalArgumentException("Invalid Native cache hit ratio");
            }
        }
    }

    /** A successfully decoded envelope without measurements is not a successful observation. */
    public boolean hasMeasurements() {
        return memoryUsedBytes.isPresent() || operatorRowsProcessed.isPresent() || ioBytesRead.isPresent()
                || cacheHitRatio.isPresent() || peakMemoryUsedBytes.isPresent() || spillBytes.isPresent();
    }

    private static void requireNonNegative(OptionalLong value) {
        Objects.requireNonNull(value);
        if (value.isPresent() && value.getAsLong() < 0) {
            throw new IllegalArgumentException("Invalid negative Native metric");
        }
    }
}
