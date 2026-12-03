package org.pangrova.streaming.maintenance;

import org.pangrova.streaming.maintenance.enums.MaintenanceOutcome;
import java.util.Objects;
import java.util.OptionalLong;

/** Shared invariants for explicitly reported maintenance counts and sizes. */
final class MaintenanceMetrics {
    private MaintenanceMetrics() {}

    static void requireNonNegative(OptionalLong value) {
        Objects.requireNonNull(value, "metric");
        if (value.isPresent() && value.getAsLong() < 0) {
            throw new IllegalArgumentException("A reported maintenance metric cannot be negative");
        }
    }

    static void requireForOutcome(MaintenanceOutcome outcome, OptionalLong... metrics) {
        Objects.requireNonNull(outcome, "outcome");
        for (OptionalLong metric : metrics) {
            requireNonNegative(metric);
            if (outcome == MaintenanceOutcome.SKIPPED && metric.isPresent()) {
                throw new IllegalArgumentException("A skipped operation cannot report work metrics");
            }
        }
    }
}
