package org.pangrova.materialization.api.domain;

import java.time.Duration;
import java.time.Instant;

/**
 * Freshness target of a scheduled materialization.
 *
 * <p>Target lag is a staleness objective, not a refresh interval. Manual
 * objects have no target lag at all; the ambiguous {@code PT0S} convention is
 * rejected.</p>
 *
 * @param value positive whole-millisecond freshness target
 */
public record TargetLag(Duration value) {

    private static final Duration MAX_TARGET_LAG = Duration.ofDays(365);

    public TargetLag {
        if (value == null) {
            throw new IllegalArgumentException("target lag must not be null");
        }
        if (value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException("target lag must be positive");
        }
        if (value.compareTo(MAX_TARGET_LAG) > 0) {
            throw new IllegalArgumentException("target lag must not exceed 365 days");
        }
        if (!value.equals(Duration.ofMillis(value.toMillis()))) {
            throw new IllegalArgumentException("target lag must be an exact whole number of milliseconds");
        }
    }

    /**
     * Returns the instant by which a refresh started at {@code now} must have completed.
     *
     * @param now start instant
     * @return freshness deadline
     */
    public Instant deadlineFrom(Instant now) {
        return now.plus(value);
    }
}
