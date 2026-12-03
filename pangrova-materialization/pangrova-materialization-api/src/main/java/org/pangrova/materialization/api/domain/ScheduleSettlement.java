package org.pangrova.materialization.api.domain;

import java.time.Duration;
import java.time.Instant;

/** The result of one claimed refresh, to be applied only by its still-live lease. */
public sealed interface ScheduleSettlement {

    Schedule apply(Schedule current, Instant now);

    record Success() implements ScheduleSettlement {
        @Override
        public Schedule apply(Schedule current, Instant now) {
            return current.recordSuccess(now);
        }
    }

    record Deferred(Duration delay) implements ScheduleSettlement {
        public Deferred {
            requireDelay(delay);
        }

        @Override
        public Schedule apply(Schedule current, Instant now) {
            return current.defer(now.plus(delay));
        }
    }

    record Failure(Duration delay, int maxConsecutiveFailures) implements ScheduleSettlement {
        public Failure {
            requireDelay(delay);
            if (maxConsecutiveFailures <= 0) {
                throw new IllegalArgumentException("failure threshold must be positive");
            }
        }

        @Override
        public Schedule apply(Schedule current, Instant now) {
            return current.recordFailure(now.plus(delay), maxConsecutiveFailures);
        }
    }

    private static void requireDelay(Duration delay) {
        if (delay == null || delay.isZero() || delay.isNegative()) {
            throw new IllegalArgumentException("retry delay must be positive");
        }
    }
}
