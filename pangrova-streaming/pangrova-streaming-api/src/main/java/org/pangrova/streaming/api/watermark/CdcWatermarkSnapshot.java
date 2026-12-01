package org.pangrova.streaming.api.watermark;

import org.pangrova.common.api.annotation.Experimental;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Private durable source policy status; a blocked historical frontier is never eligible as current progress. */
@Experimental
public record CdcWatermarkSnapshot(UUID policyId, State state, Optional<Instant> historicalFrontier) {
    public CdcWatermarkSnapshot {
        Objects.requireNonNull(policyId, "policyId");
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(historicalFrontier, "historicalFrontier");
        if ((state == State.ACTIVE && historicalFrontier.isEmpty())
                || (state == State.INITIALIZING && historicalFrontier.isPresent())) {
            throw new IllegalArgumentException("CDC watermark status differs from its frontier");
        }
    }

    public Optional<Instant> currentFrontier() {
        return state == State.ACTIVE ? historicalFrontier : Optional.empty();
    }

    public enum State {
        INITIALIZING, ACTIVE, BLOCKED_UNKNOWN, BLOCKED_LATE, BLOCKED_SOURCE_CHANGED, BLOCKED_COVERAGE;

        public boolean blocked() {
            return this != INITIALIZING && this != ACTIVE;
        }
    }
}
