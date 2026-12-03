package org.pangrova.streaming.api.watermark;

import org.pangrova.streaming.api.enums.CdcWatermarkState;
import org.pangrova.common.api.annotation.Experimental;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Private durable source policy status; a blocked historical frontier is never eligible as current progress. */
@Experimental
public record CdcWatermarkSnapshot(UUID policyId, CdcWatermarkState state, Optional<Instant> historicalFrontier) {
    public CdcWatermarkSnapshot {
        Objects.requireNonNull(policyId, "policyId");
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(historicalFrontier, "historicalFrontier");
        if ((state == CdcWatermarkState.ACTIVE && historicalFrontier.isEmpty())
                || (state == CdcWatermarkState.INITIALIZING && historicalFrontier.isPresent())) {
            throw new IllegalArgumentException("CDC watermark status differs from its frontier");
        }
    }

    public Optional<Instant> currentFrontier() {
        return state == CdcWatermarkState.ACTIVE ? historicalFrontier : Optional.empty();
    }

}
