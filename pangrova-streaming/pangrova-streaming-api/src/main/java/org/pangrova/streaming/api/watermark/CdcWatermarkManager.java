package org.pangrova.streaming.api.watermark;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.streaming.api.cdc.CdcLifecycleManager;
import org.pangrova.streaming.api.enums.CdcWatermarkState;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Authenticated public enrollment and readback of the explicit CDC watermark policy.
 * Enrollment reuses the original stream checkpoint authority and never creates a policy implicitly.
 */
@Experimental
public interface CdcWatermarkManager {

    /** Exact observed policy identity and its committed eligibility, never inferred progress. */
    record Enrollment(String streamName, String checkpointId, long streamEpoch, UUID policyId,
                      long allowedLatenessSeconds, int allowedLatenessNanos, CdcWatermarkState state,
                      Instant historicalFrontier) {
        public Enrollment {
            Objects.requireNonNull(streamName, "streamName");
            Objects.requireNonNull(checkpointId, "checkpointId");
            Objects.requireNonNull(policyId, "policyId");
            Objects.requireNonNull(state, "state");
            if (streamName.isBlank() || checkpointId.isBlank()
                    || allowedLatenessSeconds < 0 || allowedLatenessNanos < 0
                    || allowedLatenessNanos >= 1_000_000_000) {
                throw new IllegalArgumentException("Invalid CDC watermark enrollment");
            }
        }
    }

    /** Enroll one bounded-lateness policy on the caller's exact active stream revision. */
    Enrollment enroll(CdcLifecycleManager.Caller caller, String streamName, Duration allowedLateness);
}
