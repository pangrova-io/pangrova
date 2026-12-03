package org.pangrova.common.cdc;

import java.time.Duration;
import java.util.Objects;
import java.util.UUID;

/** Explicit bounded-lateness policy and the original positive complete source observation. */
public record CdcWatermarkPolicy(UUID policyId, Duration allowedLateness, CdcSourceInventory inventory) {
    public CdcWatermarkPolicy {
        Objects.requireNonNull(policyId, "policyId");
        Objects.requireNonNull(allowedLateness, "allowedLateness");
        Objects.requireNonNull(inventory, "inventory");
        if (allowedLateness.isNegative()) {
            throw new IllegalArgumentException("CDC watermark lateness must be nonnegative");
        }
    }
}
