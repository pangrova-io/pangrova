package org.pangrova.coordinator.maintenance;

import java.time.Instant;
import java.util.Objects;
import java.util.OptionalLong;

/**
 * Scheduling-cycle metadata passed to each {@link PhysicalGcExecutor}.
 *
 * <p>The fields identify the coordinated pass. Actual eligibility remains
 * owned by each resource domain, which may apply a stricter cutoff than the
 * floor granted here but never a looser one; a domain that cannot meet the floor
 * is declined by the coordinator instead of being run.</p>
 *
 * @param cutoff       newest instant still protected: only items strictly older than it are eligible
 * @param leaderEpoch  durable fencing epoch of the current maintenance leader
 * @param cycleId      unique identifier for this GC cycle (for ledger correlation)
 */
public record ExactGcContext(Instant cutoff, OptionalLong leaderEpoch, String cycleId) {

    public ExactGcContext {
        Objects.requireNonNull(cutoff, "cutoff");
        Objects.requireNonNull(leaderEpoch, "leaderEpoch");
        Objects.requireNonNull(cycleId, "cycleId");
        if (cycleId.isBlank()) {
            throw new IllegalArgumentException("cycleId must not be blank");
        }
    }
}
