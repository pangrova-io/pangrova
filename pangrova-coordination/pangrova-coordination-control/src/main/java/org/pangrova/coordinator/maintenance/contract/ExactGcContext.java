package org.pangrova.coordinator.maintenance.contract;

import java.time.Instant;
import java.util.Objects;
import java.util.OptionalLong;

/**
 * Scheduling-cycle metadata passed to each physical GC executor.
 *
 * <p>The fields identify the coordinated pass. Actual eligibility remains
 * owned by each resource domain, which may apply a stricter cutoff than the
 * floor granted here but never a looser one; a domain that cannot meet the floor
 * is declined by the coordinator instead of being run.</p>
 *
 * @param cutoff       newest instant still protected: only items strictly older than it are eligible
 * @param leaderEpoch  durable fencing epoch of the current maintenance leader
 * @param cycleId      unique identifier for this GC cycle (for ledger correlation)
 * @param requireCurrent callback checking the same domain's original fencing token
 */
public record ExactGcContext(Instant cutoff, OptionalLong leaderEpoch, String cycleId, Runnable requireCurrent) {

    /** Legacy coordinator/test context; scheduled production passes supply a live checker. */
    public ExactGcContext(Instant cutoff, OptionalLong leaderEpoch, String cycleId) {
        this(cutoff, leaderEpoch, cycleId, () -> {});
    }

    public ExactGcContext {
        Objects.requireNonNull(cutoff, "cutoff");
        Objects.requireNonNull(leaderEpoch, "leaderEpoch");
        Objects.requireNonNull(cycleId, "cycleId");
        Objects.requireNonNull(requireCurrent, "requireCurrent");
        if (cycleId.isBlank()) {
            throw new IllegalArgumentException("cycleId must not be blank");
        }
    }
}
