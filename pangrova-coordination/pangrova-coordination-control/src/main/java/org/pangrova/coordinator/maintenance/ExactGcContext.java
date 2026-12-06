package org.pangrova.coordinator.maintenance;

import java.time.Instant;
import java.util.Objects;
import java.util.OptionalLong;

/**
 * Verified-safe context passed to each {@link PhysicalGcExecutor}.
 *
 * <p>The coordinator builds this context only after the leader gate passes and
 * the referential-integrity fence confirms that no active query or pin
 * references the candidates. Executors may delete unconditionally.</p>
 *
 * @param cutoff       only items strictly older than this instant are eligible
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
