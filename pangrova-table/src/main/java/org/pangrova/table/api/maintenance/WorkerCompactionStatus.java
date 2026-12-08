package org.pangrova.table.api.maintenance;

import java.util.Objects;
import java.util.Optional;

/** Durable original receipt with optional, read-only physical progress from the same store snapshot. */
public record WorkerCompactionStatus(TableMaintenanceRun run, Optional<Observation> observation) {
    public WorkerCompactionStatus {
        if (!Objects.requireNonNull(run).isWorkerCompaction()) {
            throw new IllegalArgumentException("Expected a Worker compaction receipt");
        }
        Objects.requireNonNull(observation);
    }

    /** No current ownership is inferred solely from a logical maintenance state. */
    public enum ExecutionState {
        ORIGINAL_ACTIVE,
        RECOVERY_ACTIVE,
        EXPIRED,
        RETIRED,
        UNRESOLVED,
        UNAVAILABLE
    }

    public record Observation(ExecutionState executionState, Optional<Boolean> originalLeaseLive,
            Optional<Page> latestPage) {
        public Observation {
            Objects.requireNonNull(executionState);
            Objects.requireNonNull(originalLeaseLive);
            Objects.requireNonNull(latestPage);
        }
    }

    /**
     * Counts refer only to the latest issued page. A drain receipt is physical-exit
     * evidence, not a successful stage, a published snapshot or deletion permission.
     */
    public record Page(long ordinal, long groups, long issued, long drained, long settled,
            boolean pageSettled) {
        public Page {
            if (ordinal < 0 || groups < 0 || issued < 0 || drained < 0 || settled < 0
                    || issued > groups || drained > issued || settled > groups) {
                throw new IllegalArgumentException("Inconsistent durable compaction page counts");
            }
        }
    }

    /** Only an explicit, non-sensitive recovery disposition is published. */
    public Optional<String> recoveryDisposition() {
        return Optional.ofNullable(run.details().get("compaction_recovery"))
                .filter(disposition -> "RETIRED_BEFORE_FIRST_PAGE".equals(disposition)
                        || "RETIRED_BEFORE_FIRST_WORKER".equals(disposition));
    }
}
