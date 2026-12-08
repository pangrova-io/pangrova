package org.pangrova.coordinator.maintenance;

/**
 * SPI for exact physical garbage collection of one resource domain.
 *
 * <p>Each implementation owns a single category of physical data (index files,
 * materialization generations, FILE entries, snapshots). The domain retains
 * ownership of its existing eligibility and physical deletion rules; the
 * cycle context describes the scheduling pass, not individual objects.</p>
 *
 * <p>Implementations must be idempotent: a crash between the durable decision
 * and the physical delete must be safe to retry.</p>
 */
public interface PhysicalGcExecutor {

    /**
     * Identifies the resource domain this executor owns.
     */
    GcDomain domain();

    /**
     * Runs one exact physical GC pass.
     *
     * @param context current maintenance cycle metadata
     * @return domain-specific work counters
     */
    Result collectExact(ExactGcContext context);

    /**
     * Counts reported by one completed domain pass.
     *
     * @param collected orphan mappings cleaned for INDEX, collected resources for other domains
     * @param purged dropped indexes fully purged (INDEX only)
     * @param failed resource-level failures counted by the domain executor
     */
    record Result(int collected, int purged, int failed) {
        public Result {
            if (collected < 0 || purged < 0 || failed < 0) {
                throw new IllegalArgumentException("GC counters must not be negative");
            }
        }
    }

    /**
     * Resource domains managed by the unified GC coordinator.
     */
    enum GcDomain {
        /** Index files and metadata. */
        INDEX,
        /** Materialization physical generations. */
        MATERIALIZATION,
        /** Governed FILE namespace entries. */
        FILE,
        /** Table-format snapshot retained sets. */
        SNAPSHOT
    }
}
