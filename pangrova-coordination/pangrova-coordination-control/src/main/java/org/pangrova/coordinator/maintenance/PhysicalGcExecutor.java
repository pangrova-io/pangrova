package org.pangrova.coordinator.maintenance;

/**
 * SPI for exact physical garbage collection of one resource domain.
 *
 * <p>Each implementation owns a single category of physical data (index files,
 * materialization generations, FILE entries, snapshots). The coordinator calls
 * {@link #collectExact(ExactGcContext)} only after verifying that no active
 * query or pin references the candidates, so implementations may delete
 * unconditionally.</p>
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
     * @param context verified-safe context with cutoff and leader fence
     * @return number of items physically reclaimed
     */
    int collectExact(ExactGcContext context);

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
