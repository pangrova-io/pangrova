package org.pangrova.materialization.api.port;

import org.pangrova.common.api.annotation.Experimental;

import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.PhysicalTableRef;

/**
 * Connector-side lifecycle of physical generation tables.
 *
 * <p>Both operations must be idempotent. The kernel marks a generation
 * collected only after the store proves the table is gone; a store failure
 * leaves the durable intent in the GC ledger for a later retry. The owning
 * object carries the tenant whose catalog session performs the drop.</p>
 */
@Experimental
public interface PhysicalGenerationStore {

    /**
     * Returns whether the reserved physical table exists.
     *
     * @param object owning materialization
     * @param table physical table identity
     * @return true when the table currently exists
     */
    boolean exists(MaterializationId object, PhysicalTableRef table);

    /**
     * Drops the physical table if it exists.
     *
     * @param object owning materialization
     * @param table physical table identity
     */
    void drop(MaterializationId object, PhysicalTableRef table);

    /** Original generation-aware no-reader GC; the connector releases only its actual durable output owner. */
    default void drop(Generation generation) {
        drop(generation.object(), generation.physicalTable());
    }
}
