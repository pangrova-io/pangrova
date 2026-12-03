package org.pangrova.table.api.policy;

import org.pangrova.table.api.enums.TablePolicyAssignmentType;

import org.pangrova.common.api.annotation.Internal;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Durable authority for governance bindings keyed by {@code table_id}. */
@Internal
public interface TablePolicyRepository {

    /**
     * Atomically inserts or updates the exact (tableId, bindingType, bindingRef) key.
     * An update replaces config and updatedAt, preserving the winning insert's
     * bindingId, createdBy and createdAt even when initial creators race.
     * Returns the immutable row established by this operation, not the unconfirmed
     * input or a later read that another writer could have changed. A failed response
     * does not prove rollback when the commit outcome is unknown; confirm through find.
     */
    TablePolicyAssignment save(TablePolicyAssignment binding);

    Optional<TablePolicyAssignment> find(UUID tableId, TablePolicyAssignmentType type,
            String bindingRef);

    List<TablePolicyAssignment> list(UUID tableId);

    void delete(UUID tableId, TablePolicyAssignmentType type, String bindingRef);

    void deleteAll(UUID tableId);
}
