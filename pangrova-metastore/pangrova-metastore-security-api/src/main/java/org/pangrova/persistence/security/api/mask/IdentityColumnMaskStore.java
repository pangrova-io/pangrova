package org.pangrova.persistence.security.api.mask;

import org.pangrova.common.api.annotation.Experimental;

import org.pangrova.security.api.mask.ColumnMask;

import java.util.List;
import java.util.UUID;

/** Reads all enabled authored masks for the selected stable identity, even after rename. */
@Experimental
public interface IdentityColumnMaskStore extends EnrichedColumnMaskStore {
    /**
     * Known identity: stable rows plus exact-name unbound evidence. No identity: exact-name
     * evidence only. Evidence for an unbound target is never an authorization.
     */
    List<ColumnMask> getMasksForCurrentTable(UUID tableId, String catalog, String schema, String table);
}
