package org.pangrova.persistence.security.api.rowfilter;

import org.pangrova.common.api.annotation.Experimental;

import org.pangrova.security.api.rowfilter.RowPolicy;

import java.util.List;
import java.util.UUID;

/** Canonical row-policy persistence with stable table identity independent of diagnostic names. */
@Experimental
public interface IdentityRowPolicyStore extends RowPolicyStore {
    /** Returns enabled policies for the captured identity, including after a table rename. */
    List<RowPolicy> getPolicies(UUID tableId);

    /**
     * Reads enabled policies for the captured identity and unbound policies at the current name
     * in one snapshot. Without an identity, returns all enabled policies at the exact name.
     * That evidence may deny an operation; it must never authorize a replacement table.
     */
    List<RowPolicy> getPoliciesForCurrentTable(String catalog, String schema, String table, UUID tableId);
}
