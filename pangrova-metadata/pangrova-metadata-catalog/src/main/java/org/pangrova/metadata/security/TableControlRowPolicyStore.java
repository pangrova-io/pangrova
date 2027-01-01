package org.pangrova.metadata.security;

import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.table.api.policy.TablePolicyAuthority;
import org.pangrova.persistence.security.api.rowfilter.IdentityRowPolicyStore;
import org.pangrova.security.api.rowfilter.RowPolicy;
import org.pangrova.persistence.security.api.rowfilter.RowPolicyStore;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Reads and persists row policies under their stable table identity; names are diagnostic. */
public final class TableControlRowPolicyStore implements RowPolicyStore {
    private final TablePolicyAuthority tables;
    private final IdentityRowPolicyStore storage;

    public TableControlRowPolicyStore(TablePolicyAuthority tables, IdentityRowPolicyStore storage) {
        this.tables = Objects.requireNonNull(tables, "tables");
        this.storage = Objects.requireNonNull(storage, "storage");
    }

    @Override
    public List<RowPolicy> getPolicies(String catalog, String schema, String table) {
        var record = tables.find(catalog, schema, table);
        if (record.isPresent()) {
            var current = record.orElseThrow();
            tables.requireCurrentCatalog(current, "Row policy read");
            if (current.state() != TableControlState.ACTIVE) {
                throw new AccessDeniedException("Row policy read requires an ACTIVE controlled table");
            }
        }
        UUID tableId = record.map(TableControlRecord::tableId).orElse(null);
        var rows = storage.getPoliciesForCurrentTable(catalog, schema, table, tableId);
        return project(tableId, catalog, schema, table, rows);
    }

    @Override
    public void savePolicy(RowPolicy policy) {
        var current = tables.requireAssignableTable(
                policy.catalogName(), policy.schemaName(), policy.tableName());
        if (policy.tableId() != null && !policy.tableId().equals(current.tableId())) {
            throw new AccessDeniedException("Row policy belongs to a replaced table identity");
        }
        storage.savePolicy(at(policy, current.tableId(), current.catalog(), current.schema(), current.table()));
    }

    @Override
    public void deletePolicy(long policyId) {
        storage.deletePolicy(policyId);
    }

    /** Pure projection shared with transaction-bound background authorization. */
    public static List<RowPolicy> project(UUID tableId, String catalog, String schema, String table,
            List<RowPolicy> policies) {
        if (policies.stream().anyMatch(policy -> policy.tableId() == null)) {
            throw new AccessDeniedException("Row policy has no proven stable table binding; explicitly rebind it");
        }
        if (tableId == null) {
            if (!policies.isEmpty()) {
                throw new AccessDeniedException("Stored row policies require a current stable table identity");
            }
            return List.of();
        }
        return policies.stream().distinct()
                .filter(policy -> tableId.equals(policy.tableId()))
                .map(policy -> at(policy, tableId, catalog, schema, table)).toList();
    }

    private static RowPolicy at(RowPolicy policy, UUID tableId, String catalog, String schema, String table) {
        return new RowPolicy(policy.policyId(), policy.policyName(), catalog, schema, table,
                policy.filterExpression(), policy.applyToRoles(), policy.enabled(), policy.priority(), tableId);
    }
}
