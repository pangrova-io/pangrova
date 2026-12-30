package org.pangrova.metadata.testinfra;

import org.pangrova.persistence.security.api.mask.IdentityColumnMaskStore;
import org.pangrova.persistence.security.api.rowfilter.IdentityRowPolicyStore;
import org.pangrova.security.api.mask.ColumnMask;
import org.pangrova.security.api.rowfilter.RowPolicy;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Authored records only. The production projection resolves ownership and mandatory classification. */
public final class CatalogPolicyRecords implements IdentityColumnMaskStore, IdentityRowPolicyStore {
    private final List<ColumnMask> masks = new ArrayList<>();
    private final List<RowPolicy> rows = new ArrayList<>();
    private long sequence;

    @Override public List<ColumnMask> getTableMasks(String catalog, String schema, String table) {
        return masks.stream().filter(m -> m.catalogName().equals(catalog) && m.schemaName().equals(schema)
                && m.tableName().equals(table)).toList();
    }

    @Override public List<ColumnMask> getColumnMasks(String catalog, String schema, String table, String column) {
        return getTableMasks(catalog, schema, table).stream().filter(m -> m.columnName().equals(column)).toList();
    }

    @Override public List<ColumnMask> getMasksForCurrentTable(UUID id, String catalog, String schema, String table) {
        var byName = getTableMasks(catalog, schema, table);
        return masks.stream().filter(ColumnMask::enabled).filter(m -> id != null && id.equals(m.tableId())
                || (id == null || m.tableId() == null) && byName.contains(m)).toList();
    }

    @Override public void saveColumnMask(ColumnMask m) {
        masks.removeIf(old -> old.maskName().equals(m.maskName()) && old.columnName().equals(m.columnName())
                && Objects.equals(old.tableId(), m.tableId()) && old.catalogName().equals(m.catalogName())
                && old.schemaName().equals(m.schemaName()) && old.tableName().equals(m.tableName()));
        masks.add(new ColumnMask(++sequence, m.maskName(), m.catalogName(), m.schemaName(), m.tableName(),
                m.columnName(), m.maskExpression(), m.applyToRoles(), m.exemptRoles(), m.enabled(), m.tableId()));
    }

    @Override public void deleteMask(long id) { masks.removeIf(m -> m.maskId() == id); }

    @Override public List<RowPolicy> getPolicies(String catalog, String schema, String table) {
        return rows.stream().filter(p -> p.catalogName().equals(catalog) && p.schemaName().equals(schema)
                && p.tableName().equals(table)).toList();
    }

    @Override public List<RowPolicy> getPolicies(UUID id) {
        return rows.stream().filter(RowPolicy::enabled).filter(p -> id.equals(p.tableId())).toList();
    }

    @Override public List<RowPolicy> getPoliciesForCurrentTable(String catalog, String schema, String table, UUID id) {
        var byName = getPolicies(catalog, schema, table);
        return rows.stream().filter(RowPolicy::enabled).filter(p -> id != null && id.equals(p.tableId())
                || (id == null || p.tableId() == null) && byName.contains(p)).toList();
    }

    @Override public void savePolicy(RowPolicy p) {
        rows.removeIf(old -> old.policyName().equals(p.policyName()) && Objects.equals(old.tableId(), p.tableId())
                && old.catalogName().equals(p.catalogName()) && old.schemaName().equals(p.schemaName())
                && old.tableName().equals(p.tableName()));
        rows.add(new RowPolicy(++sequence, p.policyName(), p.catalogName(), p.schemaName(), p.tableName(),
                p.filterExpression(), p.applyToRoles(), p.enabled(), p.priority(), p.tableId()));
    }

    @Override public void deletePolicy(long id) { rows.removeIf(p -> p.policyId() == id); }
}
