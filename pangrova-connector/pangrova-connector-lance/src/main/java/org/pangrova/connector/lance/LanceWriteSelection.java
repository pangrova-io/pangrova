package org.pangrova.connector.lance;

import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.TableCapabilities;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;
import org.pangrova.connector.api.session.ConnectorSession;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** A single resolved table and its original session. No authority to list sibling tables or mutate schemas. */
abstract sealed class LanceWriteSelection implements ConnectorMetadata permits LanceManagedInsert, LanceEventWriter, LanceRetentionSelection, LanceBlobGenesisSelection, LanceBlobAppendSelection {
    final LanceTableHandle table;
    private final ConnectorSession original;

    LanceWriteSelection(LanceTableHandle table, ConnectorSession original) {
        this.table = table;
        this.original = original;
    }

    private boolean sameSession(ConnectorSession session) {
        if (this instanceof LanceEventWriter || this instanceof LanceRetentionSelection) return original == session;
        return original.getQueryAuthority().orElseThrow() == session.getQueryAuthority().orElseThrow();
    }

    final void check(ConnectorSession session, ConnectorTableHandle selected) {
        if (table != selected || !original.getUser().equals(session.getUser())
                || !table.catalog().equals(session.getCatalog().orElseThrow())
                || !table.tenantId().equals(session.getProperties().get("tenant_id"))
                || !sameSession(session)) {
            throw new SecurityException("Changed managed Lance writer");
        }
    }

    @Override public List<String> listSchemaNames(ConnectorSession session) {
        check(session, table);
        return List.of(table.table().schema());
    }

    @Override public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schema) {
        check(session, table);
        return schema.isEmpty() || schema.get().equals(table.table().schema()) ? List.of(table.table()) : List.of();
    }

    @Override public Optional<Map<String, String>> schemaProperties(ConnectorSession session, String schema) {
        check(session, table);
        return table.table().schema().equals(schema) ? Optional.of(Map.of()) : Optional.empty();
    }

    @Override public void createSchema(ConnectorSession session, String schema, Map<String, String> properties) {
        throw new UnsupportedOperationException("A managed INSERT has no schema creation authority");
    }

    @Override public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName name) {
        check(session, table);
        if (!table.table().equals(name)) throw new SecurityException("Unselected Lance table");
        return table;
    }

    @Override public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle selected) {
        check(session, selected);
        return LanceReadSelection.declaration(table);
    }

    @Override public Optional<TableIdentity> getTableIdentity(ConnectorSession session,
            ConnectorTableHandle selected) {
        check(session, selected);
        return table.tableIdentity();
    }

    @Override public Optional<TableVersionToken> observeVersion(ConnectorSession session,
            ConnectorTableHandle selected) {
        check(session, selected);
        return Optional.of(LanceReadSelection.version(table));
    }

    @Override public TableCapabilities getTableCapabilities(ConnectorSession session, ConnectorTableHandle selected) {
        check(session, selected);
        return LanceTableHandle.CAPABILITIES;
    }

    @Override public ConnectorTableReadMetadata getTableReadMetadata(ConnectorSession session,
            ConnectorTableHandle selected) {
        return new ConnectorTableReadMetadata(getTableMetadata(session, selected),
                org.pangrova.connector.api.enums.TableDeclarationEvidence.EXACT);
    }

    @Override public List<FileColumnDeclaration> getFileColumnDeclarations(ConnectorSession session,
            ConnectorTableHandle selected) {
        return getTableMetadata(session, selected).fileColumns();
    }

    @Override public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle selected) {
        check(session, selected);
        var columns = new LinkedHashMap<String, ColumnHandle>();
        table.columns().forEach(c -> columns.put(c.name(), new LanceMetadata.LanceColumnHandle(c.name())));
        return java.util.Collections.unmodifiableMap(columns);
    }

    @Override public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle selected) {
        check(session, selected);
        return new TableStatistics(table.rowCount(), -1, table.version() == 0 ? 0 : -1, Map.of());
    }

}
