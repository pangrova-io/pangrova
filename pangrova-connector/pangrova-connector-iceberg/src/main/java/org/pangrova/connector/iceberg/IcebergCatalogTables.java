package org.pangrova.connector.iceberg;

import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.iceberg.handle.IcebergColumnHandle;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;
import org.pangrova.connector.iceberg.type.IcebergTypeMapper;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Catalog-side table resolution and listing for the Iceberg connector:
 * resolves tables from the catalog, resolves live (refreshed) tables from
 * handles, and lists schemas/tables via the Iceberg catalog API.
 */
final class IcebergCatalogTables {

    private static final Logger LOG = LoggerFactory.getLogger(IcebergCatalogTables.class);

    private final Catalog catalog;

    IcebergCatalogTables(Catalog catalog) {
        this.catalog = catalog;
    }

    private Catalog externalCatalog() {
        if (catalog == null) throw new SecurityException("Selected Iceberg owner has no external catalog fallback");
        return catalog;
    }

    /**
     * Resolves current catalog metadata. A direct JDBC catalog creates fresh
     * table operations on load, which already read the current metadata pointer.
     * Catalog wrappers and other implementations may return a cached table.
     */
    Table resolveTable(IcebergTableHandle handle) {
        return resolveTable(externalCatalog(), handle);
    }

    static Table resolveTable(Catalog catalog, IcebergTableHandle handle) {
        return resolveTable(catalog, TableIdentifier.of(handle.schemaName(), handle.tableName()));
    }

    static Table resolveTable(Catalog catalog, TableIdentifier id) {
        Table table = catalog.loadTable(id);
        if (catalog.getClass() != JdbcCatalog.class) {
            table.refresh();
        }
        return table;
    }

    /** Loads a table handle, returning null when the table does not exist. */
    ConnectorTableHandle getTableHandle(SchemaTableName tableName) {
        TableIdentifier id = TableIdentifier.of(tableName.schema(), tableName.table());
        try {
            // A process-wide TTL cannot fence DROP/CREATE by another catalog owner.
            // Resolve existence and immutable handle metadata from the current catalog state.
            Table table = externalCatalog().loadTable(id);
            return IcebergTableHandleFactory.fromTable(tableName.schema(), tableName.table(), table);
        } catch (org.apache.iceberg.exceptions.NoSuchTableException e) {
            LOG.debug("Table not found: {}", tableName);
            return null;
        }
    }

    Optional<ConnectorTableMetadata> describeNamedTable(SchemaTableName name) {
        Table table;
        try {
            table = resolveTable(externalCatalog(), TableIdentifier.of(name.schema(), name.table()));
        } catch (org.apache.iceberg.exceptions.NoSuchTableException absent) {
            return Optional.empty();
        }
        if (!(table instanceof HasTableOperations operations)) {
            throw new IllegalStateException("Table declaration requires actual Iceberg metadata");
        }
        var current = operations.operations().current();
        return Optional.of(declaration(name, current.schema(), current.properties(),
                Optional.of(IcebergReadSchema.identity(current, SchemaParser.toJson(current.schema())))));
    }

    /** Builds the connector table metadata for the given handle. */
    ConnectorTableMetadata getTableMetadata(IcebergTableHandle handle) {
        return getTableReadMetadata(handle).requireExactDeclaration();
    }

    List<FileColumnDeclaration> getFileColumnDeclarations(IcebergTableHandle handle) {
        var evidence = IcebergReadSchema.resolveFileDeclaration(handle, resolveTable(handle));
        var name = new SchemaTableName(handle.schemaName(), handle.tableName());
        var properties = evidence.declarationProperties().orElseThrow(() ->
                new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                        "Historical FILE declaration evidence is unavailable for " + name));
        return declaration(name, evidence.schema(), properties, Optional.of(evidence.tableIdentity())).fileColumns();
    }

    ConnectorTableReadMetadata getTableReadMetadata(IcebergTableHandle handle) {
        return getTableReadMetadata(handle, resolveTable(handle));
    }

    ConnectorTableReadMetadata getTableReadMetadata(IcebergTableHandle handle, Table icebergTable) {
        var evidence = IcebergReadSchema.resolve(handle, icebergTable);
        return readDeclaration(handle, evidence);
    }

    static ConnectorTableReadMetadata readDeclaration(IcebergTableHandle handle, IcebergReadSchema evidence) {
        var properties = evidence.declarationProperties();
        var name = new SchemaTableName(handle.schemaName(), handle.tableName());
        return new ConnectorTableReadMetadata(
                declaration(name, evidence.schema(), properties.orElse(Map.of()),
                        Optional.of(evidence.tableIdentity())),
                properties.isPresent() ? TableDeclarationEvidence.EXACT : TableDeclarationEvidence.UNAVAILABLE);
    }

    static ConnectorTableMetadata declaration(
            SchemaTableName name, Schema schema, Map<String, String> properties,
            Optional<TableIdentity> identity) {
        var typedColumns = IcebergTypeMapper.toPangrovaColumns(schema, properties);
        return new ConnectorTableMetadata(name,
                typedColumns.stream().map(ConnectorTableMetadata.Column::name).toList(), typedColumns, properties,
                identity);
    }

    /** Builds column handles from the table schema for the given handle. */
    Map<String, ColumnHandle> getColumnHandles(IcebergTableHandle handle) {
        return columnHandles(getTableMetadata(handle));
    }

    static Map<String, ColumnHandle> columnHandles(ConnectorTableMetadata metadata) {
        Map<String, ColumnHandle> handles = new LinkedHashMap<>();
        for (var field : metadata.typedColumns()) {
            handles.put(field.name(), new IcebergColumnHandle(
                    field.fieldId().orElseThrow(), field.name(), field.type()));
        }
        return handles;
    }

    /** Lists first-level schema (namespace) names of the catalog. */
    List<String> listSchemaNames() {
        if (!(externalCatalog() instanceof SupportsNamespaces nsCatalog)) {
            return List.of();
        }
        try {
            return nsCatalog.listNamespaces().stream()
                    .map(ns -> ns.level(0))
                    .distinct()
                    .toList();
        } catch (org.apache.iceberg.exceptions.NoSuchNamespaceException absent) {
            // A catalog whose root namespace has not been created yet simply has no schemas.
            LOG.debug("Catalog root namespace not found");
            return List.of();
        }
    }

    /** Lists tables in one schema, or across all schemas when absent. */
    List<SchemaTableName> listTables(Optional<String> schemaName) {
        return schemaName
                .map(this::listTablesInSchema)
                .orElseGet(this::listAllTables);
    }

    private List<SchemaTableName> listTablesInSchema(String schema) {
        Namespace ns = Namespace.of(schema);
        try {
            return externalCatalog().listTables(ns).stream()
                    .map(id -> new SchemaTableName(schema, id.name()))
                    .toList();
        } catch (org.apache.iceberg.exceptions.NoSuchNamespaceException e) {
            LOG.debug("Namespace not found: {}", schema);
            return List.of();
        }
    }

    private List<SchemaTableName> listAllTables() {
        return listSchemaNames().stream()
                .flatMap(schema -> listTablesInSchema(schema).stream())
                .toList();
    }
}
