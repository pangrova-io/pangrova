package org.pangrova.connector.paimon;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.paimon.handle.PaimonTableHandle;
import org.pangrova.connector.paimon.type.PaimonTypeMapper;
import org.pangrova.connector.paimon.schema.PaimonSchemaBuilder;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.exception.SchemaAlreadyExistsException;
import org.pangrova.connector.api.exception.SchemaNotEmptyException;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.metadata.SchemaPropertyMutation;
import org.pangrova.types.enums.PangrovaType;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.catalog.PropertyChange;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.Table;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Schema DDL operations for Paimon tables: add/drop/rename/change column, and the schema
 * (database) lifecycle. Extracted from PaimonMetadata to keep class size under 500 lines.
 *
 * <p>Absence and conflict stay typed: a missing database is {@link SchemaNotFoundException},
 * an existing one is {@link SchemaAlreadyExistsException} and a database that still owns tables
 * is {@link SchemaNotEmptyException}. No outcome is ever reported as another one.</p>
 */
final class PaimonDdlOperations {

    private static final Logger LOG = LoggerFactory.getLogger(PaimonDdlOperations.class);

    private PaimonDdlOperations() {}

    /**
     * Creates one Paimon database with exactly the declared properties.
     *
     * <p>Existence is never ignored: an already existing database is a typed conflict. The declared
     * properties must be published by the catalog afterwards; a catalog that silently discards
     * database properties (the Paimon filesystem catalog does) is rejected and the database this
     * call created is removed again, instead of reporting a success that dropped the declaration.</p>
     *
     * @param catalog    the Paimon catalog that owns the namespace
     * @param schemaName the database name to create
     * @param properties the properties to publish with the database, never null
     * @throws SchemaAlreadyExistsException when the database already exists
     * @throws ConnectorException when the catalog cannot publish the declared properties
     */
    static void createSchema(Catalog catalog, String schemaName, Map<String, String> properties) {
        try {
            catalog.createDatabase(schemaName, false, properties);
        } catch (Catalog.DatabaseAlreadyExistException exists) {
            throw new SchemaAlreadyExistsException(schemaName, exists);
        }
        List<String> unpublished = unpublishedProperties(readOptions(catalog, schemaName), properties);
        if (unpublished.isEmpty()) {
            LOG.info("event=paimon_database_created schema={} properties={}", schemaName, properties.size());
            return;
        }
        ConnectorException rejected = new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                "Paimon catalog cannot publish database properties for schema '" + schemaName + "': " + unpublished);
        try {
            catalog.dropDatabase(schemaName, true, false);
        } catch (Catalog.DatabaseNotExistException | Catalog.DatabaseNotEmptyException cleanupFailure) {
            rejected.addSuppressed(cleanupFailure);
        }
        throw rejected;
    }

    /**
     * Removes one Paimon database that owns no objects.
     *
     * @param catalog    the Paimon catalog that owns the namespace
     * @param schemaName the database name to remove
     * @throws SchemaNotFoundException when the database does not exist
     * @throws SchemaNotEmptyException when the database still owns tables
     */
    static void dropSchema(Catalog catalog, String schemaName) {
        try {
            catalog.dropDatabase(schemaName, false, false);
        } catch (Catalog.DatabaseNotExistException absent) {
            throw new SchemaNotFoundException(schemaName, absent);
        } catch (Catalog.DatabaseNotEmptyException notEmpty) {
            throw new SchemaNotEmptyException(schemaName, notEmpty);
        }
        LOG.info("event=paimon_database_dropped schema={}", schemaName);
    }

    /**
     * Reads the database options the Paimon catalog itself published.
     *
     * @param catalog    the Paimon catalog that owns the namespace
     * @param schemaName the database name to read
     * @return the published options, never null
     * @throws SchemaNotFoundException when the database does not exist
     */
    static Optional<Map<String, String>> schemaProperties(Catalog catalog, String schemaName) {
        return Optional.of(readOptions(catalog, schemaName));
    }

    /**
     * Applies property updates and removals to one existing Paimon database.
     *
     * <p>The currently published options are read first, so absence stays typed even when the
     * request carries no effective change. A requested removal that does not exist is reported
     * as missing instead of being applied or silently ignored.</p>
     *
     * @param catalog    the Paimon catalog that owns the namespace
     * @param schemaName the database name to mutate
     * @param updates    the properties to set, never null
     * @param removals   the property keys to remove, never null
     * @return the keys actually updated, actually removed, and requested removals that were absent
     * @throws SchemaNotFoundException when the database does not exist
     * @throws IllegalArgumentException when one key is both updated and removed
     */
    static SchemaPropertyMutation alterSchemaProperties(Catalog catalog, String schemaName,
            Map<String, String> updates, List<String> removals) {
        Map<String, String> current = readOptions(catalog, schemaName);
        List<PropertyChange> changes = new ArrayList<>();
        List<String> updated = new ArrayList<>();
        List<String> removed = new ArrayList<>();
        List<String> missing = new ArrayList<>();
        for (String key : removals) {
            if (updates.containsKey(key)) {
                throw new IllegalArgumentException(
                        "Schema property '" + key + "' cannot be updated and removed in one request");
            }
            if (current.containsKey(key)) {
                changes.add(PropertyChange.removeProperty(key));
                removed.add(key);
            } else {
                missing.add(key);
            }
        }
        updates.forEach((key, value) -> {
            if (!value.equals(current.get(key))) {
                changes.add(PropertyChange.setProperty(key, value));
                updated.add(key);
            }
        });
        if (!changes.isEmpty()) {
            try {
                catalog.alterDatabase(schemaName, changes, false);
            } catch (Catalog.DatabaseNotExistException absent) {
                throw new SchemaNotFoundException(schemaName, absent);
            }
            LOG.info("event=paimon_database_altered schema={} updated={} removed={}",
                    schemaName, updated, removed);
        }
        return new SchemaPropertyMutation(updated, removed, missing);
    }

    private static Map<String, String> readOptions(Catalog catalog, String schemaName) {
        try {
            return Map.copyOf(catalog.getDatabase(schemaName).options());
        } catch (Catalog.DatabaseNotExistException absent) {
            throw new SchemaNotFoundException(schemaName, absent);
        }
    }

    private static List<String> unpublishedProperties(Map<String, String> published, Map<String, String> declared) {
        return declared.entrySet().stream()
                .filter(entry -> !entry.getValue().equals(published.get(entry.getKey())))
                .map(Map.Entry::getKey)
                .sorted()
                .toList();
    }

    static void addColumn(Catalog catalog, PaimonTableHandle handle,
                          String columnName, PangrovaType columnType) {
        addColumn(catalog, handle, columnName, columnType, null);
    }

    static void addColumn(Catalog catalog, PaimonTableHandle handle,
                          String columnName, PangrovaType columnType, Object defaultValue) {
        Identifier id = toIdentifier(catalog, handle);
        org.apache.paimon.types.DataType paimonType =
                PaimonTypeMapper.toPaimonType(columnType);
        try {
            SchemaChange change = (defaultValue != null)
                    ? SchemaChange.addColumn(columnName, paimonType, String.valueOf(defaultValue))
                    : SchemaChange.addColumn(columnName, paimonType);
            catalog.alterTable(id, List.of(change), false);
            LOG.info("event=paimon_column_added column={} type={} default={} schema={} table={}",
                    columnName, columnType, defaultValue, handle.schemaName(), handle.tableName());
        } catch (Exception e) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_DDL_FAILED,
                    "Failed to add column '" + columnName + "' to " + id, e);
        }
    }

    static void addDeclaredColumn(Catalog catalog, PaimonTableHandle handle,
            ConnectorTableMetadata.Column column, Map<String, String> structuralProperties, Object defaultValue) {
        // A default has the neutral SPI's existing-row semantics. Keep that separate from
        // a declared type and preserve its existing path until a full historical solution.
        if (defaultValue != null || !hasOrdinaryDeclaredType(column.type())) {
            addColumn(catalog, handle, column.name(), column.type(), defaultValue);
            return;
        }
        // ARRAY has a planner-owned structural property. Other typed declarations here
        // require no properties: FILE and VECTOR carry different capability contracts.
        String elementKey = PaimonTypeMapper.ARRAY_ELEMENT_KEY_PREFIX + column.name();
        if (!structuralProperties.isEmpty() && (column.type() != PangrovaType.ARRAY
                || structuralProperties.size() != 1 || !structuralProperties.containsKey(elementKey))) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "Paimon typed ADD does not support this column's structural properties");
        }
        Identifier id = toIdentifier(catalog, handle);
        try {
            var type = PaimonSchemaBuilder.toPaimonTypeWithParameterized(column, catalog.getTable(id).options());
            List<SchemaChange> changes = new ArrayList<>();
            changes.add(SchemaChange.addColumn(column.name(), type));
            structuralProperties.forEach((key, value) -> changes.add(SchemaChange.setOption(key, value)));
            catalog.alterTable(id, changes, false);
            LOG.info("event=paimon_declared_column_added column={} type={} schema={} table={}",
                    column.name(), type, handle.schemaName(), handle.tableName());
        } catch (Exception e) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_DDL_FAILED,
                    "Failed to add declared column '" + column.name() + "' to " + id, e);
        }
    }

    private static boolean hasOrdinaryDeclaredType(PangrovaType type) {
        return switch (type) {
            case DECIMAL, VARCHAR, ARRAY, MAP, STRUCT -> true;
            default -> false;
        };
    }

    static void dropColumn(Catalog catalog, PaimonTableHandle handle, String columnName) {
        Identifier id = toIdentifier(catalog, handle);
        try {
            Map<String, String> options = catalog.getTable(id).options();
            List<SchemaChange> changes = new ArrayList<>();
            changes.add(SchemaChange.dropColumn(columnName));
            for (String prefix : PaimonTypeMapper.columnPropertyPrefixes()) {
                String key = prefix + columnName;
                if (options.containsKey(key)) changes.add(SchemaChange.removeOption(key));
            }
            catalog.alterTable(id, changes, false);
            LOG.info("event=paimon_column_dropped column={} schema={} table={}",
                    columnName, handle.schemaName(), handle.tableName());
        } catch (Exception e) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_DDL_FAILED,
                    "Failed to drop column '" + columnName + "' from " + id, e);
        }
    }

    static void renameColumn(Catalog catalog, PaimonTableHandle handle,
                             String oldName, String newName) {
        Identifier id = toIdentifier(catalog, handle);
        try {
            Map<String, String> options = catalog.getTable(id).options();
            List<SchemaChange> changes = new ArrayList<>();
            changes.add(SchemaChange.renameColumn(oldName, newName));
            if (!oldName.equals(newName)) {
                for (String prefix : PaimonTypeMapper.columnPropertyPrefixes()) {
                    String oldKey = prefix + oldName;
                    String newKey = prefix + newName;
                    if (options.containsKey(oldKey)) {
                        changes.add(SchemaChange.removeOption(oldKey));
                        changes.add(SchemaChange.setOption(newKey, options.get(oldKey)));
                    } else if (options.containsKey(newKey)) {
                        changes.add(SchemaChange.removeOption(newKey));
                    }
                }
            }
            catalog.alterTable(id, changes, false);
            LOG.info("event=paimon_column_renamed oldName={} newName={} schema={} table={}",
                    oldName, newName, handle.schemaName(), handle.tableName());
        } catch (Exception e) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_DDL_FAILED,
                    "Failed to rename column in " + id, e);
        }
    }

    static void changeColumnType(Catalog catalog, PaimonTableHandle handle,
                                 String columnName, String newType) {
        Identifier id = toIdentifier(catalog, handle);
        org.apache.paimon.types.DataType paimonType =
                PaimonTypeMapper.toPaimonType(PangrovaType.fromSqlTypeName(newType));
        try {
            catalog.alterTable(id, List.of(SchemaChange.updateColumnType(columnName, paimonType)), false);
            LOG.info("event=paimon_column_type_changed column={} newType={} schema={} table={}",
                    columnName, newType, handle.schemaName(), handle.tableName());
        } catch (Exception e) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_DDL_FAILED,
                    "Failed to change column type in " + id, e);
        }
    }

    private static Identifier toIdentifier(Catalog catalog, PaimonTableHandle handle) {
        return PaimonTableIdentity.physicalIdentifier(catalog, handle.schemaName(), handle.tableName());
    }

    /**
     * Logs a warning when a PK table has partition keys that differ from
     * primary keys but cross-partition-upsert is not enabled. Paimon will
     * reject cross-partition upserts at write time without this option.
     */
    static void warnCrossPartitionUpdateIfNeeded(Table table, PaimonTableHandle handle) {
        List<String> pk = table.primaryKeys();
        List<String> partitionKeys = table.partitionKeys();
        if (pk.isEmpty() || partitionKeys.isEmpty()) {
            return;
        }
        if (pk.containsAll(partitionKeys)) {
            return;
        }
        String crossPartition = table.options().getOrDefault("cross-partition-upsert", "false");
        if (!"true".equalsIgnoreCase(crossPartition)) {
            LOG.warn("event=cross_partition_upsert_disabled table={}.{} "
                            + "partitionKeys={} primaryKeys={} "
                            + "hint=set_table_property_cross-partition-upsert_to_true",
                    handle.schemaName(), handle.tableName(), partitionKeys, pk);
        }
    }
}
