package org.pangrova.connector.iceberg;

import org.pangrova.connector.iceberg.manifest.IcebergManifestCompatibility;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.exception.SchemaAlreadyExistsException;
import org.pangrova.connector.api.exception.SchemaNotEmptyException;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.metadata.SchemaPropertyMutation;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.iceberg.type.IcebergTypeMapper;
import org.pangrova.connector.iceberg.schema.IcebergDefaultLiterals;
import org.pangrova.connector.iceberg.schema.IcebergSchemaBuilder;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.iceberg.handle.IcebergTableIdentity;
import org.pangrova.types.enums.PangrovaType;
import org.apache.iceberg.Table;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.NamespaceNotEmptyException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.LinkedHashMap;
import java.util.function.Consumer;
import java.util.Locale;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Schema DDL operations for Iceberg tables: add/drop/rename/change column, partition spec.
 * Extracted from IcebergMetadata to keep class size under 500 lines.
 */
final class IcebergDdlOperations {

    private static final Logger LOG = LoggerFactory.getLogger(IcebergDdlOperations.class);

    private IcebergDdlOperations() {}

    static void retireMaterialization(Catalog catalog, IcebergTableHandle handle, TableIdentity allocation,
            java.util.OptionalLong snapshot) {
        var table = loadTable(catalog, handle);
        if (!(table instanceof org.apache.iceberg.HasTableOperations sdk)) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_DDL_FAILED,
                    "Materialization retirement requires original Iceberg metadata");
        }
        var observed = sdk.operations().current();
        IcebergManifestCompatibility.requireAllRetained(table);
        var metadata = sdk.operations().refresh();
        if (metadata == null || observed == null || observed.metadataFileLocation() == null
                || !observed.metadataFileLocation().equals(metadata.metadataFileLocation())
                || !allocation.equals(IcebergTableIdentity.of(metadata))
                || (snapshot.isPresent() ? !exclusiveMain(metadata, snapshot.getAsLong()) : !pristine(metadata))) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_DDL_FAILED,
                    "Iceberg materialization allocation or snapshot changed before retirement");
        }
        purge(catalog, TableIdentifier.of(handle.schemaName(), handle.tableName()));
    }

    private static boolean exclusiveMain(org.apache.iceberg.TableMetadata metadata, long snapshot) {
        // A reader can pin the very same snapshot without changing the current head.
        var main = metadata.ref(org.apache.iceberg.SnapshotRef.MAIN_BRANCH);
        // A rollback can restore main without removing the later snapshot and its files.
        // The allocation authorizes just the original publication, never the rest of a table's history.
        var current = metadata.currentSnapshot();
        return current != null && current.snapshotId() == snapshot && current.parentId() == null
                && metadata.lastSequenceNumber() == current.sequenceNumber()
                && metadata.snapshots().size() == 1 && metadata.snapshotLog().size() == 1
                && metadata.snapshotLog().get(0).snapshotId() == snapshot
                && metadata.statisticsFiles().isEmpty() && metadata.partitionStatisticsFiles().isEmpty()
                && metadata.refs().size() == 1 && main != null && main.isBranch() && main.snapshotId() == snapshot;
    }

    private static boolean pristine(org.apache.iceberg.TableMetadata metadata) {
        return metadata.currentSnapshot() == null && metadata.snapshots().isEmpty()
                && metadata.refs().isEmpty() && metadata.snapshotLog().isEmpty() && metadata.lastSequenceNumber() == 0
                && metadata.previousFiles().isEmpty() && metadata.schemas().size() == 1
                && metadata.specs().size() == 1 && metadata.sortOrders().size() == 1
                && metadata.statisticsFiles().isEmpty() && metadata.partitionStatisticsFiles().isEmpty();
    }

    /** Meta owns the binding only. Other catalogs keep their SDK purge semantics. */
    static void dropTable(Catalog catalog, IcebergTableHandle handle) {
        TableIdentifier id = TableIdentifier.of(handle.schemaName(), handle.tableName());
        try {
            IcebergManifestCompatibility.requireAllRetained(loadTable(catalog, handle));
        } catch (NoSuchTableException failure) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_DDL_FAILED,
                    "Iceberg drop outcome could not be established: " + id, failure);
        }
        if (catalog instanceof MetaIcebergCatalog managed) {
            requireDropped(id, managed.dropSelectedTable(handle));
        } else {
            purge(catalog, id);
        }
    }

    private static void purge(Catalog catalog, TableIdentifier id) {
        requireDropped(id, catalog.dropTable(id, true));
    }

    private static void requireDropped(TableIdentifier id, boolean dropped) {
        if (!dropped) {
            // Hadoop may return false after purging data; JDBC may retry an
            // uncertain delete. A false result is not a no-mutation receipt.
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_DDL_FAILED,
                    "Iceberg drop outcome could not be established: " + id);
        }
        LOG.info("Dropped Iceberg table {}", id);
    }

    /** Renames the table into the target schema/table names. */
    static void renameTable(Catalog catalog, IcebergTableHandle handle,
                            String newSchemaName, String newTableName) {
        TableIdentifier from = TableIdentifier.of(handle.schemaName(), handle.tableName());
        TableIdentifier to = TableIdentifier.of(newSchemaName, newTableName);
        catalog.renameTable(from, to);
    }

    static void addColumn(Catalog catalog, IcebergTableHandle handle,
                          String columnName, PangrovaType columnType) {
        addColumn(catalog, handle, columnName, columnType, null);
    }

    static void addColumn(Catalog catalog, IcebergTableHandle handle,
                          String columnName, PangrovaType columnType, Object defaultValue) {
        Table icebergTable = loadTable(catalog, handle);
        Type icebergType;
        if (columnType == PangrovaType.STRUCT) {
            // STRUCT columns added via ALTER TABLE are typically FILE type expansions.
            // Build the FILE struct schema: STRUCT(uri VARCHAR, mime_type VARCHAR,
            // size BIGINT, checksum VARCHAR, created_at TIMESTAMP)
            int baseId = icebergTable.schema().highestFieldId() + 100;
            icebergType = Types.StructType.of(
                    Types.NestedField.optional(baseId, "uri", Types.StringType.get()),
                    Types.NestedField.optional(baseId + 1, "mime_type", Types.StringType.get()),
                    Types.NestedField.optional(baseId + 2, "size", Types.LongType.get()),
                    Types.NestedField.optional(baseId + 3, "checksum", Types.StringType.get()),
                    Types.NestedField.optional(baseId + 4, "created_at", Types.TimestampType.withoutZone()));
        } else {
            icebergType = IcebergTypeMapper.toIcebergType(columnType);
        }
        UpdateSchema updateSchema;
        if (defaultValue != null) {
            Literal<?> icebergDefault = IcebergDefaultLiterals.convert(defaultValue, icebergType);
            updateSchema = icebergTable.updateSchema()
                    .addColumn(columnName, icebergType, icebergDefault);
            LOG.info("event=add_column_with_default table={}.{} column={} type={} default={}",
                    handle.schemaName(), handle.tableName(), columnName, columnType, defaultValue);
        } else {
            updateSchema = icebergTable.updateSchema()
                    .addColumn(columnName, icebergType);
        }
        updateSchema.commit();
        LOG.info("Added column '{}' ({}) to {}.{}", columnName, columnType,
                handle.schemaName(), handle.tableName());
    }

    static void addDeclaredColumn(Catalog catalog, IcebergTableHandle handle,
            ConnectorTableMetadata.Column column, Map<String, String> structuralProperties, Object defaultValue) {
        // FILE retains its separate declaration contract. Ordinary typed declarations,
        // including scalar defaults, share the exact CREATE mapping.
        String arrayKey = IcebergTypeMapper.ARRAY_ELEMENT_KEY_PREFIX + column.name();
        boolean plain = structuralProperties.isEmpty()
                || (column.type() == PangrovaType.ARRAY && structuralProperties.size() == 1
                        && structuralProperties.containsKey(arrayKey));
        if (!plain || !hasOrdinaryDeclaredType(column.type())) {
            addColumn(catalog, handle, column.name(), column.type(), defaultValue);
            return;
        }
        Table table = loadTable(catalog, handle);
        Type type = IcebergSchemaBuilder.declaredColumnType(column, structuralProperties);
        Literal<?> defaultLiteral = defaultValue == null ? null : IcebergDefaultLiterals.convert(defaultValue, type);
        commitColumnChange(table, update -> {
            if (defaultLiteral == null) {
                update.addColumn(column.name(), type);
            } else {
                update.addColumn(column.name(), type, defaultLiteral);
            }
        }, structuralProperties, List.of());
        LOG.info("Added declared column '{}' ({}) to {}.{}", column.name(), type,
                handle.schemaName(), handle.tableName());
    }

    private static boolean hasOrdinaryDeclaredType(PangrovaType type) {
        return switch (type) {
            case DECIMAL, VARCHAR, ARRAY, MAP, STRUCT -> true;
            default -> false;
        };
    }

    static void dropColumn(Catalog catalog, IcebergTableHandle handle, String columnName) {
        Table icebergTable = loadTable(catalog, handle);
        List<String> removals = IcebergTypeMapper.columnPropertyPrefixes().stream()
                .map(prefix -> prefix + columnName).filter(icebergTable.properties()::containsKey).toList();
        commitColumnChange(icebergTable, update -> update.deleteColumn(columnName), Map.of(), removals);
        LOG.info("Dropped column '{}' from {}.{}", columnName,
                handle.schemaName(), handle.tableName());
    }

    static void renameColumn(Catalog catalog, IcebergTableHandle handle,
                             String oldName, String newName) {
        Table icebergTable = loadTable(catalog, handle);
        Map<String, String> updates = new LinkedHashMap<>();
        List<String> removals = new ArrayList<>();
        if (!oldName.equals(newName)) {
            for (String prefix : IcebergTypeMapper.columnPropertyPrefixes()) {
                String previous = prefix + oldName;
                String target = prefix + newName;
                String value = icebergTable.properties().get(previous);
                if (value != null) {
                    removals.add(previous);
                    updates.put(target, value);
                } else if (icebergTable.properties().containsKey(target)) {
                    removals.add(target);
                }
            }
        }
        commitColumnChange(icebergTable, update -> update.renameColumn(oldName, newName), updates, removals);
        LOG.info("Renamed column '{}' to '{}' in {}.{}", oldName, newName,
                handle.schemaName(), handle.tableName());
    }

    /** Publishes column-owned structural properties in the same SDK metadata transaction. */
    private static void commitColumnChange(Table table, Consumer<UpdateSchema> change,
            Map<String, String> updates, List<String> removals) {
        if (updates.isEmpty() && removals.isEmpty()) {
            var schema = table.updateSchema();
            change.accept(schema);
            schema.commit();
            return;
        }
        var transaction = table.newTransaction();
        var schema = transaction.updateSchema();
        change.accept(schema);
        schema.commit();
        var properties = transaction.updateProperties();
        removals.forEach(properties::remove);
        updates.forEach(properties::set);
        properties.commit();
        transaction.commitTransaction();
    }

    static void changeColumnType(Catalog catalog, IcebergTableHandle handle,
                                 String columnName, String newType) {
        Table icebergTable = loadTable(catalog, handle);
        Type icebergType = IcebergTypeMapper.toIcebergType(PangrovaType.fromSqlTypeName(newType));
        Types.NestedField existingField = icebergTable.schema().findField(columnName);
        if (existingField != null
                && existingField.type().typeId() == Type.TypeID.UNKNOWN) {
            icebergTable.updateSchema()
                    .deleteColumn(columnName)
                    .addColumn(columnName, icebergType)
                    .commit();
        } else {
            icebergTable.updateSchema()
                    .updateColumn(columnName, icebergType.asPrimitiveType())
                    .commit();
        }
        LOG.info("Changed column '{}' type to '{}' in {}.{}", columnName, newType,
                handle.schemaName(), handle.tableName());
    }

    /**
     * Creates one Iceberg namespace with exactly the declared properties.
     *
     * <p>A catalog that cannot persist namespace properties is rejected for a non-empty
     * declaration instead of silently dropping it, and the persisted result is read back so a
     * catalog that merely echoes the request cannot be reported as a successful creation.</p>
     *
     * @param catalog    the Iceberg catalog owning the namespace
     * @param schemaName the namespace to create
     * @param properties the properties that must be persisted with the namespace
     * @throws SchemaAlreadyExistsException when the namespace already exists
     */
    static void createSchema(Catalog catalog, String schemaName, Map<String, String> properties) {
        SupportsNamespaces nsCatalog = requireNamespaceCatalog(catalog, "createSchema");
        Namespace namespace = Namespace.of(schemaName);
        Map<String, String> declared = properties == null ? Map.of() : Map.copyOf(properties);
        if (nsCatalog.namespaceExists(namespace)) {
            throw new SchemaAlreadyExistsException(schemaName);
        }
        try {
            nsCatalog.createNamespace(namespace, declared);
        } catch (AlreadyExistsException exists) {
            throw new SchemaAlreadyExistsException(schemaName, exists);
        } catch (UnsupportedOperationException unpersistable) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "Iceberg catalog cannot persist schema properties for '" + schemaName + "'", unpersistable);
        }
        Map<String, String> persisted = loadNamespaceProperties(nsCatalog, schemaName);
        for (Map.Entry<String, String> entry : declared.entrySet()) {
            if (!entry.getValue().equals(persisted.get(entry.getKey()))) {
                throw new ConnectorException(PangrovaErrorCode.CONNECTOR_DDL_FAILED,
                        "Iceberg schema property '" + entry.getKey() + "' was not persisted for " + schemaName);
            }
        }
        LOG.info("Created Iceberg namespace '{}'", schemaName);
    }

    /**
     * Removes one Iceberg namespace that owns no objects.
     *
     * @param catalog    the Iceberg catalog owning the namespace
     * @param schemaName the namespace to remove
     * @throws SchemaNotFoundException when the namespace does not exist
     * @throws SchemaNotEmptyException when the namespace still owns tables, views or child namespaces
     */
    static void dropSchema(Catalog catalog, String schemaName) {
        SupportsNamespaces nsCatalog = requireNamespaceCatalog(catalog, "dropSchema");
        Namespace namespace = Namespace.of(schemaName);
        if (!nsCatalog.namespaceExists(namespace)) {
            throw new SchemaNotFoundException(schemaName);
        }
        final boolean dropped;
        try {
            dropped = nsCatalog.dropNamespace(namespace);
        } catch (NamespaceNotEmptyException notEmpty) {
            throw new SchemaNotEmptyException(schemaName, notEmpty);
        } catch (NoSuchNamespaceException absent) {
            throw new SchemaNotFoundException(schemaName, absent);
        }
        if (!dropped || nsCatalog.namespaceExists(namespace)) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_DDL_FAILED,
                    "Iceberg schema drop outcome could not be established: " + schemaName);
        }
        LOG.info("Dropped Iceberg namespace '{}'", schemaName);
    }

    /**
     * Reads the namespace properties this catalog actually published for one schema.
     *
     * @param catalog    the Iceberg catalog owning the namespace
     * @param schemaName the namespace to read
     * @return the properties this catalog published, present even when the published set is empty
     * @throws SchemaNotFoundException when the namespace does not exist
     */
    static Optional<Map<String, String>> schemaProperties(Catalog catalog, String schemaName) {
        SupportsNamespaces nsCatalog = requireNamespaceCatalog(catalog, "schemaProperties");
        return Optional.of(loadNamespaceProperties(nsCatalog, schemaName));
    }

    /**
     * Applies property updates and removals to one existing Iceberg namespace.
     *
     * <p>Current metadata is read first so that only removals that exist are sent to the catalog,
     * and the result is verified against the managed CAS receipt or external catalog post-state.</p>
     *
     * @param catalog    the Iceberg catalog owning the namespace
     * @param schemaName the namespace to mutate
     * @param updates    the properties to set
     * @param removals   the property keys requested for removal
     * @return the keys actually updated, actually removed, and requested but absent
     * @throws SchemaNotFoundException when the namespace does not exist
     */
    static SchemaPropertyMutation alterSchemaProperties(Catalog catalog, String schemaName,
                                                        Map<String, String> updates, List<String> removals) {
        SupportsNamespaces nsCatalog = requireNamespaceCatalog(catalog, "alterSchemaProperties");
        Namespace namespace = Namespace.of(schemaName);
        MetaIcebergCatalog.NamespaceProperties managed;
        try {
            managed = nsCatalog instanceof MetaIcebergCatalog meta ? meta.namespaceProperties(namespace) : null;
        } catch (NoSuchNamespaceException absent) {
            throw new SchemaNotFoundException(schemaName, absent);
        }
        Map<String, String> current = managed == null
                ? loadNamespaceProperties(nsCatalog, schemaName) : managed.properties();
        Map<String, String> requestedUpdates = updates == null ? Map.of() : Map.copyOf(updates);
        List<String> requestedRemovals = removals == null ? List.of() : List.copyOf(removals);

        List<String> presentRemovals = new ArrayList<>();
        List<String> missingRemovals = new ArrayList<>();
        for (String key : requestedRemovals) {
            if (current.containsKey(key)) {
                presentRemovals.add(key);
            } else {
                missingRemovals.add(key);
            }
        }

        Set<String> removalKeys = new LinkedHashSet<>(presentRemovals);
        if (managed != null) {
            // The managed authority can commit both lists atomically. Its
            // canonical operation applies removals first, then updates.
            removalKeys.removeAll(requestedUpdates.keySet());
            presentRemovals = List.copyOf(removalKeys);
            if (!requestedUpdates.isEmpty() || !presentRemovals.isEmpty()) {
                managed.apply(requestedUpdates, presentRemovals);
            }
            return new SchemaPropertyMutation(List.copyOf(requestedUpdates.keySet()),
                    presentRemovals, missingRemovals);
        }

        try {
            if (!requestedUpdates.isEmpty()) {
                nsCatalog.setProperties(namespace, requestedUpdates);
            }
            if (!removalKeys.isEmpty()) {
                nsCatalog.removeProperties(namespace, removalKeys);
            }
        } catch (NoSuchNamespaceException absent) {
            throw new SchemaNotFoundException(schemaName, absent);
        }

        Map<String, String> after = loadNamespaceProperties(nsCatalog, schemaName);
        List<String> updated = new ArrayList<>();
        for (Map.Entry<String, String> entry : requestedUpdates.entrySet()) {
            if (removalKeys.contains(entry.getKey())) {
                continue;
            }
            if (!entry.getValue().equals(after.get(entry.getKey()))) {
                throw new ConnectorException(PangrovaErrorCode.CONNECTOR_DDL_FAILED,
                        "Iceberg schema property '" + entry.getKey() + "' was not persisted for " + schemaName);
            }
            updated.add(entry.getKey());
        }
        List<String> removed = new ArrayList<>();
        for (String key : presentRemovals) {
            if (after.containsKey(key)) {
                throw new ConnectorException(PangrovaErrorCode.CONNECTOR_DDL_FAILED,
                        "Iceberg schema property '" + key + "' was not removed from " + schemaName);
            }
            removed.add(key);
        }
        LOG.info("event=schema_properties_altered schema={} updated={} removed={} missing={}",
                schemaName, updated.size(), removed.size(), missingRemovals.size());
        return new SchemaPropertyMutation(updated, removed, missingRemovals);
    }

    private static SupportsNamespaces requireNamespaceCatalog(Catalog catalog, String operation) {
        Objects.requireNonNull(catalog, "catalog must not be null");
        if (catalog instanceof SupportsNamespaces nsCatalog) {
            return nsCatalog;
        }
        throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                "Iceberg catalog " + catalog.getClass().getName()
                        + " does not support namespaces, so " + operation + " cannot be established");
    }

    private static Map<String, String> loadNamespaceProperties(SupportsNamespaces nsCatalog, String schemaName) {
        try {
            return Map.copyOf(nsCatalog.loadNamespaceMetadata(Namespace.of(schemaName)));
        } catch (NoSuchNamespaceException absent) {
            throw new SchemaNotFoundException(schemaName, absent);
        }
    }

    static void setPartitionSpec(Catalog catalog, IcebergTableHandle handle,
                                 List<Map.Entry<String, List<String>>> transforms) {
        Table icebergTable = loadTable(catalog, handle);
        org.apache.iceberg.UpdatePartitionSpec updateSpec = icebergTable.updateSpec();
        removeExistingFields(icebergTable, updateSpec);
        applyTransforms(transforms, updateSpec);
        IcebergManifestCompatibility.requireSpec(updateSpec.apply());
        updateSpec.commit();
        LOG.info("event=partition_spec_updated table={}.{} transforms={}",
                handle.schemaName(), handle.tableName(), transforms.size());
    }

    private static void removeExistingFields(Table table,
                                             org.apache.iceberg.UpdatePartitionSpec updateSpec) {
        for (org.apache.iceberg.PartitionField field : table.spec().fields()) {
            updateSpec.removeField(field.name());
        }
    }

    private static void applyTransforms(List<Map.Entry<String, List<String>>> transforms,
                                        org.apache.iceberg.UpdatePartitionSpec updateSpec) {
        for (var transform : transforms) {
            String funcName = transform.getKey();
            List<String> args = transform.getValue();
            if (funcName == null || funcName.isEmpty()) {
                // Identity transform — partition by raw column value
                updateSpec.addField(args.get(0));
            } else {
                applyNamedTransform(updateSpec, funcName, args);
            }
        }
    }

    private static void applyNamedTransform(org.apache.iceberg.UpdatePartitionSpec updateSpec,
                                            String funcName, List<String> args) {
        String colName = args.get(0);
        switch (funcName.toLowerCase(Locale.ROOT)) {
            case "year" -> updateSpec.addField(Expressions.year(colName));
            case "month" -> updateSpec.addField(Expressions.month(colName));
            case "day" -> updateSpec.addField(Expressions.day(colName));
            case "hour" -> updateSpec.addField(Expressions.hour(colName));
            case "bucket" -> applyBucketTransform(updateSpec, args);
            case "truncate" -> {
                int width = args.size() > 1 ? parseIntArg(args.get(args.size() - 1), 10) : 10;
                updateSpec.addField(Expressions.truncate(colName, width));
            }
            default -> throw new UnsupportedOperationException(
                    "Unsupported partition transform: " + funcName);
        }
    }

    private static void applyBucketTransform(org.apache.iceberg.UpdatePartitionSpec updateSpec,
                                             List<String> args) {
        int numBuckets = args.size() > 1 ? parseIntArg(args.get(args.size() - 1), 16) : 16;
        if (args.size() <= 2) {
            updateSpec.addField(Expressions.bucket(args.get(0), numBuckets));
            return;
        }
        for (int i = 0; i < args.size() - 1; i++) {
            updateSpec.addField(Expressions.bucket(args.get(i), numBuckets));
        }
    }

    private static int parseIntArg(String arg, int defaultValue) {
        try {
            return Integer.parseInt(arg.trim());
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    private static Table loadTable(Catalog catalog, IcebergTableHandle handle) {
        TableIdentifier id = TableIdentifier.of(handle.schemaName(), handle.tableName());
        return catalog.loadTable(id);
    }
}
