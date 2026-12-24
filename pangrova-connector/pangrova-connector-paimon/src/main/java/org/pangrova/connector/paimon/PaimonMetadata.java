package org.pangrova.connector.paimon;

import org.pangrova.connector.paimon.enums.PaimonSystemTableKind;
import org.pangrova.connector.api.compaction.CompactionMaintenanceProvider;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.connector.paimon.scan.PaimonReadSchema;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.paimon.handle.PaimonOutputTableHandle;
import org.pangrova.connector.paimon.handle.PaimonTableHandle;
import org.pangrova.connector.paimon.handle.PaimonTableHandleFactory;
import org.pangrova.connector.paimon.handle.PaimonSystemTableHandle;
import org.pangrova.connector.paimon.handle.PaimonFilesTableHandle;
import org.pangrova.connector.paimon.handle.PaimonBranchTableHandle;
import org.pangrova.connector.paimon.handle.PaimonColumnHandle;
import org.pangrova.connector.paimon.type.PaimonTypeMapper;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SnapshotExpirationArgumentPolicy;
import org.pangrova.connector.api.metadata.SchemaPropertyMutation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.ExternalSourceRegistrationService;
import org.pangrova.connector.api.enums.MetadataTableKind;
import org.pangrova.connector.api.metadata.MetadataTableListing;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.FileStoreTable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Paimon metadata implementation delegating to real Paimon Catalog API.
 * Acts as anti-corruption layer: Paimon SDK types stay within this module.
 */
public class PaimonMetadata implements CompactionMaintenanceProvider, ConnectorMetadata,
        org.pangrova.connector.api.metadata.DistributedWriteStagingCleanup,
        org.pangrova.connector.api.metadata.DistributedWritePublicationMetadata {

    private static final Logger LOG = LoggerFactory.getLogger(PaimonMetadata.class);

    private final Catalog catalog;
    private final PaimonSplitRegistry splitRegistry;
    private final String catalogName;
    private final PaimonProcedureExecutor procedures;
    private final PaimonCommitNotifier commitNotifier;
    private final PaimonWriteLifecycle writes;
    private final Optional<ExternalSourceRegistrationService> externalRegistration;
    private final org.pangrova.connector.paimon.index.PaimonNativeIndexEvaluator nativeIndexEvaluator =
            new org.pangrova.connector.paimon.index.PaimonNativeIndexEvaluator();

    /** Creates a metadata instance with a catalog borrowed from its owning connector. */
    public PaimonMetadata(Catalog catalog, String catalogName, PaimonSplitRegistry splitRegistry) {
        this(catalog, catalogName, splitRegistry, PaimonConnectorFactory.defaultTempDir());
    }

    PaimonMetadata(Catalog catalog, String catalogName, PaimonSplitRegistry splitRegistry, String tempDir) {
        this(catalog, catalogName, splitRegistry, tempDir, Optional.empty());
    }

    PaimonMetadata(Catalog catalog, String catalogName, PaimonSplitRegistry splitRegistry, String tempDir,
            Optional<ExternalSourceRegistrationService> externalRegistration) {
        this.catalog = catalog;
        this.externalRegistration = java.util.Objects.requireNonNull(externalRegistration);
        this.splitRegistry = java.util.Objects.requireNonNull(splitRegistry, "splitRegistry");
        this.catalogName = catalogName;
        this.procedures = new PaimonProcedureExecutor(catalog, tempDir);
        this.commitNotifier = new PaimonCommitNotifier(catalogName);
        this.writes = new PaimonWriteLifecycle(catalog, catalogName, commitNotifier);
    }

    @Override public Optional<ExternalSourceRegistrationService> externalSourceRegistration(ConnectorSession session) {
        return externalRegistration;
    }

    /** Opens the actual query scope; snapshots are selected separately for each accessed table. */
    @Override
    public synchronized void beginQuery(org.pangrova.connector.api.query.ConnectorQueryAuthority authority) {
        splitRegistry.beginQuery(authority);
    }

    /**
     * Unpins the snapshot for the query and clears the boundsCache
     * to release memory held for file-level statistics.
     */
    @Override
    public synchronized void cleanupQuery(org.pangrova.connector.api.query.ConnectorQueryAuthority authority) {
        splitRegistry.releaseQuery(authority);
        String queryId = authority.queryId();
        nativeIndexEvaluator.clearCache();
        LOG.debug("event=cleanup_query queryId={} catalog={}", queryId, catalogName);
    }

    @Override
    public List<String> listSchemaNames(ConnectorSession session) {
        return catalog.listDatabases();
    }

    @Override
    public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName) {
        return schemaName
                .map(this::listTablesInSchema)
                .orElseGet(this::listAllTables);
    }

    @Override
    public Optional<TableIdentity> getTableIdentity(
            ConnectorSession session, ConnectorTableHandle table) {
        if (table instanceof PaimonTableHandle handle) {
            FileStoreTable fileStore = loadFileStore(handle);
            return Optional.of(new TableIdentity(
                    "PAIMON", fileStore.uuid(), fileStore.location().toString(),
                    PaimonMaterializationSourceProvider.schemaFingerprint(fileStore.schema())));
        }
        PaimonTableHandle base;
        boolean unbound;
        if (table instanceof PaimonPartitionReadBinder.Handle partitions) {
            base = partitions.base();
            unbound = partitions.input().isEmpty();
        } else if (table instanceof PaimonSystemTableHandle system) {
            base = system.baseTable();
            unbound = !system.bound();
        } else if (table instanceof PaimonFilesTableHandle files) {
            base = files.baseTable();
            unbound = !files.bound();
        } else if (table instanceof PaimonBranchTableHandle branches) {
            base = branches.baseTable();
            unbound = !branches.bound();
        } else {
            return Optional.empty();
        }
        var source = PaimonMetadataBase.requireCurrent(catalog, base, unbound);
        return Optional.of(new TableIdentity("PAIMON", source.uuid(), source.location().toString(),
                PaimonTableIdentity.schemaFingerprint(source.schema())));
    }

    @Override
    public Optional<TableVersionToken> observeVersion(
            ConnectorSession session, ConnectorTableHandle table) {
        if (!(table instanceof PaimonTableHandle handle)) {
            return Optional.empty();
        }
        FileStoreTable fileStore = loadFileStore(handle);
        return Optional.of(PaimonReadBinder.version(fileStore, fileStore.snapshotManager().latestSnapshot()));
    }

    @Override
    public org.pangrova.connector.api.metadata.table.TableCapabilities getTableCapabilities(
            ConnectorSession session, ConnectorTableHandle table) {
        return table instanceof PaimonTableHandle
                ? PaimonTableHandle.CAPABILITIES
                : org.pangrova.connector.api.metadata.table.TableCapabilities.UNSUPPORTED;
    }

    private FileStoreTable loadFileStore(PaimonTableHandle handle) {
        Table fresh = loadFreshTable(handle.schemaName(), handle.tableName());
        if (!(fresh instanceof FileStoreTable fileStore)) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "Table control identity requires a Paimon FileStoreTable: "
                            + handle.schemaName() + "." + handle.tableName());
        }
        return fileStore;
    }

    @Override
    public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName) {
        // Compatibility entry point for existing callers of the decorated-name SPI.
        var kind = MetadataTableKind.fromTableName(tableName.table());
        if (kind.isPresent() && supportsNativeMetadata(kind.orElseThrow())) {
            return getMetadataTableHandle(session,
                    new SchemaTableName(tableName.schema(), MetadataTableKind.baseTableName(tableName.table())),
                    kind.orElseThrow());
        }
        if (tableName.table().indexOf('$') >= 0) {
            // Untyped dollar names must not silently select a physical table.
            return null;
        }
        return getPhysicalTableHandle(session, tableName);
    }

    @Override
    public ConnectorTableHandle getPhysicalTableHandle(ConnectorSession session, SchemaTableName tableName) {
        try {
            Table table = PaimonTableIdentity.loadPhysical(catalog, tableName.schema(), tableName.table());
            return PaimonTableHandleFactory.fromTable(tableName.schema(), tableName.table(), table);
        } catch (Catalog.TableNotExistException missing) {
            LOG.debug("Table not found: {}", tableName);
            return null;
        }
    }

    @Override
    public ConnectorTableHandle getMetadataTableHandle(ConnectorSession session, SchemaTableName base,
            MetadataTableKind kind) {
        if (base.table().indexOf('$') >= 0 || !supportsNativeMetadata(kind)) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "Unsupported Paimon metadata relation: " + kind.suffix());
        }
        try {
            return nativeMetadataHandle(base.schema(), base.table(), kind.suffix());
        } catch (Catalog.TableNotExistException missing) {
            return null;
        }
    }

    private static boolean supportsNativeMetadata(MetadataTableKind kind) {
        return switch (kind) {
            case FILES, PARTITIONS, BRANCHES, SNAPSHOTS, TAGS, OPTIONS, SCHEMAS -> true;
            default -> false;
        };
    }

    private ConnectorTableHandle nativeMetadataHandle(String schema, String name, String suffix)
            throws Catalog.TableNotExistException {
        Table base = PaimonTableIdentity.loadPhysical(catalog, schema, name);
        if (!(base instanceof FileStoreTable)) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "Paimon system tables require a physical base table");
        }
        var handle = PaimonTableHandleFactory.fromTable(schema, name, base);
        return switch (suffix) {
            case "files" -> PaimonFilesTableHandle.selector(handle);
            case "partitions" -> PaimonPartitionReadBinder.Handle.selector(handle);
            case "branches" -> PaimonBranchTableHandle.selector(handle);
            default -> PaimonSystemTableHandle.selector(handle,
                    PaimonSystemTableKind.valueOf(suffix.toUpperCase(java.util.Locale.ROOT)));
        };
    }

    @Override
    public OptionalLong resolveRefSnapshotId(
            ConnectorSession session, SchemaTableName tableName, String refType, String refName) {
        if (!"TAG".equals(refType) || refName == null || refName.isBlank()) {
            return OptionalLong.empty();
        }
        try {
            Table table = PaimonTableIdentity.loadPhysical(catalog, tableName.schema(), tableName.table());
            if (!(table instanceof FileStoreTable fileStore)) {
                return OptionalLong.empty();
            }
            var tag = fileStore.tagManager().get(refName);
            return tag.isPresent() ? OptionalLong.of(tag.orElseThrow().id()) : OptionalLong.empty();
        } catch (Catalog.TableNotExistException missing) {
            return OptionalLong.empty();
        }
    }

    @Override
    public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table) {
        if (table instanceof PaimonPartitionReadBinder.Handle partitions) return partitions.metadata();
        if (table instanceof PaimonBranchTableHandle branches) {
            var columns = branches.typedColumns();
            return new ConnectorTableMetadata(
                    new SchemaTableName(branches.baseTable().schemaName(), branches.tableName()),
                    columns.stream().map(ConnectorTableMetadata.Column::name).toList(),
                    columns, Map.of());
        }
        if (table instanceof PaimonFilesTableHandle files) {
            var columns = files.typedColumns();
            return new ConnectorTableMetadata(new SchemaTableName(files.baseTable().schemaName(), files.tableName()),
                    columns.stream().map(ConnectorTableMetadata.Column::name).toList(), columns, Map.of());
        }
        if (table instanceof PaimonSystemTableHandle system) {
            var columns = system.typedColumns();
            return new ConnectorTableMetadata(
                    new SchemaTableName(system.baseTable().schemaName(), system.tableName()),
                    columns.stream().map(ConnectorTableMetadata.Column::name).toList(),
                    columns, Map.of());
        }
        PaimonTableHandle handle = (PaimonTableHandle) table;
        var schema = readSchema(handle);
        var typedColumns = PaimonTypeMapper.toPangrovaColumns(schema.rowType(), schema.options());
        List<String> columnNames = typedColumns.stream()
                .map(ConnectorTableMetadata.Column::name)
                .toList();
        SchemaTableName name = new SchemaTableName(handle.schemaName(), handle.tableName());
        return new ConnectorTableMetadata(name, columnNames, typedColumns, schema.options());
    }

    @Override
    public List<FileColumnDeclaration> getFileColumnDeclarations(ConnectorSession session, ConnectorTableHandle table) {
        return getTableReadMetadata(session, table).requireExactDeclaration().fileColumns();
    }

    @Override
    public ConnectorTableReadMetadata getTableReadMetadata(
            ConnectorSession session, ConnectorTableHandle table) {
        return new ConnectorTableReadMetadata(getTableMetadata(session, table),
                TableDeclarationEvidence.EXACT);
    }

    @Override
    public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle table) {
        if (!(table instanceof PaimonTableHandle)) {
            Map<String, ColumnHandle> columns = new java.util.LinkedHashMap<>();
            int fieldId = 1;
            for (var column : getTableMetadata(session, table).typedColumns()) {
                columns.put(column.name(), new PaimonColumnHandle(fieldId++, column.name(), column.type()));
            }
            return Map.copyOf(columns);
        }
        PaimonTableHandle handle = (PaimonTableHandle) table;
        return readSchema(handle).columnHandles();
    }

    @Override
    public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle table) {
        var binding = bindRead(session, table);
        if (!(binding.handle() instanceof PaimonTableHandle handle) || handle.primaryKeys().isEmpty()
                || handle.incrementalRange().isPresent() || handle.snapshotId().isEmpty()) {
            return binding.statistics();
        }
        return session.getQueryAuthority()
                .map(authority -> PaimonReadBinder.keyedStatistics(catalog, handle, binding, authority))
                .orElseGet(() -> new TableStatistics(-1, -1, binding.statistics().columnStats()));
    }

    @Override
    public ConnectorReadSelection bindRead(ConnectorSession session, ConnectorTableHandle table) {
        if (table instanceof PaimonPartitionReadBinder.Handle partitions) {
            return PaimonPartitionReadBinder.bind(catalog, partitions,
                    new PaimonPartitionDeletionIndex.Admission(session, splitRegistry));
        }
        if (table instanceof PaimonFilesTableHandle files) {
            return PaimonFilesReadBinder.bind(catalog, files,
                    new PaimonPartitionDeletionIndex.Admission(session, splitRegistry));
        }
        if (table instanceof PaimonBranchTableHandle branches) {
            return PaimonBranchReadBinder.bind(catalog, branches);
        }
        if (table instanceof PaimonSystemTableHandle system) {
            return PaimonSystemReadBinder.bind(catalog, system);
        }
        var selector = (PaimonTableHandle) table;
        return session.getQueryAuthority().map(authority -> splitRegistry.bindRead(authority, selector,
                () -> PaimonReadBinder.bind(catalog, selector)))
                .orElseGet(() -> PaimonReadBinder.bind(catalog, selector));
    }

    @Override
    public void validateReadBinding(ConnectorSession session,
            ConnectorReadSelection binding) {
        if (binding.handle() instanceof PaimonPartitionReadBinder.Handle partitions) {
            PaimonPartitionReadBinder.validate(catalog, partitions, binding,
                    new PaimonPartitionDeletionIndex.Admission(session, splitRegistry));
            return;
        }
        if (binding.handle() instanceof PaimonBranchTableHandle) {
            PaimonBranchReadBinder.validate(catalog, binding);
            return;
        }
        if (binding.handle() instanceof PaimonFilesTableHandle) {
            PaimonFilesReadBinder.validate(catalog, binding,
                    new PaimonPartitionDeletionIndex.Admission(session, splitRegistry));
            return;
        }
        if (binding.handle() instanceof PaimonSystemTableHandle) {
            PaimonSystemReadBinder.validate(catalog, binding);
            return;
        }
        PaimonReadBinder.validate(catalog, binding);
    }

    boolean ownsReadContext(Catalog candidateCatalog, PaimonSplitRegistry candidateRegistry) {
        return getClass() == PaimonMetadata.class && catalog == candidateCatalog && splitRegistry == candidateRegistry;
    }

    @Override
    public ConnectorOutputTableHandle createTable(ConnectorSession session, ConnectorTableMetadata metadata) {
        return writes.create(metadata);
    }

    @Override
    public ConnectorOutputTableHandle beginInsert(ConnectorSession session, ConnectorTableHandle table) {
        return writes.insert((PaimonTableHandle) table);
    }

    @Override
    public ConnectorOutputTableHandle beginMerge(ConnectorSession session, ConnectorTableHandle table) {
        return writes.merge((PaimonTableHandle) table);
    }

    @Override
    public boolean supportsCdcMutations() {
        return true;
    }

    @Override
    public ConnectorOutputTableHandle beginOverwrite(ConnectorSession session, ConnectorTableHandle table) {
        return writes.overwrite((PaimonTableHandle) table);
    }

    @Override
    public ConnectorOutputTableHandle beginOverwrite(ConnectorSession session,
                                                     ConnectorTableHandle table,
                                                     java.util.Map<String, String> staticPartition) {
        return writes.overwrite((PaimonTableHandle) table, staticPartition);
    }

    @Override
    public ConnectorOutputTableHandle beginDelete(ConnectorSession session, ConnectorTableHandle table) {
        return writes.delete((PaimonTableHandle) table);
    }

    @Override
    public void deleteByFilter(ConnectorSession session,
                                ConnectorTableHandle table,
                                org.pangrova.connector.api.metadata.DeleteFilter filter) {
        writes.deleteByFilter((PaimonTableHandle) table, filter);
    }

    @Override
    public org.pangrova.connector.api.write.CommittedWrite finishDistributedWrite(ConnectorSession session,
                                       ConnectorOutputTableHandle outputHandle,
                                       java.util.List<byte[]> fragments) {
        throw new UnsupportedOperationException(
                "Paimon distributed commit requires a durable commit context");
    }

    @Override
    public org.pangrova.connector.api.write.CommittedWrite finishDistributedWrite(ConnectorSession session,
                                       ConnectorOutputTableHandle outputHandle,
                                       java.util.List<byte[]> fragments,
                                       DistributedWriteCommitContext context) {
        return writes.finish(session, (PaimonOutputTableHandle) outputHandle, fragments, context);
    }

    @Override
    public boolean requiresPublicationClaim() { return true; }

    @Override
    public org.pangrova.connector.api.commit.NativeWritePublication finishDistributedWriteWithPublication(
            ConnectorSession session, ConnectorOutputTableHandle outputHandle,
            java.util.List<byte[]> fragments, DistributedWriteCommitContext context) {
        java.util.Objects.requireNonNull(context, "Required publication needs its exact commit context");
        var handle = (PaimonOutputTableHandle) outputHandle;
        if (handle.authoritativeAppend().isPresent()) {
            throw new IllegalStateException("Retained Paimon APPEND must be published by its original catalog owner");
        }
        var finished = writes.finishWithPublication(session, handle, fragments, context);
        var snapshot = finished.publication().orElseThrow(() ->
                new IllegalStateException("Required Paimon publication has no committed snapshot"));
        byte[] digest = org.pangrova.common.crypto.Sha256Digests.sha256()
                .digest(snapshot.toJson().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        return new org.pangrova.connector.api.commit.NativeWritePublication(
                new org.pangrova.connector.api.commit.NativeWriteFinalization(
                        org.pangrova.connector.api.enums.NativeWriteCommitOutcome.COMMITTED,
                        snapshot.id(), digest),
                finished.committed());
    }

    @Override
    public boolean reclaimObservedStaging(ConnectorSession session, ConnectorOutputTableHandle verifiedOutput,
            java.util.List<byte[]> fragments, DistributedWriteCommitContext context) {
        return writes.reclaimObservedStaging(session, (PaimonOutputTableHandle) verifiedOutput, fragments, context);
    }

    org.pangrova.connector.api.metadata.NativePhysicalWriteProvider physicalWriteProvider() {
        return writes.physical();
    }

    @Override
    public void dropTable(ConnectorSession session, ConnectorTableHandle table) {
        PaimonTableHandle handle = (PaimonTableHandle) table;
        Identifier id = PaimonTableIdentity.physicalIdentifier(catalog, handle.schemaName(), handle.tableName());
        try {
            catalog.dropTable(id, false);
            LOG.info("event=paimon_table_dropped schema={} table={}", handle.schemaName(), handle.tableName());
        } catch (Catalog.TableNotExistException e) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_TABLE_NOT_FOUND,
                    "Table not found for drop: " + id, e);
        }
    }

    @Override
    public void renameTable(ConnectorSession session, ConnectorTableHandle table,
                            String newSchemaName, String newTableName) {
        PaimonTableHandle handle = (PaimonTableHandle) table;
        Identifier from = PaimonTableIdentity.physicalIdentifier(catalog, handle.schemaName(), handle.tableName());
        Identifier to = PaimonTableIdentity.physicalIdentifier(catalog, newSchemaName, newTableName);
        try {
            // F-SPI-001: Paimon's catalog supports table rename — expose it instead of the SPI
            // default that throws UnsupportedOperationException (closing the capability-matrix gap).
            catalog.renameTable(from, to, false);
            LOG.info("event=paimon_table_renamed fromSchema={} fromTable={} toSchema={} toTable={}",
                    handle.schemaName(), handle.tableName(), newSchemaName, newTableName);
        } catch (Catalog.TableNotExistException e) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_TABLE_NOT_FOUND,
                    "Table not found for rename: " + from, e);
        } catch (Catalog.TableAlreadyExistException e) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_TABLE_ALREADY_EXISTS,
                    "Target table already exists for rename: " + to, e);
        }
    }

    @Override
    public void createSchema(ConnectorSession session, String schemaName, Map<String, String> properties) {
        PaimonDdlOperations.createSchema(catalog, schemaName, properties);
    }

    @Override
    public void dropSchema(ConnectorSession session, String schemaName) {
        PaimonDdlOperations.dropSchema(catalog, schemaName);
    }

    @Override
    public Optional<Map<String, String>> schemaProperties(ConnectorSession session, String schemaName) {
        return PaimonDdlOperations.schemaProperties(catalog, schemaName);
    }

    @Override
    public SchemaPropertyMutation alterSchemaProperties(
            ConnectorSession session, String schemaName,
            Map<String, String> updates, List<String> removals) {
        return PaimonDdlOperations.alterSchemaProperties(catalog, schemaName, updates, removals);
    }

    public String getCatalogName() {
        return catalogName;
    }

    @Override
    public Optional<MetadataTableListing> getMetadataListing(ConnectorSession session, MetadataTableKind requested) {
        return switch (requested) {
            case SNAPSHOTS, TAGS, BRANCHES, OPTIONS, SCHEMAS, FILES, PARTITIONS ->
                Optional.of(new MetadataTableListing(requested));
            default -> Optional.empty();
        };
    }

    @Override
    public java.util.Optional<org.pangrova.connector.api.metadata.ConnectorSystemTable> getSystemTable(
            ConnectorSession session, ConnectorTableHandle table, String systemTableName) {
        PaimonTableHandle handle = (PaimonTableHandle) table;
        Table paimonTable = loadFreshTable(handle.schemaName(), handle.tableName());
        return PaimonSystemTables.resolve(paimonTable, systemTableName);
    }

    @Override
    public void addColumn(ConnectorSession session, ConnectorTableHandle table,
                          String columnName, PangrovaType columnType) {
        PaimonDdlOperations.addColumn(catalog, (PaimonTableHandle) table, columnName, columnType);
    }

    @Override
    public void addColumn(ConnectorSession session, ConnectorTableHandle table,
                          String columnName, PangrovaType columnType, Object defaultValue) {
        PaimonDdlOperations.addColumn(
                catalog, (PaimonTableHandle) table, columnName, columnType, defaultValue);
    }

    @Override
    public void addColumn(ConnectorSession session, ConnectorTableHandle table,
            ConnectorTableMetadata.Column column, Map<String, String> structuralProperties, Object defaultValue) {
        PaimonDdlOperations.addDeclaredColumn(
                catalog, (PaimonTableHandle) table, column, structuralProperties, defaultValue);
    }

    @Override
    public void dropColumn(ConnectorSession session, ConnectorTableHandle table,
                           String columnName) {
        PaimonDdlOperations.dropColumn(catalog, (PaimonTableHandle) table, columnName);
    }

    @Override
    public void renameColumn(ConnectorSession session, ConnectorTableHandle table,
                             String oldName, String newName) {
        PaimonDdlOperations.renameColumn(catalog, (PaimonTableHandle) table, oldName, newName);
    }

    @Override
    public void changeColumnType(ConnectorSession session, ConnectorTableHandle table,
                                 String columnName, org.pangrova.types.enums.PangrovaType newType) {
        PaimonDdlOperations.changeColumnType(catalog, (PaimonTableHandle) table, columnName, newType.name());
    }

    /**
     * Loads a fresh table from the catalog.
     * Used when SDK Table object is needed for operations.
     */
    private Table loadFreshTable(String schemaName, String tableName) {
        Identifier id = PaimonTableIdentity.physicalIdentifier(catalog, schemaName, tableName);
        try {
            return PaimonTableIdentity.loadFresh(catalog, id);
        } catch (Catalog.TableNotExistException e) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_TABLE_NOT_FOUND,
                    "Table not found: " + id, e);
        }
    }

    private PaimonReadSchema readSchema(PaimonTableHandle handle) {
        return PaimonReadSchema.resolve(handle, loadFreshTable(handle.schemaName(), handle.tableName()));
    }

    @Override
    public java.util.List<org.pangrova.connector.api.metadata.TableProcedure> listTableProcedures() {
        return PaimonTableProcedures.list();
    }

    @Override
    public Optional<SnapshotExpirationArgumentPolicy> snapshotExpirationArgumentPolicy(
            ConnectorSession session, ConnectorTableHandle table) {
        return Optional.of(SnapshotExpirationArgumentPolicy.countRange());
    }

    @Override
    public java.util.List<org.pangrova.types.value.TypedRow> executeProcedure(
            ConnectorSession session, String procedureName,
            java.util.Map<String, String> arguments) {
        return procedures.execute(procedureName, arguments);
    }

    @Override
    public java.util.List<org.pangrova.types.value.TypedRow> executeRetention(ConnectorSession session,
            String procedureName, Map<String, String> arguments,
            ConnectorMaintenanceRun run, Runnable requireAuthority) {
        requireAuthority.run();
        return procedures.executeRetention(procedureName, arguments, run, requireAuthority);
    }

    @Override
    public java.util.List<org.pangrova.types.value.TypedRow> executeCompaction(
            ConnectorSession session, Map<String, String> arguments, ConnectorMaintenanceRun run) {
        return procedures.executeCompact(arguments.getOrDefault("arg0", ""), Optional.of(run));
    }

    @Override
    public Optional<org.pangrova.connector.api.compaction.CompactionMaintenance> compactionMaintenance(
            ConnectorSession session, ConnectorTableHandle table, ConnectorMaintenanceRun run) {
        if (!(table instanceof PaimonTableHandle handle)) {
            return Optional.empty();
        }
        // Validate the selected target now; subsequent phases resolve fresh SDK metadata.
        loadFileStore(handle);
        var budget = new PaimonCompactionGroupBudget(1024, Long.MAX_VALUE, 1024, Long.MAX_VALUE);
        var spillDir = java.util.Objects.requireNonNull(procedures.tempDirectory());
        return Optional.of(new PaimonCompactionMaintenance(() -> loadFileStore(handle), budget,
                () -> java.nio.file.Path.of(spillDir)));
    }

    private List<SchemaTableName> listTablesInSchema(String schema) {
        try {
            return catalog.listTables(schema).stream()
                    .map(name -> new SchemaTableName(schema, name))
                    .toList();
        } catch (Catalog.DatabaseNotExistException e) {
            LOG.debug("Database not found: {}", schema);
            return List.of();
        }
    }

    private List<SchemaTableName> listAllTables() {
        return catalog.listDatabases().stream()
                .flatMap(db -> listTablesInSchema(db).stream())
                .toList();
    }

    // --- Index SPI overrides ---

    @Override
    public Optional<org.pangrova.connector.api.index.FileSystemAccessor> getFileSystemAccessor() {
        Catalog underlying = catalog;
        while (underlying instanceof org.apache.paimon.catalog.DelegateCatalog delegate) {
            underlying = delegate.wrapped();
        }
        if (underlying instanceof org.apache.paimon.catalog.AbstractCatalog filesystemCatalog) {
            return Optional.of(new org.pangrova.connector.paimon.fs.PaimonFileSystemAccessor(
                    filesystemCatalog.fileIO()));
        }
        return Optional.empty();
    }

    @Override
    public java.util.List<org.pangrova.connector.api.index.NativeIndexCapability> nativeIndexCapabilities() {
        return PaimonIndexAccessors.nativeIndexCapabilities();
    }

    @Override
    public java.util.List<String> listDataFiles(
            String targetCatalogName, String schemaName, String tableName) {
        return PaimonIndexAccessors.listDataFiles(catalog, schemaName, tableName);
    }

    @Override
    public java.util.Optional<org.pangrova.connector.api.index.NativeIndexEvaluator> getNativeIndexEvaluator() {
        return java.util.Optional.of(nativeIndexEvaluator);
    }

    /** Registers the connector's internal lifecycle callback without a data session. */
    public void registerCommitListener(org.pangrova.connector.api.index.CommitListener listener) {
        commitNotifier.register(listener);
    }

    @Override
    public java.util.Optional<org.pangrova.connector.api.index.SnapshotAwareMetadata> getSnapshotAwareMetadata(
            String schemaName, String tableName) {
        return PaimonIndexAccessors.getSnapshotAwareMetadata(catalog, schemaName, tableName);
    }

    @Override
    public Optional<org.pangrova.connector.api.metadata.ConnectorIndexCapabilities> getScopedIndexSupport(
            ConnectorSession session) {
        return Optional.of(new PaimonIndexCapabilities(this, catalog, PaimonIndexScope.capture(catalogName, session)));
    }

    @Override
    public java.util.List<org.pangrova.connector.api.index.statistics.DataFileStatistics> getFileStatistics(
            String targetCatalogName, String schemaName, String tableName,
            java.util.List<String> dataFilePaths) {
        return PaimonIndexAccessors.getFileStatistics(catalog, schemaName, tableName, dataFilePaths);
    }

    @Override
    public java.util.List<org.pangrova.connector.api.index.statistics.DataFileStatistics> getFileStatistics(
            String targetCatalogName, String schemaName, String tableName, String snapshotId,
            java.util.List<String> dataFilePaths) {
        java.util.Objects.requireNonNull(snapshotId, "snapshotId");
        return PaimonIndexAccessors.getFileStatistics(catalog, schemaName, tableName, snapshotId, dataFilePaths);
    }

    // --- Branch/Tag SPI overrides ---

    @Override
    public void createBranch(ConnectorSession session, ConnectorTableHandle table, String branchName,
            org.pangrova.connector.api.metadata.BranchCreationOptions options) {
        PaimonTableHandle handle = (PaimonTableHandle) table;
        PaimonBranchTagOperations.createBranch(
                loadFreshTable(handle.schemaName(), handle.tableName()), handle, branchName, options);
    }

    @Override
    public void dropBranch(ConnectorSession session, ConnectorTableHandle table, String branchName) {
        PaimonTableHandle handle = (PaimonTableHandle) table;
        PaimonBranchTagOperations.dropBranch(
                loadFreshTable(handle.schemaName(), handle.tableName()), handle, branchName);
    }

    @Override
    public void createTag(ConnectorSession session, ConnectorTableHandle table, String tagName) {
        PaimonTableHandle handle = (PaimonTableHandle) table;
        PaimonBranchTagOperations.createTag(
                loadFreshTable(handle.schemaName(), handle.tableName()), handle, tagName);
    }

    @Override
    public void dropTag(ConnectorSession session, ConnectorTableHandle table, String tagName) {
        PaimonTableHandle handle = (PaimonTableHandle) table;
        PaimonBranchTagOperations.dropTag(
                loadFreshTable(handle.schemaName(), handle.tableName()), handle, tagName);
    }

    @Override
    public Optional<ConnectorTableHandle> applyFilter(
            ConnectorSession session, ConnectorTableHandle table,
            org.pangrova.connector.api.metadata.Constraint constraint) {
        if (constraint.getDomains().isEmpty()) {
            return Optional.empty();
        }
        // Paimon supports partition pruning and key-range filtering.
        // The constraint is absorbed into the scan planning phase via the split manager.
        return Optional.of(table);
    }

    @Override
    public Optional<ConnectorTableHandle> applyLimit(
            ConnectorSession session, ConnectorTableHandle table, long limit) {
        if (table instanceof PaimonSystemTableHandle || table instanceof PaimonBranchTableHandle
                || table instanceof PaimonFilesTableHandle || table instanceof PaimonPartitionReadBinder.Handle) {
            return Optional.empty();
        }
        PaimonTableHandle handle = (PaimonTableHandle) table;
        if (handle.hasLimit() && handle.pushedLimit() <= limit) {
            return Optional.empty();
        }
        return Optional.of(handle.withLimit(limit));
    }

    @Override
    public Optional<ConnectorTableHandle> applyTopN(
            ConnectorSession session, ConnectorTableHandle table,
            org.pangrova.connector.api.metadata.TopNInfo topN) {
        // Paimon does not support sorted scans at the storage layer, so the engine
        // must still perform the sort. However, the limit portion of the top-N can be
        // absorbed to reduce the number of rows read from the source.
        return applyLimit(session, table, topN.topN());
    }

    @Override
    public void setPartitionSpec(ConnectorSession session, ConnectorTableHandle table,
                                 java.util.List<ConnectorMetadata.PartitionTransform> transforms) {
        PaimonTableHandle handle = (PaimonTableHandle) table;
        throw new UnsupportedOperationException(
                "Paimon does not support partition evolution on table "
                        + handle.schemaName() + "." + handle.tableName()
                        + ". Partition keys are fixed at creation time.");
    }
}
