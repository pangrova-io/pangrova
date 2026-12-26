package org.pangrova.connector.iceberg;

import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.enums.SnapshotReferenceType;
import org.pangrova.connector.iceberg.enums.IcebergSystemTableKind;
import org.pangrova.connector.iceberg.handle.IcebergColumnHandle;
import org.pangrova.connector.iceberg.handle.IcebergManifestTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergFileTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergPartitionTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergSystemTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;
import org.pangrova.connector.iceberg.index.IcebergNativeIndexEvaluator;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.enums.MetadataTableKind;
import org.pangrova.connector.api.metadata.MetadataTableListing;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorReadDiscovery;
import org.pangrova.connector.api.metadata.ConnectorSystemTable;
import org.pangrova.connector.api.metadata.SnapshotReference;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.RelationName;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.metadata.table.TableVersionToken;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Sole connector read SPI implementation; write and index lifecycles share these actual owners. */
abstract class IcebergReadMetadata implements ConnectorMetadata, QuerySnapshotRegistry {
    protected final IcebergCatalogTables catalogTables;
    protected final IcebergSnapshotPinManager pinManager;
    protected final IcebergNativeIndexEvaluator nativeIndexEvaluator = new IcebergNativeIndexEvaluator();
    protected final IcebergColumnAccessGuard encryptionGuard;
    private final Catalog catalog;
    final IcebergAcceptedReads acceptedReads;
    private final boolean exactTableNameLookup;
    private final CatalogExceptionClassifier exceptionClassifier = new CatalogExceptionClassifier();

    IcebergReadMetadata(Catalog catalog, String catalogName, long pinTtlMs, Set<String> accessibleKeys,
            boolean exactTableNameLookup, IcebergAcceptedReads reads) {
        this.acceptedReads = reads;
        this.catalog = reads.selectedInternal() ? null : catalog;
        this.exactTableNameLookup = exactTableNameLookup;
        this.catalogTables = new IcebergCatalogTables(this.catalog);
        this.pinManager = new IcebergSnapshotPinManager(catalogName, pinTtlMs, nativeIndexEvaluator::clearCache);
        this.encryptionGuard = new IcebergColumnAccessGuard(
                accessibleKeys == null ? Set.of() : Set.copyOf(accessibleKeys));
    }

    /** Run one catalog operation under the authenticated session actor when Meta owns the catalog. */
    protected final <T> T scopedSession(ConnectorSession session, Supplier<T> action) {
        if (catalog instanceof MetaIcebergCatalog) return IcebergCatalogSessionScope.run(session, action);
        return action.get();
    }

    protected final void scopedSession(ConnectorSession session, Runnable action) {
        if (catalog instanceof MetaIcebergCatalog) IcebergCatalogSessionScope.run(session, action);
        else action.run();
    }

    /**
     * Starts periodic eviction of expired pinned snapshots.
     * Must be called once during connector initialization with a shared scheduler.
     */
    public void startPinEviction(ScheduledExecutorService scheduler) {
        pinManager.startPinEviction(scheduler);
    }

    /** Registers a query so that subsequent snapshot pinning applies to it. */
    @Override
    public void beginQuery(org.pangrova.connector.api.query.ConnectorQueryAuthority authority) {
        try (var operation = authority.enterOperation()) {
            pinManager.beginQuery(authority.queryId());
        }
    }

    @Override
    public void pinSnapshotForQuery(String queryId, long snapshotId) {
        pinManager.pinSnapshotForQuery(queryId, snapshotId);
    }

    /** Pins a snapshot for a specific table within a query (F-CONNECTOR-08). */
    @Override
    public void pinSnapshotForQuery(String queryId, String schema, String table, long snapshotId) {
        pinManager.pinSnapshotForQuery(queryId, schema, table, snapshotId);
    }

    /** Unpins the snapshot for the query and releases index evaluator caches. */
    @Override
    public void cleanupQuery(org.pangrova.connector.api.query.ConnectorQueryAuthority authority) {
        if (!authority.isClosed()) throw new IllegalStateException("Iceberg cleanup requires closed query admission");
        authority.requireDrained();
        pinManager.cleanupQuery(authority.queryId());
    }

    /** Returns the pinned snapshot ID for the given query, or empty if none pinned. */
    @Override
    public Optional<Long> getPinnedSnapshot(String queryId) {
        return pinManager.getPinnedSnapshot(queryId);
    }

    /** Returns the pinned snapshot ID for a specific table within a query (F-CONNECTOR-08). */
    @Override
    public Optional<Long> getPinnedSnapshot(String queryId, String schema, String table) {
        return pinManager.getPinnedSnapshot(queryId, schema, table);
    }

    @Override
    public List<String> listSchemaNames(ConnectorSession session) {
        return scopedSession(session, () -> listSchemaNamesScoped(session));
    }
    private List<String> listSchemaNamesScoped(ConnectorSession session) {
        return acceptedReads.selectedInternal() ? acceptedReads.selectedSchemas(session)
                : catalogTables.listSchemaNames();
    }

    @Override
    public boolean hasExactSchemaName(ConnectorSession session, String schemaName) {
        return scopedSession(session, () -> hasExactSchemaNameScoped(session, schemaName));
    }
    private boolean hasExactSchemaNameScoped(ConnectorSession session, String schemaName) {
        if (acceptedReads.selectedInternal()) {
            return acceptedReads.selectedSchemaProperties(session, schemaName).isPresent();
        }
        // This catalog projects first-level Iceberg namespaces as SQL schemas.
        if (externalCatalog() instanceof SupportsNamespaces namespaces) {
            return !schemaName.isEmpty() && schemaName.indexOf('.') < 0
                    && namespaces.namespaceExists(Namespace.of(schemaName));
        }
        return externalCatalog().getClass() == JdbcCatalog.class && !schemaName.isEmpty()
                && schemaName.indexOf('.') < 0
                && ((JdbcCatalog) externalCatalog()).namespaceExists(Namespace.of(schemaName));
    }

    @Override
    public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName) {
        return scopedSession(session, () -> listTablesScoped(session, schemaName));
    }
    private List<SchemaTableName> listTablesScoped(ConnectorSession session, Optional<String> schemaName) {
        return acceptedReads.selectedInternal() ? acceptedReads.selectedTables(session, schemaName)
                : catalogTables.listTables(schemaName);
    }

    /**
     * This read-scoped view owns no schema lifecycle, so creation stays explicitly unsupported
     * rather than reporting a mutation that no write-capable owner performed.
     */
    @Override
    public void createSchema(ConnectorSession session, String schemaName, Map<String, String> properties) {
        scopedSession(session, () -> createSchemaScoped(session, schemaName, properties));
    }
    private void createSchemaScoped(ConnectorSession session, String schemaName, Map<String, String> properties) {
        throw new UnsupportedOperationException(
                "Iceberg read metadata view cannot create schema: " + schemaName);
    }

    /**
     * Reads the namespace properties this catalog actually published, proving absence from the
     * catalog itself instead of assuming that the requested spelling exists.
     */
    @Override
    public Optional<Map<String, String>> schemaProperties(ConnectorSession session, String schemaName) {
        return scopedSession(session, () -> schemaPropertiesScoped(session, schemaName));
    }
    private Optional<Map<String, String>> schemaPropertiesScoped(ConnectorSession session, String schemaName) {
        return acceptedReads.selectedInternal() ? acceptedReads.selectedSchemaProperties(session, schemaName)
                : IcebergDdlOperations.schemaProperties(externalCatalog(), schemaName);
    }

    @Override
    public boolean supportsExactTableNameLookup() {
        return exactTableNameLookup;
    }

    @Override
    public ConnectorReadDiscovery discoverRelation(ConnectorSession session, String schema, RelationName relation) {
        return scopedSession(session, () -> discoverRelationScoped(session, schema, relation));
    }
    private ConnectorReadDiscovery discoverRelationScoped(
            ConnectorSession session, String schema, RelationName relation) {
        if (relation.metadataKind().isEmpty() || !usesManifestSnapshot(relation.metadataKind().orElseThrow())) {
            return ConnectorMetadata.super.discoverRelation(session, schema, relation);
        }
        var kind = relation.metadataKind().orElseThrow();
        acceptedReads.requireOrdinarySystemTable(session, new SchemaTableName(schema, relation.base()));
        final Table frozen;
        try {
            frozen = IcebergFileReadSelector.frozen(IcebergCatalogTables.resolveTable(
                    externalCatalog(), TableIdentifier.of(schema, relation.base())));
        } catch (NoSuchTableException absent) {
            return null;
        }
        var base = IcebergTableHandleFactory.fromTable(schema, relation.base(), frozen);
        return new ConnectorReadDiscovery(this, base, (bindingSession, selector, check) -> {
            var selected = (IcebergTableHandle) selector;
            requireSameTable(base, selected);
            acceptedReads.requireOrdinarySystemTable(bindingSession, new SchemaTableName(schema, relation.base()));
            if (selected.incrementalRange().isPresent()) {
                throw new UnsupportedOperationException("Iceberg metadata reads require a single snapshot");
            }
            if (check != null) {
                check.accept(Optional.of(IcebergReadBinder.liveIdentity(currentMetadata(frozen))));
            }
            return IcebergReadBinder.bind(catalogTables, metadataHandle(kind, selected, frozen));
        }, (type, refName) -> IcebergSnapshotResolver.resolveRefSnapshotId(frozen, type, refName));
    }

    private static boolean usesManifestSnapshot(MetadataTableKind kind) {
        return switch (kind) {
            case MANIFESTS, FILES, ENTRIES, PARTITIONS -> true;
            default -> false;
        };
    }

    @Override
    public ConnectorReadDiscovery discoverRead(ConnectorSession session, SchemaTableName name) {
        return scopedSession(session, () -> discoverReadScoped(session, name));
    }
    private ConnectorReadDiscovery discoverReadScoped(ConnectorSession session, SchemaTableName name) {
        if (!acceptedReads.selectedInternal()
                && (externalCatalog().getClass() != JdbcCatalog.class || name.table().indexOf('$') >= 0)) {
            return ConnectorMetadata.super.discoverRead(session, name);
        }
        var accepted = acceptedReads.lookup(session, name, OptionalLong.empty());
        if (accepted.isPresent()) return acceptedReads.discover(this, session, accepted.get());
        var initial = acceptedReads.initialWriteSeed(session, name);
        if (initial.isPresent()) return acceptedReads.discoverInitial(this, session, initial.orElseThrow());
        if (acceptedReads.selectedInternal()) return null;
        // A direct JDBC load gives this compilation its own table operations.
        final Table table;
        try {
            table = externalCatalog().loadTable(TableIdentifier.of(name.schema(), name.table()));
        } catch (NoSuchTableException absent) {
            return null;
        }
        var handle = IcebergTableHandleFactory.fromTable(name.schema(), name.table(), table);
        return new ConnectorReadDiscovery(this, handle,
                (bindingSession, selector, check) -> {
                    var selected = (IcebergTableHandle) selector;
                    requireSameTable(handle, selected);
                    return IcebergReadBinder.bindDiscoveredData(table, handle, selected, check);
                }, (type, refName) -> IcebergSnapshotResolver.resolveRefSnapshotId(table, type, refName));
    }

    @Override
    public Optional<TableIdentity> currentCompactionIdentity(ConnectorSession session, SchemaTableName name,
            String registeredFormat, String registeredTableId, String registeredLocation) {
        return scopedSession(session, () -> currentCompactionIdentityScoped(
                session, name, registeredFormat, registeredTableId, registeredLocation));
    }
    private Optional<TableIdentity> currentCompactionIdentityScoped(ConnectorSession session, SchemaTableName name,
            String registeredFormat, String registeredTableId, String registeredLocation) {
        // The retained handle and its identity both require the same verified SDK metadata.
        // Open it once per fence. A later fence must independently resolve the latest receipt.
        if (MetadataTableKind.fromTableName(name.table()).isEmpty()) {
            var current = acceptedReads.lookup(session, name, OptionalLong.empty());
            if (current.isPresent()) {
                return Optional.of(acceptedReads.withTable(session, current.orElseThrow(),
                        table -> IcebergReadBinder.liveIdentity(table.operations().current())));
            }
        }
        return ConnectorMetadata.super.currentCompactionIdentity(session, name, registeredFormat,
                registeredTableId, registeredLocation);
    }

    @Override
    public Optional<TableIdentity> getTableIdentity(
            ConnectorSession session, ConnectorTableHandle table) {
        return scopedSession(session, () -> getTableIdentityScoped(session, table));
    }
    private Optional<TableIdentity> getTableIdentityScoped(
            ConnectorSession session, ConnectorTableHandle table) {
        if (table instanceof IcebergSystemTableHandle system && system.acceptedMembership().isPresent()) {
            return Optional.of(acceptedReads.requireMetadata(session, system).identity());
        }
        if (table instanceof IcebergTableHandle handle) {
            var accepted = acceptedReads.lookup(session, new SchemaTableName(handle.schemaName(), handle.tableName()),
                    OptionalLong.empty());
            if (accepted.isPresent()) return Optional.of(acceptedReads.withTable(session, accepted.get(),
                    tableView -> IcebergReadBinder.liveIdentity(tableView.operations().current())));
            var initial = acceptedReads.initialWriteSeed(session, handle);
            if (initial.isPresent()) return Optional.of(acceptedReads.withInitialTable(session, initial.orElseThrow(),
                    tableView -> IcebergReadBinder.liveIdentity(tableView.operations().current())));
            if (acceptedReads.selectedInternal()) throw unavailableSelected();
            var metadata = currentMetadata(catalogTables.resolveTable(handle));
            return Optional.of(IcebergReadBinder.liveIdentity(metadata));
        }
        return IcebergMetadataBase.captured(table).map(base -> base.requireCurrent(catalogTables));
    }

    @Override
    public Optional<TableVersionToken> observeVersion(
            ConnectorSession session, ConnectorTableHandle table) {
        return scopedSession(session, () -> observeVersionScoped(session, table));
    }
    private Optional<TableVersionToken> observeVersionScoped(
            ConnectorSession session, ConnectorTableHandle table) {
        if (!(table instanceof IcebergTableHandle handle)) {
            return Optional.empty();
        }
        var head = acceptedReads.lookup(session, new SchemaTableName(handle.schemaName(), handle.tableName()),
                OptionalLong.empty());
        if (head.isPresent()) return Optional.of(acceptedReads.withTable(session, head.get(),
                accepted -> IcebergReadBinder.currentVersion(accepted.operations().current())));
        var initial = acceptedReads.initialWriteSeed(session, handle);
        if (initial.isPresent()) return Optional.of(acceptedReads.withInitialTable(session, initial.orElseThrow(),
                sdk -> IcebergReadBinder.currentVersion(sdk.operations().current())));
        if (acceptedReads.selectedInternal()) throw unavailableSelected();
        return Optional.of(IcebergReadBinder.currentVersion(currentMetadata(catalogTables.resolveTable(handle))));
    }

    @Override
    public org.pangrova.connector.api.metadata.table.TableCapabilities getTableCapabilities(
            ConnectorSession session, ConnectorTableHandle table) {
        return scopedSession(session, () -> getTableCapabilitiesScoped(session, table));
    }
    private org.pangrova.connector.api.metadata.table.TableCapabilities getTableCapabilitiesScoped(
            ConnectorSession session, ConnectorTableHandle table) {
        if (!(table instanceof IcebergTableHandle handle)) {
            return org.pangrova.connector.api.metadata.table.TableCapabilities.UNSUPPORTED;
        }
        return acceptedReads.lookup(session, new SchemaTableName(handle.schemaName(), handle.tableName()),
                OptionalLong.empty()).isPresent()
                ? IcebergTableHandle.RETAINED_READ_CAPABILITIES : handle.capabilities();
    }

    private Catalog externalCatalog() {
        if (catalog == null) throw unavailableSelected();
        return catalog;
    }

    private static SecurityException unavailableSelected() {
        return new SecurityException("Selected Iceberg handle lost its exact original authority");
    }

    private static org.apache.iceberg.TableMetadata currentMetadata(Table table) {
        return ((HasTableOperations) table).operations().current();
    }

    @Override
    public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName) {
        return scopedSession(session, () -> getTableHandleScoped(session, tableName));
    }
    private ConnectorTableHandle getTableHandleScoped(ConnectorSession session, SchemaTableName tableName) {
        var kind = MetadataTableKind.fromTableName(tableName.table());
        if (kind.isPresent() && supportsNativeMetadata(kind.orElseThrow())) {
            return getMetadataTableHandle(session,
                    new SchemaTableName(tableName.schema(), MetadataTableKind.baseTableName(tableName.table())),
                    kind.orElseThrow());
        }
        var accepted = acceptedReads.lookup(session, tableName, OptionalLong.empty());
        if (accepted.isPresent()) return acceptedReads.retainedHandle(session, accepted.get());
        var initial = acceptedReads.initialWriteSeed(session, tableName);
        if (initial.isPresent()) return acceptedReads.initialHandle(session, initial.orElseThrow());
        if (acceptedReads.selectedInternal()) return null;
        return catalogTables.getTableHandle(tableName);
    }

    @Override
    public ConnectorTableHandle getPhysicalTableHandle(ConnectorSession session, SchemaTableName tableName) {
        return scopedSession(session, () -> getPhysicalTableHandleScoped(session, tableName));
    }
    private ConnectorTableHandle getPhysicalTableHandleScoped(ConnectorSession session, SchemaTableName tableName) {
        // Literal-dollar names are qualified on the direct filesystem catalog only.
        if (tableName.table().indexOf('$') >= 0
                && !acceptedReads.selectedInternal()
                && externalCatalog().getClass() != org.apache.iceberg.hadoop.HadoopCatalog.class) {
            return ConnectorMetadata.super.getPhysicalTableHandle(session, tableName);
        }
        var accepted = acceptedReads.lookup(session, tableName, OptionalLong.empty());
        if (accepted.isPresent()) return acceptedReads.retainedHandle(session, accepted.get());
        var initial = acceptedReads.initialWriteSeed(session, tableName);
        if (initial.isPresent()) return acceptedReads.initialHandle(session, initial.orElseThrow());
        if (acceptedReads.selectedInternal()) return null;
        return catalogTables.getTableHandle(tableName);
    }

    @Override
    public ConnectorTableHandle getMetadataTableHandle(ConnectorSession session, SchemaTableName baseName,
            MetadataTableKind kind) {
        return scopedSession(session, () -> getMetadataTableHandleScoped(session, baseName, kind));
    }
    private ConnectorTableHandle getMetadataTableHandleScoped(ConnectorSession session, SchemaTableName baseName,
            MetadataTableKind kind) {
        if (baseName.table().indexOf('$') >= 0 || !supportsNativeMetadata(kind)) {
            return ConnectorMetadata.super.getMetadataTableHandle(session, baseName, kind);
        }
        if (!usesManifestSnapshot(kind)) {
            var system = acceptedReads.metadata(session, baseName,
                    IcebergSystemTableKind.fromSuffix(kind.suffix()).orElseThrow());
            if (system.isPresent()) return system.orElseThrow();
        }
        acceptedReads.requireOrdinarySystemTable(session, baseName);
        final Table table;
        try {
            table = IcebergCatalogTables.resolveTable(externalCatalog(),
                    TableIdentifier.of(baseName.schema(), baseName.table()));
        } catch (NoSuchTableException absent) {
            return null;
        }
        var base = IcebergTableHandleFactory.fromTable(baseName.schema(), baseName.table(), table);
        return metadataHandle(kind, base, table);
    }

    private ConnectorTableHandle metadataHandle(MetadataTableKind kind, IcebergTableHandle base, Table table) {
        return switch (kind) {
            case PARTITIONS -> IcebergPartitionReadSelector.select(catalogTables, base, table);
            case ENTRIES -> IcebergFileReadSelector.selectEntries(base, table);
            case FILES -> IcebergFileReadSelector.select(base, table);
            case MANIFESTS -> IcebergManifestReadSelector.select(base, table);
            default -> nativeMetadataHandle(base, table, kind);
        };
    }

    private static boolean supportsNativeMetadata(MetadataTableKind kind) {
        return switch (kind) {
            case PARTITIONS, ENTRIES, FILES, MANIFESTS, SNAPSHOTS, HISTORY, REFS -> true;
            default -> false;
        };
    }

    private static IcebergSystemTableHandle nativeMetadataHandle(IcebergTableHandle base, Table table,
            MetadataTableKind kind) {
        if (!(table instanceof HasTableOperations operations)) {
            throw new IllegalStateException(
                    "Iceberg catalog does not expose pinned metadata object for system table");
        }
        var selected = operations.operations().current();
        String metadataLocation = selected.metadataFileLocation();
        long metadataLength = operations.operations().io().newInputFile(metadataLocation).getLength();
        return new IcebergSystemTableHandle(base, IcebergSystemTableKind.fromSuffix(kind.suffix()).orElseThrow(),
                selected.uuid(), metadataLocation, metadataLength, Optional.empty());
    }

    @Override
    public Optional<ConnectorTableMetadata> describeNamedTable(ConnectorSession session, SchemaTableName table) {
        return scopedSession(session, () -> describeNamedTableScoped(session, table));
    }
    private Optional<ConnectorTableMetadata> describeNamedTableScoped(ConnectorSession session, SchemaTableName table) {
        if (table.table().indexOf('$') >= 0) return ConnectorMetadata.super.describeNamedTable(session, table);
        var head = acceptedReads.lookup(session, table, OptionalLong.empty());
        if (head.isPresent()) return Optional.of(acceptedReads.withTable(session, head.get(), sdk ->
                IcebergCatalogTables.declaration(table, sdk.schema(), sdk.properties(),
                        Optional.of(IcebergReadBinder.liveIdentity(sdk.operations().current())))));
        var initial = acceptedReads.initialWriteSeed(session, table);
        if (initial.isPresent()) return Optional.of(acceptedReads.withInitialTable(session, initial.orElseThrow(),
                sdk ->
                IcebergCatalogTables.declaration(table, sdk.schema(), sdk.properties(),
                        Optional.of(IcebergReadBinder.liveIdentity(sdk.operations().current())))));
        if (acceptedReads.selectedInternal()) return Optional.empty();
        return catalogTables.describeNamedTable(table);
    }

    @Override
    public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table) {
        return scopedSession(session, () -> getTableMetadataScoped(session, table));
    }
    private ConnectorTableMetadata getTableMetadataScoped(ConnectorSession session, ConnectorTableHandle table) {
        if (table instanceof IcebergPartitionTableHandle partitions) {
            var columns = partitions.typedColumns();
            return new ConnectorTableMetadata(
                    new SchemaTableName(partitions.baseTable().schemaName(), partitions.tableName()),
                    columns.stream().map(ConnectorTableMetadata.Column::name).toList(), columns, Map.of());
        }
        if (table instanceof IcebergFileTableHandle files) {
            List<ConnectorTableMetadata.Column> columns = files.typedColumns();
            return new ConnectorTableMetadata(
                    new SchemaTableName(files.baseTable().schemaName(), files.tableName()),
                    columns.stream().map(ConnectorTableMetadata.Column::name).toList(),
                    columns, Map.of());
        }
        if (table instanceof IcebergManifestTableHandle manifests) {
            List<ConnectorTableMetadata.Column> columns = manifests.typedColumns();
            return new ConnectorTableMetadata(
                    new SchemaTableName(manifests.baseTable().schemaName(), manifests.tableName()),
                    columns.stream().map(ConnectorTableMetadata.Column::name).toList(),
                    columns, Map.of());
        }
        if (table instanceof IcebergSystemTableHandle system) {
            List<ConnectorTableMetadata.Column> columns = system.typedColumns();
            return new ConnectorTableMetadata(
                    new SchemaTableName(system.baseTable().schemaName(), system.tableName()),
                    columns.stream().map(ConnectorTableMetadata.Column::name).toList(),
                    columns, Map.of());
        }
        return getTableReadMetadata(session, table).requireExactDeclaration();
    }

    @Override
    public ConnectorTableReadMetadata getTableReadMetadata(ConnectorSession session, ConnectorTableHandle table) {
        return scopedSession(session, () -> getTableReadMetadataScoped(session, table));
    }
    private ConnectorTableReadMetadata getTableReadMetadataScoped(
            ConnectorSession session, ConnectorTableHandle table) {
        if (table instanceof IcebergSystemTableHandle || table instanceof IcebergManifestTableHandle
                || table instanceof IcebergFileTableHandle || table instanceof IcebergPartitionTableHandle) {
            return new ConnectorTableReadMetadata(getTableMetadata(session, table),
                    TableDeclarationEvidence.EXACT);
        }
        var handle = (IcebergTableHandle) table;
        var selected = acceptedReads.lookup(session, handle);
        if (selected.isPresent()) return acceptedReads.withTable(session, selected.get(), sdk ->
                IcebergCatalogTables.readDeclaration(handle, IcebergReadSchema.fromAcceptedPublication(handle,
                        sdk, sdk.operations().current(), IcebergReadBinder.selectedSnapshot(sdk, handle))));
        var initial = acceptedReads.initialWriteSeed(session, handle);
        if (initial.isPresent()) return acceptedReads.withInitialTable(session, initial.orElseThrow(),
                sdk -> catalogTables.getTableReadMetadata(handle, sdk));
        return catalogTables.getTableReadMetadata(handle);
    }

    @Override
    public List<FileColumnDeclaration> getFileColumnDeclarations(ConnectorSession session, ConnectorTableHandle table) {
        return scopedSession(session, () -> getFileColumnDeclarationsScoped(session, table));
    }
    private List<FileColumnDeclaration> getFileColumnDeclarationsScoped(
            ConnectorSession session, ConnectorTableHandle table) {
        if (table instanceof IcebergTableHandle physical) {
            var selected = acceptedReads.lookup(session, physical);
            if (selected.isPresent()) return acceptedReads.withTable(session, selected.get(), sdk ->
                    IcebergCatalogTables.readDeclaration(physical, IcebergReadSchema.fromAcceptedPublication(physical,
                            sdk, sdk.operations().current(), IcebergReadBinder.selectedSnapshot(sdk, physical)))
                            .requireExactDeclaration().fileColumns());
            var initial = acceptedReads.initialWriteSeed(session, physical);
            if (initial.isPresent()) return acceptedReads.withInitialTable(session, initial.orElseThrow(),
                    sdk -> catalogTables.getTableReadMetadata(physical, sdk).requireExactDeclaration().fileColumns());
            return catalogTables.getFileColumnDeclarations(physical);
        }
        return getTableReadMetadata(session, table).requireExactDeclaration().fileColumns();
    }

    @Override
    public ConnectorReadSelection bindRead(ConnectorSession session, ConnectorTableHandle table) {
        return scopedSession(session, () -> bindReadScoped(session, table));
    }
    private ConnectorReadSelection bindReadScoped(ConnectorSession session, ConnectorTableHandle table) {
        if (table instanceof IcebergSystemTableHandle system && system.acceptedMembership().isPresent()) {
            acceptedReads.requireMetadata(session, system);
            return IcebergReadBinder.bindSystem(system);
        }
        if (table instanceof IcebergTableHandle handle) {
            var initial = acceptedReads.initialWriteSeed(session, handle);
            if (initial.isPresent()) {
                return acceptedReads.bindInitial(session, initial.orElseThrow(), handle, handle, null);
            }
            var head = acceptedReads.lookup(session, new SchemaTableName(handle.schemaName(), handle.tableName()),
                    OptionalLong.empty());
            if (head.isPresent()) return acceptedReads.bind(session, head.get(), handle, null);
        }
        return IcebergReadBinder.bind(catalogTables, table);
    }

    @Override
    public ConnectorReadSelection bindReadWithIdentityCheck(ConnectorSession session, ConnectorTableHandle liveTable,
            ConnectorTableHandle selector, Consumer<Optional<TableIdentity>> beforeSnapshotBinding) {
        return scopedSession(session, () ->
                bindReadWithIdentityCheckScoped(session, liveTable, selector, beforeSnapshotBinding));
    }
    private ConnectorReadSelection bindReadWithIdentityCheckScoped(
            ConnectorSession session, ConnectorTableHandle liveTable,
            ConnectorTableHandle selector, Consumer<Optional<TableIdentity>> beforeSnapshotBinding) {
        if (liveTable instanceof IcebergTableHandle live && selector instanceof IcebergTableHandle selected) {
            requireSameTable(live, selected);
            var initial = acceptedReads.initialWriteSeed(session, selected);
            if (initial.isPresent()) return acceptedReads.bindInitial(session, initial.orElseThrow(), live, selected,
                    beforeSnapshotBinding);
            var head = acceptedReads.lookup(session, new SchemaTableName(selected.schemaName(), selected.tableName()),
                    OptionalLong.empty());
            if (head.isPresent()) return acceptedReads.bind(session, head.get(), selected, beforeSnapshotBinding);
            return IcebergReadBinder.bindData(catalogTables.resolveTable(selected), selected, beforeSnapshotBinding);
        }
        return ConnectorMetadata.super.bindReadWithIdentityCheck(session, liveTable, selector, beforeSnapshotBinding);
    }

    private static void requireSameTable(IcebergTableHandle live, IcebergTableHandle selected) {
        if (!live.schemaName().equals(selected.schemaName()) || !live.tableName().equals(selected.tableName())) {
            throw new IllegalArgumentException("Read selector refers to another Iceberg table");
        }
    }

    @Override
    public void validateReadBinding(ConnectorSession session,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection binding) {
        scopedSession(session, () -> validateReadBindingScoped(session, binding));
    }
    private void validateReadBindingScoped(ConnectorSession session,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection binding) {
        if (binding.handle() instanceof IcebergSystemTableHandle system && system.acceptedMembership().isPresent()) {
            acceptedReads.requireMetadata(session, system);
            if (!system.sourceIdentity().equals(binding.sourceIdentity())) {
                throw new IllegalStateException("Selected Iceberg metadata membership differs");
            }
            return;
        }
        if (binding.handle() instanceof IcebergTableHandle handle) {
            var selected = acceptedReads.lookup(session, handle);
            if (selected.isPresent()) {
                acceptedReads.withTable(session, selected.get(), table -> {
                    IcebergReadBinder.validate(table, handle, binding);
                    return null;
                });
                return;
            }
            var initial = acceptedReads.initialWriteSeed(session, handle);
            if (initial.isPresent()) {
                acceptedReads.withInitialTable(session, initial.orElseThrow(), sdk -> {
                    IcebergReadBinder.validate(sdk, handle, binding);
                    return null;
                });
                return;
            }
        }
        IcebergReadBinder.validate(catalogTables, binding);
    }

    @Override
    public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle table) {
        return scopedSession(session, () -> getColumnHandlesScoped(session, table));
    }
    private Map<String, ColumnHandle> getColumnHandlesScoped(ConnectorSession session, ConnectorTableHandle table) {
        if (table instanceof IcebergSystemTableHandle || table instanceof IcebergManifestTableHandle
                || table instanceof IcebergFileTableHandle || table instanceof IcebergPartitionTableHandle) {
            var typedColumns = getTableMetadata(session, table).typedColumns();
            Map<String, ColumnHandle> columns = new java.util.LinkedHashMap<>();
            int fieldId = 1;
            for (ConnectorTableMetadata.Column column : typedColumns) {
                columns.put(column.name(),
                        new IcebergColumnHandle(fieldId++, column.name(), column.type()));
            }
            return Map.copyOf(columns);
        }
        return IcebergCatalogTables.columnHandles(getTableMetadata(session, table));
    }

    @Override
    public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle table) {
        return scopedSession(session, () -> getTableStatisticsScoped(session, table));
    }
    private TableStatistics getTableStatisticsScoped(ConnectorSession session, ConnectorTableHandle table) {
        if (table instanceof IcebergSystemTableHandle || table instanceof IcebergManifestTableHandle
                || table instanceof IcebergFileTableHandle || table instanceof IcebergPartitionTableHandle) {
            return TableStatistics.UNKNOWN;
        }
        var handle = (IcebergTableHandle) table;
        var selected = acceptedReads.lookup(session, handle);
        if (selected.isPresent()) return acceptedReads.withTable(session, selected.get(), sdk ->
                IcebergTableStatisticsReader.read(() -> sdk, handle, session, pinManager, exceptionClassifier));
        var initial = acceptedReads.initialWriteSeed(session, handle);
        if (initial.isPresent()) return acceptedReads.withInitialTable(session, initial.orElseThrow(), sdk ->
                IcebergTableStatisticsReader.read(() -> sdk, handle, session, pinManager, exceptionClassifier));
        return IcebergTableStatisticsReader.read(
                () -> catalogTables.resolveTable(handle), handle, session, pinManager, exceptionClassifier);
    }

    @Override
    public Optional<MetadataTableListing> getMetadataListing(ConnectorSession session, MetadataTableKind requested) {
        return scopedSession(session, () -> getMetadataListingScoped(session, requested));
    }
    private Optional<MetadataTableListing> getMetadataListingScoped(
            ConnectorSession session, MetadataTableKind requested) {
        return switch (requested) {
            case TAGS -> Optional.of(new MetadataTableListing(MetadataTableKind.REFS, Map.of("type", "TAG")));
            case BRANCHES -> Optional.of(new MetadataTableListing(MetadataTableKind.REFS, Map.of("type", "BRANCH")));
            case SNAPSHOTS, HISTORY, REFS, MANIFESTS, FILES, ENTRIES, PARTITIONS ->
                Optional.of(new MetadataTableListing(requested));
            default -> Optional.empty();
        };
    }

    @Override
    public Optional<ConnectorSystemTable> getSystemTable(
            ConnectorSession session, ConnectorTableHandle table, String systemTableName) {
        return scopedSession(session, () -> getSystemTableScoped(session, table, systemTableName));
    }
    private Optional<ConnectorSystemTable> getSystemTableScoped(
            ConnectorSession session, ConnectorTableHandle table, String systemTableName) {
        IcebergTableHandle handle = (IcebergTableHandle) table;
        acceptedReads.requireOrdinarySystemTable(session, new SchemaTableName(handle.schemaName(), handle.tableName()));
        if (IcebergSystemTables.snapshotInventory(systemTableName) && handle.incrementalRange().isPresent()) {
            throw new UnsupportedOperationException("Iceberg metadata reads require a single snapshot");
        }
        return IcebergSystemTables.resolve(catalogTables.resolveTable(handle), systemTableName, handle.snapshotId());
    }

    @Override
    public void validateColumnAccess(ConnectorSession session, ConnectorTableHandle table,
                                     List<String> projectedColumns) {
        scopedSession(session, () -> validateColumnAccessScoped(session, table, projectedColumns));
    }
    private void validateColumnAccessScoped(ConnectorSession session, ConnectorTableHandle table,
                                     List<String> projectedColumns) {
        if (table instanceof IcebergFileTableHandle) {
            IcebergFileTableHandle files = (IcebergFileTableHandle) table;
            files.validateReadableMetricsProjection(projectedColumns);
            for (String column : projectedColumns) {
                boolean supported = files.typedColumns().stream()
                        .anyMatch(typed -> typed.name().equalsIgnoreCase(column));
                if (!supported) {
                    throw new UnsupportedOperationException(
                            "Iceberg " + (files.entries() ? "$entries" : "$files")
                                    + " Native reader does not support projected column: " + column);
                }
            }
            return;
        }
        if (table instanceof IcebergSystemTableHandle || table instanceof IcebergManifestTableHandle
                || table instanceof IcebergPartitionTableHandle) {
            // Metadata columns have no base-table encryption key. The query
            // authorization layer still requires SELECT on the base table.
            return;
        }
        encryptionGuard.validate(table, projectedColumns);
    }

    @Override
    public Optional<java.time.Instant> resolveSnapshotTimestamp(
            ConnectorSession session, String schemaName, String tableName, long snapshotId) {
        return scopedSession(session, () -> resolveSnapshotTimestampScoped(session, schemaName, tableName, snapshotId));
    }
    private Optional<java.time.Instant> resolveSnapshotTimestampScoped(
            ConnectorSession session, String schemaName, String tableName, long snapshotId) {
        var name = new SchemaTableName(schemaName, tableName);
        var head = acceptedReads.lookup(session, name, OptionalLong.empty());
        if (head.isPresent()) return acceptedReads.withTable(session, head.get(), sdk ->
                IcebergSnapshotResolver.resolveTimestamp(sdk, snapshotId));
        var initial = acceptedReads.initialWriteSeed(session, name);
        if (initial.isPresent()) return acceptedReads.withInitialTable(session, initial.orElseThrow(), sdk ->
                IcebergSnapshotResolver.resolveTimestamp(sdk, snapshotId));
        if (acceptedReads.selectedInternal()) return Optional.empty();
        return IcebergSnapshotResolver.resolveTimestamp(externalCatalog(), schemaName, tableName, snapshotId);
    }

    @Override
    public List<SnapshotReference> listSnapshotReferences(
            ConnectorSession session, ConnectorTableHandle table) {
        return scopedSession(session, () -> listSnapshotReferencesScoped(session, table));
    }
    private List<SnapshotReference> listSnapshotReferencesScoped(
            ConnectorSession session, ConnectorTableHandle table) {
        IcebergTableHandle handle = (IcebergTableHandle) table;
        var selected = acceptedReads.lookup(session, handle);
        if (selected.isPresent()) {
            return acceptedReads.withTable(session, selected.get(), IcebergReadMetadata::references);
        }
        var initial = acceptedReads.initialWriteSeed(session, handle);
        if (initial.isPresent()) return acceptedReads.withInitialTable(session,
                initial.orElseThrow(), IcebergReadMetadata::references);
        return references(catalogTables.resolveTable(handle));
    }

    private static List<SnapshotReference> references(Table table) {
        List<SnapshotReference> result = new ArrayList<>();
        for (Map.Entry<String, SnapshotRef> entry : table.refs().entrySet()) {
            SnapshotRef ref = entry.getValue();
            result.add(new SnapshotReference(entry.getKey(),
                    ref.isBranch() ? SnapshotReferenceType.BRANCH : SnapshotReferenceType.TAG,
                    ref.snapshotId()));
        }
        return List.copyOf(result);
    }

    @Override
    public OptionalLong resolveRefSnapshotId(
            ConnectorSession session, SchemaTableName tableName,
            String refType, String refName) {
        return scopedSession(session, () -> resolveRefSnapshotIdScoped(session, tableName, refType, refName));
    }
    private OptionalLong resolveRefSnapshotIdScoped(
            ConnectorSession session, SchemaTableName tableName,
            String refType, String refName) {
        var head = acceptedReads.lookup(session, tableName, OptionalLong.empty());
        if (head.isPresent()) return acceptedReads.withTable(session, head.get(), sdk ->
                IcebergSnapshotResolver.resolveRefSnapshotId(sdk, refType, refName));
        var initial = acceptedReads.initialWriteSeed(session, tableName);
        if (initial.isPresent()) return acceptedReads.withInitialTable(session, initial.orElseThrow(), sdk ->
                IcebergSnapshotResolver.resolveRefSnapshotId(sdk, refType, refName));
        if (acceptedReads.selectedInternal()) return OptionalLong.empty();
        return IcebergSnapshotResolver.resolveRefSnapshotId(externalCatalog(), tableName, refType, refName);
    }

}
