package org.pangrova.connector.lance;

import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.enums.NativeWriteCommitOutcome;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.connector.api.commit.NativeWriteFinalization;
import org.pangrova.connector.api.index.CommitListener;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.RetainedLogicalRowIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.function.Supplier;

/** Tenant-scoped SQL metadata and catalog CAS after one journaled Native publication. */
public final class LanceMetadata implements ConnectorMetadata {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(LanceMetadata.class);
    private final String catalog;
    private final String warehouse;
    private final Supplier<LanceCatalogStore> store;
    private final Optional<NativeDatasetControlPlane> controlPlane;
    private final LanceSnapshotResolver snapshots;
    private final Supplier<Optional<CommitListener>> commitListener;

    LanceMetadata(String catalog, String warehouse, Supplier<LanceCatalogStore> store,
            Optional<NativeDatasetControlPlane> controlPlane) {
        this(catalog, warehouse, store, controlPlane, Optional::empty);
    }

    LanceMetadata(String catalog, String warehouse, Supplier<LanceCatalogStore> store,
            Optional<NativeDatasetControlPlane> controlPlane,
            Supplier<Optional<CommitListener>> commitListener) {
        this.catalog = catalog;
        this.warehouse = warehouse;
        this.store = store;
        this.controlPlane = controlPlane;
        this.commitListener = java.util.Objects.requireNonNull(commitListener, "commitListener");
        this.snapshots = new LanceSnapshotResolver(store, controlPlane, catalog, warehouse);
    }
    @Override public List<String> listSchemaNames(ConnectorSession session) {
        String tenant = LanceSessionIdentity.tenant(session);
        return store.get().listSchemas(catalog, tenant);
    }
    @Override public void createSchema(ConnectorSession session, String schemaName) {
        String tenant = LanceSessionIdentity.tenant(session);
        LanceCatalogStore.requireSchema(schemaName);
        store.get().createSchema(catalog, tenant, schemaName);
    }
    @Override public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName) {
        String tenant = LanceSessionIdentity.tenant(session);
        return store.get().list(catalog, tenant).stream()
                .filter(table -> schemaName.isEmpty() || schemaName.orElseThrow().equals(table.schema())).toList();
    }
    @Override public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName) {
        String tenant = LanceSessionIdentity.tenant(session);
        return store.get().load(catalog, tenant, tableName);
    }

    @Override
    public java.util.Optional<org.pangrova.connector.api.metadata.table.TableIdentity> getTableIdentity(
            ConnectorSession session, ConnectorTableHandle table) {
        var live = requireTable(session, table);
        return java.util.Optional.of(new org.pangrova.connector.api.metadata.table.TableIdentity(
                "LANCE", live.tableId(), live.datasetUri(), LanceTableHandle.hex(live.schemaFence())));
    }

    @Override
    public Optional<org.pangrova.connector.api.index.SnapshotPinProvider> getRetainedSnapshotPinProvider(
            ConnectorSession session) {
        return controlPlane.map(control ->
                new LanceRetainedSnapshotPinProvider(catalog, warehouse, session, store, control));
    }

    @Override
    public Optional<TableVersionToken> observeVersion(
            ConnectorSession session, ConnectorTableHandle table) {
        return Optional.of(version(requireTable(session, table)));
    }

    private static TableVersionToken version(LanceTableHandle table) {
        return TableVersionToken.of(
                "LANCE", table.tableId(), Long.toString(table.version()), Long.toString(table.revision()));
    }

    @Override
    public org.pangrova.connector.api.metadata.table.TableCapabilities getTableCapabilities(
            ConnectorSession session, ConnectorTableHandle table) {
        return table instanceof LanceTableHandle
                ? LanceTableHandle.CAPABILITIES
                : org.pangrova.connector.api.metadata.table.TableCapabilities.UNSUPPORTED;
    }
    @Override public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table) {
        return declaration(snapshots.resolve(session, requireTable(session, table)));
    }

    private static ConnectorTableMetadata declaration(LanceTableHandle pinned) {
        return new ConnectorTableMetadata(pinned.table(), pinned.columns().stream().map(LanceColumn::name).toList(),
                pinned.columns().stream().map(LanceColumn::metadata).toList(), pinned.properties());
    }
    @Override public ConnectorTableReadMetadata getTableReadMetadata(ConnectorSession session, ConnectorTableHandle table) {
        return new ConnectorTableReadMetadata(getTableMetadata(session, table),
                TableDeclarationEvidence.EXACT);
    }
    @Override public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle table) {
        Map<String, ColumnHandle> columns = new LinkedHashMap<>();
        snapshots.resolve(session, requireTable(session, table)).columns().forEach(column ->
                columns.put(column.name(), new LanceColumnHandle(column.name())));
        return java.util.Collections.unmodifiableMap(columns);
    }
    @Override public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle table) {
        return new TableStatistics(snapshots.resolve(session, requireTable(session, table)).rowCount(),
                -1, -1, java.util.Map.of());
    }
    @Override public ConnectorReadSelection bindRead(
            ConnectorSession session, ConnectorTableHandle table) {
        var evidence = snapshots.select(session, requireTable(session, table));
        var selected = evidence.table();
        return new ConnectorReadSelection(selected,
                new ConnectorTableReadMetadata(declaration(selected), TableDeclarationEvidence.EXACT),
                new TableStatistics(selected.rowCount(), -1, -1, java.util.Map.of()),
                selected.version() == 0
                        ? org.pangrova.connector.api.enums.ReadSnapshotState.EMPTY
                        : org.pangrova.connector.api.enums.ReadSnapshotState.SNAPSHOT,
                selected.version() == 0 ? OptionalLong.empty() : OptionalLong.of(selected.version()),
                evidence.sourceIdentity(), Optional.empty(), Optional.of(version(selected)));
    }
    @Override public void validateReadBinding(ConnectorSession session,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection binding) {
        var selected = requireTable(session, binding.handle());
        var verified = snapshots.select(session, selected);
        if (!binding.sourceIdentity().equals(verified.sourceIdentity())
                || !binding.declaration().metadata().equals(declaration(verified.table()))) {
            throw new IllegalStateException("Selected Lance manifest or declaration differs");
        }
    }
    @Override public ConnectorOutputTableHandle createTable(ConnectorSession session, ConnectorTableMetadata metadata) {
        String tenant = LanceSessionIdentity.tenant(session);
        requireManagedDeclaration(metadata);
        if (metadata.typedColumns().isEmpty() || metadata.columns().size() != metadata.typedColumns().size()) {
            throw new IllegalArgumentException("Lance CREATE requires exact ordered typed columns");
        }
        List<LanceColumn> columns = metadata.typedColumns().stream().map(LanceColumn::from).toList();
        columns.forEach(column -> requireUserColumnName(column.name()));
        if (!columns.stream().map(LanceColumn::name).toList().equals(metadata.columns())) {
            throw new IllegalArgumentException("Lance CREATE column order differs from typed schema");
        }
        columns.forEach(LanceColumn::requireManagedWriteSupported);
        byte[] fence = nativeControl().schemaFingerprint(session, metadata.typedColumns());
        String tableId = UUID.randomUUID().toString();
        var table = new LanceTableHandle(catalog, tenant, metadata.table(), tableId,
                warehouse + "/" + tableId + ".lance", columns, metadata.properties(), fence, 0, 1, 0);
        store.get().create(table);
        return allocate(table, NativeWriteOperation.CREATE, "INSERT");
    }
    /** CREATE allocates a fresh managed dataset, never attaches existing files. */
    private static void requireManagedDeclaration(ConnectorTableMetadata metadata) {
        for (String property : metadata.properties().keySet()) {
            if ("location".equalsIgnoreCase(property) || "external".equalsIgnoreCase(property)) {
                throw new IllegalArgumentException(
                        "Lance CREATE supports managed tables only; external location registration is not supported");
            }
        }
    }

    private static final List<String> STRUCTURAL_COLUMN_PROPERTIES = List.of(
            "pangrova.vector.dimension.", "pangrova.array.element.", "pangrova.file.column.", "pangrova.file.storage.");

    @Override public void addColumn(ConnectorSession session, ConnectorTableHandle table, String name,
            org.pangrova.types.enums.PangrovaType type) {
        addColumn(session, table, name, type, null);
    }

    @Override public void addColumn(ConnectorSession session, ConnectorTableHandle table, String name,
            org.pangrova.types.enums.PangrovaType type, Object defaultValue) {
        switch (type) {
            case DECIMAL, ARRAY, MAP, STRUCT, VECTOR -> throw new IllegalArgumentException(
                    "Lance ADD requires the exact parameterized column declaration");
            default -> addColumn(session, table, new ConnectorTableMetadata.Column(name, type), Map.of(), defaultValue);
        }
    }

    @Override public void addColumn(ConnectorSession session, ConnectorTableHandle table,
            ConnectorTableMetadata.Column column, Map<String, String> structuralProperties, Object defaultValue) {
        var current = unpublished(session, table);
        requireUserColumnName(column.name());
        if (defaultValue != null) throw new UnsupportedOperationException("Lance ADD COLUMN DEFAULT is unsupported");
        if (current.columns().stream().anyMatch(value -> value.name().equals(column.name()))) {
            throw new IllegalArgumentException("Lance column already exists");
        }
        var added = LanceColumn.from(column);
        added.requireManagedWriteSupported();
        var columns = new java.util.ArrayList<>(current.columns());
        columns.add(added);
        var properties = new LinkedHashMap<>(current.properties());
        for (var entry : structuralProperties.entrySet()) {
            if (STRUCTURAL_COLUMN_PROPERTIES.stream().noneMatch(prefix -> entry.getKey().equals(prefix + column.name()))
                    || properties.putIfAbsent(entry.getKey(), entry.getValue()) != null) {
                throw new IllegalArgumentException("Lance column structural property differs from exact declaration");
            }
        }
        replaceUnpublishedColumns(session, current, columns, properties);
    }

    @Override public void dropColumn(ConnectorSession session, ConnectorTableHandle table, String column) {
        var current = unpublished(session, table);
        var columns = new java.util.ArrayList<>(current.columns());
        if (!columns.removeIf(value -> value.name().equals(column)) || columns.isEmpty()) {
            throw new IllegalArgumentException("Lance DROP requires an existing non-final column");
        }
        var properties = new LinkedHashMap<>(current.properties());
        STRUCTURAL_COLUMN_PROPERTIES.forEach(prefix -> properties.remove(prefix + column));
        replaceUnpublishedColumns(session, current, columns, properties);
    }

    @Override public void renameColumn(ConnectorSession session, ConnectorTableHandle table, String from, String to) {
        var current = unpublished(session, table);
        requireUserColumnName(to);
        if (current.columns().stream().noneMatch(value -> value.name().equals(from))
                || current.columns().stream().anyMatch(value -> value.name().equals(to))) {
            throw new IllegalArgumentException("Lance RENAME requires an existing source and unused destination");
        }
        var columns = current.columns().stream().map(value -> value.name().equals(from)
                ? new LanceColumn(to, value.type(), value.signature()) : value).toList();
        var properties = new LinkedHashMap<>(current.properties());
        for (String prefix : STRUCTURAL_COLUMN_PROPERTIES) {
            String value = properties.remove(prefix + from);
            if (value != null && properties.putIfAbsent(prefix + to, value) != null) {
                throw new IllegalArgumentException("Lance RENAME destination has stale structural properties");
            }
        }
        replaceUnpublishedColumns(session, current, columns, properties);
    }

    private LanceTableHandle unpublished(ConnectorSession session, ConnectorTableHandle table) {
        var selected = requireTable(session, table);
        if (selected.version() != 0 || selected.rowCount() != 0) {
            throw new UnsupportedOperationException(
                    "Lance published schema evolution requires a qualified Native commit");
        }
        return selected;
    }

    private static void requireUserColumnName(String name) {
        if (name == null || name.isBlank()
                || RetainedLogicalRowIdentity.FIELD_NAME.equalsIgnoreCase(name)) {
            throw new IllegalArgumentException("Lance column name is empty or reserved");
        }
    }

    private void replaceUnpublishedColumns(ConnectorSession session, LanceTableHandle current,
            List<LanceColumn> columns, Map<String, String> properties) {
        byte[] schema = nativeControl().schemaFingerprint(session,
                columns.stream().map(LanceColumn::metadata).toList());
        var next = new LanceTableHandle(catalog, current.tenantId(), current.table(), current.tableId(),
                current.datasetUri(), columns, properties, schema, 0, Math.addExact(current.revision(), 1), 0);
        store.get().replaceUnpublishedDefinition(current, next);
    }

    @Override public ConnectorOutputTableHandle beginInsert(ConnectorSession session, ConnectorTableHandle table) {
        var pinned = requireTable(session, table);
        return allocate(pinned, pinned.version() == 0
                ? NativeWriteOperation.CREATE : NativeWriteOperation.APPEND, "INSERT");
    }
    @Override public ConnectorOutputTableHandle beginOverwrite(ConnectorSession session, ConnectorTableHandle table) {
        var pinned = requireTable(session, table);
        return allocate(pinned, pinned.version() == 0
                ? NativeWriteOperation.CREATE : NativeWriteOperation.OVERWRITE, "OVERWRITE");
    }
    @Override public void dropTable(ConnectorSession session, ConnectorTableHandle table) {
        store.get().drop(requireTable(session, table));
    }

    @Override public void finishDistributedWrite(ConnectorSession session, ConnectorOutputTableHandle output,
            List<byte[]> fragments, DistributedWriteCommitContext context) {
        if (!(output instanceof LanceOutputHandle lance)) {
            throw new IllegalArgumentException("Expected Lance output handle");
        }
        requireTable(session, lance.table());
        if (!context.tenantId().equals(lance.table().tenantId())
                || context.baseSnapshotId() != lance.table().version()) {
            throw new SecurityException("Lance write intent tenant or base snapshot mismatch");
        }
        long rows = LanceCommitFragments.validate(lance, fragments, context);
        var accepted = store.get().accepted(lance, fragments, context);
        if (accepted.isEmpty()) {
            var reservation = store.get().reserve(lance, fragments, context);
            var preparation = nativeControl().prepareWrite(session, output, fragments, context, reservation);
            if (preparation.outcome() != org.pangrova.connector.api.enums.NativeWritePreparationOutcome.PREPARED) {
                throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                        "Native dataset preparation is UNKNOWN; reserved objects remain held for replay");
            }
            accepted = Optional.of(store.get().accept(
                    lance, reservation, preparation.publication().orElseThrow(), rows));
        }
        var reference = accepted.orElseThrow().reference();
        NativeWriteFinalization publication = new NativeWriteFinalization(NativeWriteCommitOutcome.COMMITTED,
                reference.version(), reference.manifestSha256());
        cleanupAfterBarrier(session, lance, context);
        notifyCommitted(lance, context, publication);
    }

    @Override public org.pangrova.connector.api.metadata.DistributedWriteAbortReceipt abortDistributedWrite(
            ConnectorSession session, ConnectorOutputTableHandle output,
            List<byte[]> fragments, DistributedWriteCommitContext context) {
        if (!(output instanceof LanceOutputHandle lance)) {
            throw new IllegalArgumentException("Expected Lance output handle");
        }
        requireTable(session, lance.table());
        if (!context.tenantId().equals(lance.table().tenantId())
                || context.baseSnapshotId() != lance.table().version()) {
            throw new SecurityException("Lance abort intent tenant or base snapshot mismatch");
        }
        LanceCommitFragments.validate(lance, fragments, context);
        var receipt = store.get().abort(lance, context);
        cleanupAfterBarrier(session, lance, context);
        return receipt;
    }

    private void cleanupAfterBarrier(
            ConnectorSession session, LanceOutputHandle output,
            DistributedWriteCommitContext context) {
        try {
            nativeControl().cleanupSourceObjects(session, store.get().reservation(output, context));
        } catch (RuntimeException held) {
            // Source visibility/abort is already committed. Keep its truthful receipt while
            // the durable DELETING/ISSUED facts retain objects for exact reconciliation.
            LOG.warn("event=lance_source_cleanup_held executionId={} fingerprint={}",
                    context.executionId(), context.commitFingerprint(), held);
        }
    }

    private void notifyCommitted(LanceOutputHandle output, DistributedWriteCommitContext context,
                                 NativeWriteFinalization publication) {
        var listener = commitListener.get();
        if (listener.isEmpty()) {
            return;
        }
        var type = output.allocation().operation() == NativeWriteOperation.OVERWRITE
                ? org.pangrova.connector.api.enums.CommitEventType.OVERWRITE
                : org.pangrova.connector.api.enums.CommitEventType.APPEND;
        // Dataset partitions are not file paths. Preserve their exact version without inventing FileSplits.
        listener.orElseThrow().onCommit(new org.pangrova.connector.api.index.CommitEvent(context.tenantId(), catalog,
                output.table().table().schema(), output.table().table().table(), List.of(), List.of(),
                java.time.Instant.now(), Long.toString(publication.publishedVersion()), type,
                context.commitFingerprint()));
    }

    private NativeDatasetControlPlane nativeControl() {
        return controlPlane.orElseThrow(() -> new ConnectorException(PangrovaErrorCode.CONNECTOR_CONFIGURATION_ERROR,
                "Lance catalog mutation requires the Coordinator Native dataset control port"));
    }
    private LanceTableHandle requireTable(ConnectorSession session, ConnectorTableHandle table) {
        if (!(table instanceof LanceTableHandle lance) || !catalog.equals(lance.catalog())
                || !lance.datasetUri().startsWith(warehouse + "/")) {
            throw new IllegalArgumentException("Lance table belongs to another catalog or warehouse");
        }
        LanceSessionIdentity.requireTenant(session, lance.tenantId());
        return lance;
    }
    private LanceOutputHandle allocate(LanceTableHandle table,
            NativeWriteOperation operation, String mode) {
        table.columns().forEach(LanceColumn::requireManagedWriteSupported);
        if (table.version() == 0) {
            var current = store.get().load(table.catalog(), table.tenantId(), table.table());
            if (current == null || !current.tableId().equals(table.tableId())
                    || current.version() != 0 || current.revision() != table.revision()
                    || !java.security.MessageDigest.isEqual(current.schemaFence(), table.schemaFence())) {
                throw new IllegalStateException("Unpublished Lance write definition is stale");
            }
        }
        String writeId = UUID.randomUUID().toString();
        return new LanceOutputHandle(table, new NativeWriteAllocation(table.datasetUri(), operation, table.version(),
                table.schemaFence(), writeId, "_pangrova/write-staging/" + writeId, UUID.randomUUID().toString(),
                table.columns().stream().map(LanceColumn::name).toList()), mode,
                table.version() == 0 ? null : store.get().loadSnapshot(table).reference());
    }
    private record LanceColumnHandle(String columnName) implements ColumnHandle {}
}
