package org.pangrova.connector.lance;

import org.pangrova.connector.api.enums.RealtimeCdcWriteQualification;
import org.pangrova.connector.api.metadata.table.WorkerCompactionSource;
import org.pangrova.connector.api.enums.SourceScalarIndexKind;
import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.RetainedSnapshotUse;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.enums.NativeWriteCommitOutcome;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.exception.SchemaAlreadyExistsException;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.SnapshotExpirationArgumentPolicy;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableCapabilities;
import org.pangrova.types.value.TypedRow;
import org.pangrova.protocol.catalog.LanceBlobRetention;
import org.pangrova.connector.api.metadata.RealtimeCdcWriteMetadata;
import org.pangrova.connector.api.metadata.RealtimeCdcPublicationControl;
import org.pangrova.connector.api.metadata.RealtimeCdcOutputHandle;
import org.pangrova.connector.api.metadata.RealtimeCdcEventAllocation;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.StableRowDelete;
import org.pangrova.connector.api.metadata.SourceScalarIndexIntent;
import org.pangrova.connector.api.metadata.ScalarIndexPublicationMetadata;
import org.pangrova.connector.api.metadata.OfficialIndexPublicationMetadata;
import org.pangrova.connector.api.metadata.SourceOfficialIndexIntent;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.connector.api.commit.NativeWriteFinalization;
import org.pangrova.connector.api.index.CommitListener;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

/** Tenant-scoped SQL metadata and catalog CAS after one journaled Native publication. */
public final class LanceMetadata implements ConnectorMetadata, OfficialIndexPublicationMetadata,
        ScalarIndexPublicationMetadata,
        RealtimeCdcWriteMetadata, org.pangrova.connector.api.metadata.RealtimeCdcTableInitialization {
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
        this(catalog, warehouse, store, controlPlane, commitListener,
                new LanceSnapshotResolver(store, controlPlane, catalog, warehouse));
    }

    LanceMetadata(String catalog, String warehouse, Supplier<LanceCatalogStore> store,
            Optional<NativeDatasetControlPlane> controlPlane, Supplier<Optional<CommitListener>> commitListener,
            LanceSnapshotResolver snapshots) {
        this.catalog = catalog;
        this.warehouse = warehouse;
        this.store = store;
        this.controlPlane = controlPlane;
        this.commitListener = java.util.Objects.requireNonNull(commitListener, "commitListener");
        this.snapshots = java.util.Objects.requireNonNull(snapshots);
    }

    @Override
    public void cleanupQuery(org.pangrova.connector.api.query.ConnectorQueryAuthority authority) {
        controlPlane.ifPresent(control -> control.cleanupRetainedReads(authority));
    }

    boolean ownsReadContext(LanceSnapshotResolver expected) {
        return snapshots == expected;
    }
    @Override public List<String> listSchemaNames(ConnectorSession session) {
        String tenant = LanceSessionIdentity.tenant(session);
        return store.get().listSchemas(catalog, tenant, session);
    }
    @Override public boolean hasExactSchemaName(ConnectorSession session, String schemaName) {
        String tenant = LanceSessionIdentity.tenant(session);
        return schemaName != null && !schemaName.isBlank() && store.get().schemaExists(catalog, tenant, schemaName, session);
    }
    /**
     * Creates one managed Lance schema with no properties.
     *
     * <p>Lance publishes no schema properties, so a non-empty declaration is rejected instead of
     * being silently dropped. Atomic namespace creation distinguishes success from
     * {@link SchemaAlreadyExistsException} without a separate existence read.</p>
     */
    @Override public void createSchema(ConnectorSession session, String schemaName,
            Map<String, String> properties) {
        String tenant = LanceSessionIdentity.tenant(session);
        LanceCatalogStore.requireSchema(schemaName);
        java.util.Objects.requireNonNull(properties, "properties");
        if (!properties.isEmpty()) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "Lance publishes no schema properties; declared schema properties are rejected, never dropped");
        }
        if (!store.get().createSchemaIfAbsent(catalog, tenant, schemaName)) {
            throw new SchemaAlreadyExistsException(schemaName);
        }
    }
    @Override public void dropSchema(ConnectorSession session, String schemaName) {
        store.get().dropSchema(catalog, LanceSessionIdentity.tenant(session), schemaName);
    }
    /**
     * Proves that the schema exists through the store's own exact schema lookup.
     *
     * <p>Lance publishes no schema properties at all, so an existing schema answers
     * {@link Optional#empty()}; an absent schema is the typed {@link SchemaNotFoundException}.</p>
     */
    @Override public Optional<Map<String, String>> schemaProperties(ConnectorSession session, String schemaName) {
        String tenant = LanceSessionIdentity.tenant(session);
        LanceCatalogStore.requireSchema(schemaName);
        if (!store.get().schemaExists(catalog, tenant, schemaName, session)) {
            throw new SchemaNotFoundException(schemaName);
        }
        return Optional.empty();
    }
    @Override public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName) {
        String tenant = LanceSessionIdentity.tenant(session);
        return store.get().list(catalog, tenant, schemaName, session);
    }
    @Override
    public Optional<SnapshotExpirationArgumentPolicy> snapshotExpirationArgumentPolicy(
            ConnectorSession session, ConnectorTableHandle table) {
        return supportsBlobExpiration(requireDefinition(session, table))
                ? Optional.of(SnapshotExpirationArgumentPolicy.countAndCutoff()) : Optional.empty();
    }

    private boolean supportsBlobExpiration(LanceTableHandle selected) {
        return selected.version() > 0 && selected.datasetUri().startsWith("s3://")
                && LanceManagedBlobDeclaration.declared(selected.properties())
                && controlPlane.orElse(null) instanceof LanceBlobRetention.Controller;
    }

    @Override
    public List<TypedRow> executeRetention(ConnectorSession session, String procedureName,
            Map<String, String> arguments, ConnectorMaintenanceRun run,
            Runnable requireAuthority) {
        requireAuthority.run();
        if (!"expire_snapshots".equals(procedureName)
                || !arguments.keySet().equals(Set.of("arg0", "arg1", "arg2", "arg3"))
                || !("true".equalsIgnoreCase(arguments.get("arg3")) || "false".equalsIgnoreCase(arguments.get("arg3")))
                || !(nativeControl() instanceof LanceBlobRetention.Controller controller)) {
            throw new IllegalArgumentException("Blob expiration requires a controlled maintenance invocation");
        }
        String[] names = arguments.get("arg0").split("\\.", -1);
        if (names.length != 2) throw new IllegalArgumentException("Expected one qualified Blob table");
        var table = store.get().load(catalog, LanceSessionIdentity.tenant(session),
                new SchemaTableName(names[0], names[1]));
        if (table == null || snapshotExpirationArgumentPolicy(session, table).isEmpty()) {
            throw new IllegalArgumentException("Only managed S3 Blob history supports expiration");
        }
        var current = new SourceSnapshot(LanceCatalogStore.state(table), store.get().loadSnapshot(table).reference());
        var request = new LanceBlobRetention.Request(current, run, session.getUser(),
                Long.parseLong(arguments.get("arg1")), Long.parseLong(arguments.get("arg2")),
                Boolean.parseBoolean(arguments.get("arg3")));
        var result = controller.expireBlobs(session, request, requireAuthority);
        return List.of(TypedRow.fromRawMap(Map.of(
                "dry_run", result.dryRun(), "eligible_objects", result.eligible(),
                "confirmed_absent", result.absent())));
    }

    /** Managed source heads are resolved by the exact catalog, tenant, schema and table key. */
    @Override public boolean supportsExactTableNameLookup() { return true; }

    @Override public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName) {
        String tenant = LanceSessionIdentity.tenant(session);
        if (warehouse.startsWith("oss://")) {
            var scope = LanceOriginalInputDefinitions.scope(session, catalog, tenant, tableName);
            if (scope.isPresent()) return store.get().loadOriginalOssBlobDefinition(scope.orElseThrow());
            var admitted = snapshots.observedOssScalarRead(session, tableName)
                    .or(() -> snapshots.currentOssMutationTarget(session, tableName));
            if (admitted.isPresent()) return admitted.orElseThrow().table();
        }
        return snapshots.servingOrdinary(session, new org.pangrova.connector.api.metadata.SourceTableKey(
                        tenant, tableName), 0)
                .map(LanceSnapshotResolver.Selection::table)
                .orElseGet(() -> store.get().load(catalog, tenant, tableName));
    }

    @Override
    public java.util.Optional<org.pangrova.connector.api.metadata.table.TableIdentity> getTableIdentity(
            ConnectorSession session, ConnectorTableHandle table) {
        var live = requireDefinition(session, table);
        return java.util.Optional.of(new org.pangrova.connector.api.metadata.table.TableIdentity(
                "LANCE", live.tableId(), live.datasetUri(), LanceTableHandle.hex(live.schemaFence())));
    }

    @Override
    public Set<RetainedSnapshotUse> retainedSnapshotUses(ConnectorSession session, ConnectorReadSelection selected) {
        if (!retainedRead(selected)) return Set.of();
        var table = requireTable(session, selected.handle());
        if (table.datasetUri().startsWith("s3://") && !LanceManagedBlobDeclaration.declared(table.properties())
                && snapshots.hasScopedPublication(session, table, selected.sourceIdentity())) {
            return Set.of(RetainedSnapshotUse.DIRECT_READ, RetainedSnapshotUse.MATERIALIZATION_INPUT);
        }
        return Set.of(RetainedSnapshotUse.DIRECT_READ);
    }

    private boolean retainedRead(ConnectorReadSelection selected) {
        return controlPlane.isPresent() && selected.handle() instanceof LanceTableHandle table
                && !LanceRealtimeTableDeclaration.declared(table.properties())
                && selected.state() == ReadSnapshotState.SNAPSHOT && table.version() > 0
                && selected.snapshotId().orElseThrow() == table.version()
                && selected.sourceIdentity().matches("lance-v1:[0-9a-f]{64}:[0-9a-f]{64}");
    }

    @Override
    public Optional<org.pangrova.connector.api.metadata.AcceptedSourceSnapshot> retainedPublication(
            ConnectorSession session, ConnectorReadSelection selected) {
        if (!retainedRead(selected)) {
            return Optional.empty();
        }
        var observed = snapshots.selectData(session, requireTable(session, selected.handle()));
        LanceReadSelection.requireSame(observed, selected);
        return observed.publication();
    }

    @Override
    public Optional<RetainedPartitionDeclaration> retainedPartitionDeclaration(ConnectorSession session,
            ConnectorTableHandle table, org.pangrova.connector.api.metadata.SplitPlanningBudget budget) {
        return retainedPartitionEnrollment(session, table, budget).map(RetainedPartitionEnrollment::declaration);
    }

    @Override
    public Optional<RetainedPartitionEnrollment> retainedPartitionEnrollment(ConnectorSession session,
            ConnectorTableHandle table, org.pangrova.connector.api.metadata.SplitPlanningBudget budget) {
        return snapshots.declareRetainedPartition(session, requireTable(session, table), budget)
                .map(original -> new RetainedPartitionEnrollment(new RetainedPartitionDeclaration(
                        LanceReadSelection.capture(original.selection()),
                        original.selection().publication().orElseThrow()), original.worker()));
    }

    @Override
    public Optional<ConnectorReadSelection> heldPartitionSelection(ConnectorSession session,
            ConnectorTableHandle table, org.pangrova.connector.api.index.SnapshotPinOwner owner,
            org.pangrova.connector.api.metadata.SplitPlanningBudget budget) {
        return snapshots.selectHeld(session, requireTable(session, table), owner, budget)
                .map(LanceSnapshotResolver.HeldSelection::selected).map(LanceReadSelection::capture);
    }

    @Override
    public Optional<RetainedPartitionSource> openRetainedPartitionSource(ConnectorSession session,
            ConnectorReadSelection selected, org.pangrova.connector.api.index.SnapshotPinOwner owner,
            org.pangrova.connector.api.metadata.SplitPlanningBudget budget) {
        if (!retainedRead(selected)) {
            return Optional.empty();
        }
        return snapshots.selectHeld(session, requireTable(session, selected.handle()), owner, budget).map(held -> {
            LanceReadSelection.requireSame(held.selected(), selected);
            return new RetainedPartitionSource(held.selected().publication().orElseThrow(),
                    new LancePartitionSplitSource(held.selected(), session, held.cursor(), budget),
                    held.cursor().worker());
        });
    }

    @Override
    public Optional<RealtimeHistoryBase> retainedRealtimeHistoryBase(
            ConnectorSession session, SourceTableKey key, RetainedEventDataset dataset) {
        LanceSessionIdentity.requireTenant(session, key.tenant());
        if (!key.tenant().equals(dataset.tenant()) || !catalog.equals(session.getCatalog().orElseThrow())
                || !key.table().schema().equals(session.getSchema().orElseThrow())
                || !warehouse.startsWith("s3://") || controlPlane.isEmpty()) {
            throw new SecurityException("Event Dataset is outside the serving session");
        }
        var query = session.getQueryAuthority().orElseThrow(() ->
                new SecurityException("Retained event history requires the admitted query owner"));
        try (var operation = query.enterOperation()) {
            if (query.isClosed()) throw new SecurityException("Event Dataset admission closed");
            var observed = store.get().historyBase(session, key, dataset);
            var base = observed.snapshot();
            var table = requireTable(session, base.table());
            var original = historyBase(new LanceSnapshotResolver.Selection(table, Optional.of(base.reference())))
                    .orElseThrow();
            var read = observed.admission().bind().apply(original.selection());
            var publication = original.publication();
            var manifest = read.metadata();
            if (query.isClosed() || !session.getUser().equals(read.principal())
                    || !query.queryId().equals(read.queryPin().orElseThrow().queryId())
                    || !key.table().schema().equals(read.name().schema()) || !key.table().table().equals(read.name().table())
                    || !publication.membershipId().equals(read.headSha256()) || read.headRevision() != publication.generation()
                    || !manifest.uri().equals(publication.datasetUri() + "/" + publication.manifestRelativePath())
                    || !manifest.revision().scopeSha256().equals(publication.exactRevisionScopeSha256())
                    || manifest.revision().sizeBytes() != publication.manifestSize()
                    || !manifest.sha256().equals(java.util.HexFormat.of().formatHex(publication.manifestSha256()))) {
                throw new SecurityException("Event Dataset admission differs from the original query or publication");
            }
            return Optional.of(new RealtimeHistoryBase(original.selection(), original.publication(), Optional.of(read)));
        }
    }

    @Override
    public Optional<RealtimeHistoryBase> retainedRealtimeHistoryBase(
            ConnectorSession session, ConnectorTableHandle table) {
        var selector = requireTable(session, table);
        if ((selector.version() != 2 && selector.version() != 3) || !selector.datasetUri().startsWith("s3://")
                || !LanceRealtimeTableDeclaration.declared(selector.properties()) || controlPlane.isEmpty()) {
            return Optional.empty();
        }
        var observed = snapshots.select(session, selector);
        var original = observed.table();
        var publication = observed.publication().orElseThrow();
        // Time-travel handles can carry the current row count. Only the reopened table is authoritative.
        if (!LanceRealtimeTableDeclaration.initialized(original)) {
            var merged = store.get().reopenRealtimeMergedBase(original);
            if (merged.isEmpty()) return Optional.empty();
            if (!LanceRealtimeTableDeclaration.samePublication(merged.orElseThrow(), publication)) {
                throw new IllegalStateException("Selected event table differs from its exact merged publication");
            }
        }
        if (!org.pangrova.common.crypto.Sha256Digests.isSha256Hex(publication.exactRevisionScopeSha256())) {
            return Optional.empty();
        }
        return historyBase(observed);
    }

    private static Optional<RealtimeHistoryBase> historyBase(LanceSnapshotResolver.Selection observed) {
        var publication = observed.publication().orElseThrow();
        var captured = LanceReadSelection.capture(observed);
        var selection = new ConnectorReadSelection(captured.handle(), captured.declaration(), TableStatistics.UNKNOWN,
                captured.state(), captured.snapshotId(), captured.sourceIdentity(), captured.schemaIdentity(),
                Optional.empty(), Optional.empty());
        return Optional.of(new RealtimeHistoryBase(selection, publication));
    }

    static RealtimeMergeTarget realtimeSuccessor(LanceCatalogStore.Snapshot selected,
            AcceptedSourceSnapshot base, long rows) {
        var table = selected.table();
        var actual = selected.reference();
        if (rows < 1 || rows > org.pangrova.protocol.catalog.RealtimeEventHistoryAuthority.MAX_STAGE_ROWS
                || !table.datasetUri().startsWith("s3://") || !LanceRealtimeTableDeclaration.initialized(table)
                || !LanceRealtimeTableDeclaration.identifies(table, actual)
                || !LanceRealtimeTableDeclaration.samePublication(actual, base)) {
            throw new IllegalArgumentException("Realtime merge differs from its exact initialized source or budget");
        }
        var target = new LanceTableHandle(table.catalog(), table.tenantId(), table.table(), table.tableId(),
                table.datasetUri(), table.columns(), table.properties(), table.schemaFence(),
                3, Math.addExact(table.revision(), 1), rows);
        return new RealtimeMergeTarget(new SourceSnapshot(LanceCatalogStore.state(table), actual),
                LanceCatalogStore.state(target));
    }

    @Override
    public Optional<org.pangrova.connector.api.metadata.ExternalSourceRegistrationService> externalSourceRegistration(
            ConnectorSession session) {
        return controlPlane.flatMap(control -> control.externalSourceRegistration(session));
    }

    @Override
    public Optional<org.pangrova.connector.api.metadata.RetainedGenerationOutput> generationOutputRetention(
            ConnectorSession session) {
        return controlPlane.map(control -> new LanceGenerationOutputRetention(catalog, this, session, store));
    }

    @Override
    public Optional<org.pangrova.connector.api.metadata.SnapshotPinProvider> getRetainedSnapshotPinProvider(
            ConnectorSession session) {
        return controlPlane.map(control ->
                new LanceRetainedSnapshotPinProvider(catalog, warehouse, session, store, control));
    }

    @Override
    public Optional<TableVersionToken> observeVersion(
            ConnectorSession session, ConnectorTableHandle table) {
        return Optional.of(version(requireDefinition(session, table)));
    }

    @Override
    public ConnectorTableHandle getCompactionTableHandle(ConnectorSession session, SchemaTableName table,
            String registeredFormat, String registeredTableId, String registeredLocation) {
        if (!"LANCE".equals(registeredFormat) || registeredTableId == null || registeredTableId.isBlank()
                || registeredLocation == null || !registeredLocation.startsWith(warehouse + "/")
                || !warehouse.startsWith("oss://") && !warehouse.startsWith("s3://")) return null;
        return store.get().compactionCandidate(session, catalog, table, registeredTableId, registeredLocation)
                .filter(LanceMetadata::ordinaryPublishedCompaction).orElse(null);
    }

    @Override
    public boolean supportsQualifiedWorkerCompaction(ConnectorSession session, ConnectorTableHandle table) {
        return selectWorkerCompactionSource(session, table).isPresent();
    }

    @Override
    public Optional<WorkerCompactionSource> selectWorkerCompactionSource(
            ConnectorSession session, ConnectorTableHandle table) {
        if (!(table instanceof LanceTableHandle)
                || (!warehouse.startsWith("s3://") && !warehouse.startsWith("oss://"))) {
            return Optional.empty();
        }
        var selected = requireTable(session, table);
        if (!ordinaryPublishedCompaction(selected)) return Optional.empty();
        return store.get().compactionCandidate(session, catalog, selected.table(), selected.tableId(),
                selected.datasetUri()).filter(selected::equals).map(original ->
                new WorkerCompactionSource(original.tableIdentity().orElseThrow(), version(original), true));
    }

    @Override
    public boolean requiresQualifiedWorkerCompaction(ConnectorSession session, ConnectorTableHandle table) {
        return (warehouse.startsWith("s3://") || warehouse.startsWith("oss://"))
                && table instanceof LanceTableHandle
                && ordinaryPublishedCompaction(requireTable(session, table));
    }

    @Override
    public Optional<org.pangrova.connector.api.metadata.table.TableIdentity> compactionTargetIdentity(
            ConnectorSession session, ConnectorTableHandle table) {
        if (!requiresQualifiedWorkerCompaction(session, table)) return getTableIdentity(session, table);
        var selected = requireTable(session, table);
        return store.get().compactionCandidate(session, catalog, selected.table(), selected.tableId(),
                selected.datasetUri()).filter(selected::equals).flatMap(LanceTableHandle::tableIdentity);
    }

    private static boolean ordinaryPublishedCompaction(LanceTableHandle selected) {
        return selected.version() > 0 && !LanceManagedBlobDeclaration.declared(selected.properties())
                && !LanceRealtimeTableDeclaration.declared(selected.properties());
    }

    private static TableVersionToken version(LanceTableHandle table) {
        return LanceReadSelection.version(table);
    }

    @Override
    public org.pangrova.connector.api.metadata.table.TableCapabilities getTableCapabilities(
            ConnectorSession session, ConnectorTableHandle table) {
        if (!(table instanceof LanceTableHandle handle)) return TableCapabilities.UNSUPPORTED;
        var base = LanceTableHandle.CAPABILITIES;
        if (!supportsBlobExpiration(handle)) return base;
        return new TableCapabilities(base.supportsWrite(), base.supportsDelete(), base.supportsEqualityDeleteRead(),
                base.supportsSnapshotIsolation(), base.supportsAbort(), base.supportsStatistics(), base.systemTables(),
                Set.of("EXPIRE_SNAPSHOTS"), base.writerFenceKind());
    }
    @Override public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table) {
        return declaration(snapshots.catalogDefinition(session, requireTable(session, table)));
    }

    private static ConnectorTableMetadata declaration(LanceTableHandle pinned) {
        return LanceReadSelection.declaration(pinned);
    }
    @Override
    public List<FileColumnDeclaration> getFileColumnDeclarations(ConnectorSession session, ConnectorTableHandle table) {
        return getTableReadMetadata(session, table).requireExactDeclaration().fileColumns();
    }
    @Override public ConnectorTableReadMetadata getTableReadMetadata(
            ConnectorSession session, ConnectorTableHandle table) {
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
        return LanceReadSelection.statistics(snapshots.selectData(session, requireTable(session, table)));
    }
    @Override public ConnectorReadSelection bindRead(ConnectorSession session, ConnectorTableHandle table) {
        return LanceReadSelection.capture(snapshots.selectData(session, requireTable(session, table)));
    }

    @Override public Optional<OriginalRetainedMediaSelection> originalRetainedMediaSelection(
            ConnectorSession session, ConnectorTableHandle handle) {
        var table = requireTable(session, handle);
        if (!table.datasetUri().startsWith("oss://") || table.version() <= 0) return Optional.empty();
        var scope = LanceOriginalInputDefinitions.require(session, table.catalog(), table.tenantId(), table.table());
        var original = store.get().originalBlobAppendBase(scope, table);
        if (original.profile() != org.pangrova.protocol.catalog.AcceptedSourceClosure.Profile.EXTENT_PACK) {
            throw new UnsupportedOperationException("Original retained OSS media requires its accepted P2 parent");
        }
        var reference = original.snapshot().reference();
        var selected = LanceReadSelection.capture(new LanceSnapshotResolver.Selection(table, Optional.of(reference)));
        return Optional.of(new OriginalRetainedMediaSelection(selected, reference));
    }

    @Override public Optional<OriginalRetainedMediaSelection> originalRetainedBlobReadSelection(
            ConnectorSession session, ConnectorTableHandle handle, long version) {
        var table = requireTable(session, handle);
        var extent = snapshots.originalTypedBlobReadSelection(session, table, version);
        if (extent.isPresent()) {
            var original = extent.orElseThrow();
            return Optional.of(new OriginalRetainedMediaSelection(
                    LanceReadSelection.capture(original), original.publication().orElseThrow()));
        }
        if (!table.datasetUri().startsWith("oss://")) return Optional.empty();
        var scope = LanceOriginalInputDefinitions.require(session, table.catalog(), table.tenantId(), table.table());
        var original = store.get().originalOssBlobReadDefinition(scope, table, version);
        var selected = LanceReadSelection.capture(new LanceSnapshotResolver.Selection(
                original.table(), Optional.of(original.reference())));
        return Optional.of(new OriginalRetainedMediaSelection(selected, original.reference()));
    }

    @Override
    public Optional<org.pangrova.connector.api.metadata.table.GeneratedValueReadEvidence> generatedValueReadEvidence(
            ConnectorSession session, ConnectorReadSelection selected) {
        if (controlPlane.isEmpty() || selected.state() != ReadSnapshotState.SNAPSHOT) return Optional.empty();
        var observed = snapshots.selectData(session, requireTable(session, selected.handle()));
        LanceReadSelection.requireSame(observed, selected);
        var publication = observed.publication().orElseThrow();
        if (!publication.datasetUri().startsWith("s3://")
                || publication.exactRevisionScopeSha256().isEmpty()) return Optional.empty();
        return controlPlane.orElseThrow().generatedValueSourceFields(session, publication,
                org.pangrova.connector.api.metadata.SplitPlanningBudget.standard())
                .map(fields -> LanceGeneratedSourceEvidence.capture(observed, selected, fields));
    }

    @Override public void validateReadBinding(ConnectorSession session, ConnectorReadSelection binding) {
        LanceReadSelection.requireSame(snapshots.selectData(session, requireTable(session, binding.handle())), binding);
    }

    @Override public ConnectorOutputTableHandle createTable(ConnectorSession session, ConnectorTableMetadata metadata) {
        if (warehouse.startsWith("s3://") && LanceManagedBlobDeclaration.declared(metadata.properties())) {
            if (metadata.properties().keySet().stream().anyMatch(key -> !key.startsWith("lance.blob."))) {
                throw new IllegalArgumentException("Managed Blob SQL only accepts Blob storage and column settings");
            }
            var owner = session.getQueryAuthority().orElseThrow(() ->
                    new UnsupportedOperationException("Managed Blob CREATE requires a live query owner"));
            try (var ignored = owner.enterOperation()) {
                return createOriginalInputTable(session, metadata, LanceManagedBlobDeclaration.sqlLimits(0));
            }
        }
        return createManagedDefinition(session, metadata);
    }

    private LanceOutputHandle createManagedDefinition(ConnectorSession session, ConnectorTableMetadata metadata) {
        String tenant = LanceSessionIdentity.tenant(session);
        requireManagedDeclaration(metadata);
        List<LanceColumn> columns = createColumns(metadata);
        var profile = LanceOutputHandle.schemaProfile(warehouse, metadata.properties(), columns);
        if (profile == org.pangrova.connector.api.enums.NativeDatasetSchemaProfile.REALTIME_EVENT
                && !nativeControl().supportsRealtimeEventTableCreate()) {
            throw new UnsupportedOperationException("Formal realtime event CREATE is not qualified");
        }
        byte[] fence = nativeControl().schemaFingerprint(session, metadata.typedColumns(), profile);
        String tableId = UUID.randomUUID().toString();
        var table = new LanceTableHandle(catalog, tenant, metadata.table(), tableId,
                warehouse + "/" + tableId + ".lance", columns, metadata.properties(), fence, 0, 1, 0);
        store.get().create(table);
        // Event v1 must retain its actual EMPTY_TRANSACTION and the two
        // exact final metadata receipts before the independent v2 operation.
        if (profile
                == org.pangrova.connector.api.enums.NativeDatasetSchemaProfile.REALTIME_EVENT
                && table.datasetUri().startsWith("s3://")) {
            return allocateQualifiedS3Ordinary(session, table);
        }
        return allocate(table, NativeWriteOperation.CREATE, "INSERT");
    }
    @Override public ConnectorOutputTableHandle createOriginalInputTable(ConnectorSession session,
            ConnectorTableMetadata metadata,
            org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits limits) {
        return createPrivateBlobDefinition(session, metadata, limits.maximumRows(), limits.maximumObjectBytes(),
                limits.maximumTotalBytes(), limits.maximumObjects());
    }

    /** Ordinary SQL planning uses the original typed metadata owner, not a version-derived cap. */
    @Override public Optional<org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits> sqlOriginalInputLimits(
            ConnectorSession session, ConnectorTableHandle table) {
        var requested = requireTable(session, table);
        if (!requested.datasetUri().startsWith("s3://")
                || !LanceManagedBlobDeclaration.declared(requested.properties())) {
            return requested.sqlOriginalInputLimits();
        }
        var base = qualifyOriginalInput(session, requested, false);
        return Optional.of(originalBlobLimits(requested, base));
    }

    private org.pangrova.connector.api.metadata.OriginalInputDefinitionScope originalBlobScope(
            ConnectorSession session, LanceTableHandle requested) {
        var owner = session.getQueryAuthority().orElseThrow(() ->
                new UnsupportedOperationException("Original Blob write requires a live query owner"));
        if (owner.isClosed()) throw new IllegalStateException("Original Blob write query owner is closed");
        return requested.datasetUri().startsWith("oss://")
                ? LanceOriginalInputDefinitions.require(session, requested.catalog(), requested.tenantId(),
                        requested.table())
                : new org.pangrova.connector.api.metadata.OriginalInputDefinitionScope(owner.queryId(),
                        requested.tenantId(), new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                                requested.catalog(), requested.table().schema(), requested.table().table()));
    }

    private static org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits originalBlobLimits(
            LanceTableHandle requested,
            Optional<org.pangrova.protocol.catalog.SourceExactClosureAuthority.OriginalBlobAppendBase> base) {
        boolean extent = base.map(value -> value.profile()
                == org.pangrova.protocol.catalog.AcceptedSourceClosure.Profile.EXTENT_PACK).orElse(false);
        return extent ? LanceManagedBlobDeclaration.extentSqlLimits(requested.rowCount())
                : LanceManagedBlobDeclaration.sqlLimits(requested.rowCount());
    }

    @Override public void requireOriginalInputWriteQualification(ConnectorSession session,
            ConnectorTableHandle table, boolean retained) {
        var requested = requireTable(session, table);
        originalBlobLimits(requested, qualifyOriginalInput(session, requested, retained));
    }

    /** A new original-input write requires an independently enrolled P2 owner; the selected base is immutable. */
    private Optional<org.pangrova.protocol.catalog.SourceExactClosureAuthority.OriginalBlobAppendBase>
            qualifyOriginalInput(ConnectorSession session, LanceTableHandle requested, boolean retained) {
        LanceManagedBlobDeclaration.qualifiedWriteColumns(requested.properties(), requested.columns());
        if (org.pangrova.common.file.StorageObjectScope.remoteProvider(requested.datasetUri()).isEmpty()) {
            throw new UnsupportedOperationException("Original Blob write requires qualified remote storage");
        }
        var scope = originalBlobScope(session, requested);
        if (requested.version() == 0) {
            if (retained) {
                throw new UnsupportedOperationException("Retained original Blob input requires an accepted P2 parent");
            }
            var create = store.get().originalBlobCreateScope(scope, requested);
            if (!nativeControl().supportsOriginalBlobExtentCreate(session, create)) {
                throw new UnsupportedOperationException("Original Blob CREATE requires independently qualified P2");
            }
            return Optional.empty();
        }
        var base = store.get().originalBlobAppendBase(scope, requested);
        if (base.profile() == org.pangrova.protocol.catalog.AcceptedSourceClosure.Profile.LEGACY
                && requested.rowCount() >= org.pangrova.protocol.catalog.LanceBlobAppendParent.MAX_ROWS) {
            throw new IllegalArgumentException("Original legacy Blob APPEND exceeds its accepted row budget");
        }
        if (retained && base.profile() != org.pangrova.protocol.catalog.AcceptedSourceClosure.Profile.EXTENT_PACK) {
            throw new UnsupportedOperationException("Retained original Blob input requires an accepted P2 parent");
        }
        if (!nativeControl().supportsOriginalBlobExtentAppend(session, base.snapshot().reference())) {
            throw new UnsupportedOperationException("Original Blob APPEND requires independently qualified P2");
        }
        return Optional.of(base);
    }

    @Override public ConnectorOutputTableHandle beginOriginalInputInsert(ConnectorSession session,
            ConnectorTableHandle table, org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits limits) {
        var current = requireTable(session, table);
        var base = qualifyOriginalInput(session, current, false);
        var admitted = originalBlobLimits(current, base);
        if (limits.maximumRows() > admitted.maximumRows()
                || limits.maximumObjectBytes() > admitted.maximumObjectBytes()
                || limits.maximumTotalBytes() > admitted.maximumTotalBytes()
                || limits.maximumObjects() > admitted.maximumObjects()) {
            throw new IllegalArgumentException("Managed Blob write requires its bounded current definition");
        }
        var output = base.map(value -> new LanceOutputHandle(current,
                newAllocation(current, NativeWriteOperation.APPEND), "INSERT", value.snapshot().reference()))
                .orElseGet(() -> newOutput(current, NativeWriteOperation.CREATE, "INSERT", false));
        boolean extent = base.map(value -> value.profile()
                == org.pangrova.protocol.catalog.AcceptedSourceClosure.Profile.EXTENT_PACK).orElse(false);
        var declared = LanceManagedBlobDeclaration.qualifiedWriteColumns(current.properties(), current.columns());
        var observed = nativeControl().managedBlobInputSchema(session,
                current.columns().stream().map(LanceColumn::metadata).toList(), declared);
        return output.withOriginalInput(LanceManagedBlobDeclaration.allocate(output, observed, limits.maximumRows(),
                limits.maximumObjectBytes(), limits.maximumTotalBytes(), limits.maximumObjects()), extent);
    }

    /** Freeze the official physical schema before creating a managed original-input definition. */
    LanceOutputHandle createPrivateBlobDefinition(ConnectorSession session, ConnectorTableMetadata metadata,
            long rows, long objectBytes, long totalBytes, int objects) {
        if (LanceRealtimeTableDeclaration.declared(metadata.properties())) {
            throw new IllegalArgumentException("Realtime event CREATE does not declare managed Blob input");
        }
        String tenant = LanceSessionIdentity.tenant(session);
        requireManagedLocation(metadata);
        var originalScope = warehouse.startsWith("oss://")
                ? LanceOriginalInputDefinitions.require(session, catalog, tenant, metadata.table()) : null;
        List<LanceColumn> columns = createColumns(metadata);
        var declared = LanceManagedBlobDeclaration.qualifiedWriteColumns(metadata.properties(), columns);
        var observed = nativeControl().managedBlobInputSchema(session, metadata.typedColumns(), declared);
        String tableId = UUID.randomUUID().toString();
        var table = new LanceTableHandle(catalog, tenant, metadata.table(), tableId,
                warehouse + "/" + tableId + ".lance", columns, metadata.properties(),
                observed.physicalSchemaSha256(), 0, 1, 0);
        var output = newOutput(table, NativeWriteOperation.CREATE, "INSERT", false);
        var frozen = LanceManagedBlobDeclaration.allocate(output, observed, rows, objectBytes, totalBytes, objects);
        var original = output.withOriginalInput(frozen);
        // Validate both original declaration and exact input before persisting the definition.
        if (originalScope != null) {
            store.get().createOriginalBlob(table, frozen, originalScope);
        } else {
            store.get().create(table);
        }
        return original;
    }

    static List<LanceColumn> createColumns(ConnectorTableMetadata metadata) {
        if (metadata.typedColumns().isEmpty() || metadata.columns().size() != metadata.typedColumns().size()) {
            throw new IllegalArgumentException("Lance CREATE requires exact ordered typed columns");
        }
        List<LanceColumn> columns = metadata.typedColumns().stream().map(LanceColumn::from).toList();
        columns.forEach(column -> LanceSchemaEvolutionPlan.requireUserColumnName(column.name()));
        if (!columns.stream().map(LanceColumn::name).toList().equals(metadata.columns())) {
            throw new IllegalArgumentException("Lance CREATE column order differs from typed schema");
        }
        columns.forEach(LanceColumn::requireManagedWriteSupported);
        LanceFileDeclaration.requireExact(columns, metadata.properties());
        return columns;
    }

    /** CREATE allocates a fresh managed dataset, never attaches existing files. */
    static void requireManagedDeclaration(ConnectorTableMetadata metadata) {
        if (LanceManagedBlobDeclaration.declared(metadata.properties())) {
            throw new UnsupportedOperationException(
                    "Managed Blob CREATE requires the qualified original-input and source-publication host");
        }
        requireManagedLocation(metadata);
    }

    static void requireManagedLocation(ConnectorTableMetadata metadata) {
        for (String property : metadata.properties().keySet()) {
            if ("location".equalsIgnoreCase(property) || "external".equalsIgnoreCase(property)) {
                throw new IllegalArgumentException(
                        "Lance CREATE supports managed tables only; external location registration is not supported");
            }
        }
    }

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
        LanceSchemaEvolutionPlan.requireUserColumnName(column.name());
        if (defaultValue != null) throw new UnsupportedOperationException("Lance ADD COLUMN DEFAULT is unsupported");
        var selected = requireTable(session, table);
        if (selected.version() > 0) {
            publishedAlter(session, selected).add(column, structuralProperties);
            return;
        }
        var current = unpublished(session, table);
        var next = LanceSchemaEvolutionPlan.add(current, column, structuralProperties);
        replaceUnpublishedColumns(session, current, next.columns(), next.properties());
    }

    @Override public void changeColumnType(ConnectorSession session, ConnectorTableHandle table, String name,
            org.pangrova.types.enums.PangrovaType type) {
        changeColumnType(session, table, new ConnectorTableMetadata.Column(name, type), Map.of());
    }

    @Override public void changeColumnType(ConnectorSession session, ConnectorTableHandle table,
            ConnectorTableMetadata.Column column, Map<String, String> structuralProperties) {
        var selected = requireTable(session, table);
        if (selected.version() > 0) {
            publishedAlter(session, selected).changeType(column, structuralProperties);
            return;
        }
        var current = unpublished(session, table);
        if (current.columns().stream().noneMatch(value -> value.name().equals(column.name()))) {
            throw new IllegalArgumentException("Lance CHANGE TYPE requires an existing column");
        }
        if (column.parameterizedType() == null) {
            switch (column.type()) {
                case DECIMAL, ARRAY, MAP, STRUCT, VECTOR -> throw new IllegalArgumentException(
                        "Lance CHANGE TYPE requires the exact parameterized column declaration");
                default -> { }
            }
        }
        var replacement = LanceColumn.from(column);
        replacement.requireManagedWriteSupported();
        var columns = current.columns().stream()
                .map(value -> value.name().equals(column.name()) ? replacement : value).toList();
        var properties = new LinkedHashMap<>(current.properties());
        LanceSchemaEvolutionPlan.STRUCTURAL_COLUMN_PROPERTIES.forEach(
                prefix -> properties.remove(prefix + column.name()));
        LanceSchemaEvolutionPlan.addStructuralProperties(properties, column.name(), structuralProperties);
        replaceUnpublishedColumns(session, current, columns, properties);
    }

    @Override public void dropColumn(ConnectorSession session, ConnectorTableHandle table, String column) {
        var selected = requireTable(session, table);
        if (selected.version() > 0) {
            publishedAlter(session, selected).drop(column);
            return;
        }
        var current = unpublished(session, table);
        var next = LanceSchemaEvolutionPlan.drop(current, column);
        replaceUnpublishedColumns(session, current, next.columns(), next.properties());
    }

    @Override public void renameColumn(ConnectorSession session, ConnectorTableHandle table, String from, String to) {
        var selected = requireTable(session, table);
        if (selected.version() > 0) {
            publishedAlter(session, selected).rename(from, to);
            return;
        }
        var current = unpublished(session, table);
        var next = LanceSchemaEvolutionPlan.rename(current, from, to);
        replaceUnpublishedColumns(session, current, next.columns(), next.properties());
    }

    private LancePublishedSchemaAlter publishedAlter(ConnectorSession session, LanceTableHandle table) {
        return new LancePublishedSchemaAlter(store.get(), nativeControl(), session, table);
    }

    @Override
    public StableRowDelete.Completion deleteStableRows(ConnectorSession session, ConnectorTableHandle table,
            StableRowDelete predicate, org.pangrova.connector.api.commit.WriteAuthorizationReceipt authority) {
        var selected = requireTable(session, table);
        if (selected.plannedDeleteMode() != org.pangrova.connector.api.enums.DeleteMutationMode.STABLE_ROWS) {
            throw new UnsupportedOperationException("Stable DELETE requires a qualified published ordinary table");
        }
        if (predicate instanceof StableRowDelete.BigintEquality eq
                && selected.columns().stream().noneMatch(c -> c.name().equals(eq.field())
                    && c.type() == org.pangrova.types.enums.PangrovaType.BIGINT)) {
            throw new IllegalArgumentException("Stable DELETE requires a declared BIGINT field");
        }
        var owner = session.getQueryAuthority().orElseThrow();
        try (var ignored = owner.enterOperation()) {
            var accepted = selected.datasetUri().startsWith("oss://")
                    ? snapshots.currentOssMutationTarget(session, selected.table())
                            .map(current -> new LanceCatalogStore.Snapshot(
                                    current.table(), current.publication().orElseThrow())).orElseThrow()
                    : store.get().loadSnapshot(selected);
            var original = accepted.reference();
            if (!selected.equals(accepted.table()) || original.exactRevisionScopeSha256().isEmpty()) {
                throw new IllegalStateException("DELETE requires the original exact retained table");
            }
            var base = new SourceSnapshot(LanceCatalogStore.state(selected), original);
            var completed = nativeControl().deleteStableRows(session, base, predicate, authority,
                    remaining -> LanceCatalogStore.state(afterDelete(selected, remaining)));
            var observed = LanceCatalogStore.decode(completed.snapshot().table());
            var expected = observed.rowCount() == selected.rowCount() ? selected
                    : afterDelete(selected, observed.rowCount());
            var reference = completed.snapshot().reference();
            if (!observed.equals(expected) || !reference.deployment().equals(original.deployment())
                    || !reference.tableId().equals(selected.tableId()) || reference.version() != observed.version()
                    || reference.generation() != base.table().generation()
                    || !reference.datasetUri().equals(selected.datasetUri())
                    || !reference.tenant().equals(selected.tenantId())
                    || !reference.exactRevisionScopeSha256().equals(original.exactRevisionScopeSha256())
                    || !java.security.MessageDigest.isEqual(reference.schemaSha256(), selected.schemaFence())
                    || (observed.version() == selected.version()) != reference.equals(original)) {
                throw new IllegalStateException("Stable DELETE did not return its accepted revision");
            }
            return completed;
        }
    }

    private static LanceTableHandle afterDelete(LanceTableHandle selected, long remaining) {
        if (remaining < 0 || remaining >= selected.rowCount()) {
            throw new IllegalArgumentException("Stable DELETE must remove a nonempty original selection");
        }
        return new LanceTableHandle(selected.catalog(), selected.tenantId(), selected.table(), selected.tableId(),
                selected.datasetUri(), selected.columns(), selected.properties(), selected.schemaFence(),
                Math.incrementExact(selected.version()), Math.incrementExact(selected.revision()), remaining);
    }

    @Override
    public InvalidatedBtree invalidatedBtree(ConnectorSession session, ConnectorTableHandle table, long version,
            String index) {
        var selected = requireTable(session, table);
        requireOrdinaryTable(selected);
        if (!selected.publishedOrdinaryS3() || selected.version() != version || selected.rowCount() <= 0) {
            throw new IllegalArgumentException("B-tree rebuild requires the current nonempty S3 snapshot");
        }
        return store.get().invalidatedBtree(selected, index);
    }

    @Override
    public ConnectorTableHandle scalarIndexTable(ConnectorSession session, SchemaTableName table, long version) {
        if (!warehouse.startsWith("oss://")) return getTableHandle(session, table);
        var key = new SourceTableKey(LanceSessionIdentity.tenant(session), table);
        var source = nativeControl().originalOssScalarIndexTarget(session, key).orElseThrow(() ->
                new UnsupportedOperationException("OSS B-tree requires its signed original scalar roles"));
        var selected = LanceCatalogStore.decode(source.table());
        if (!source.table().key().equals(key) || !selected.catalog().equals(catalog)
                || !selected.datasetUri().startsWith(warehouse + "/") || selected.version() != version
                || !selected.requiresStableRowIdentity()
                || !selected.datasetUri().equals(source.reference().datasetUri())
                || !selected.tableId().equals(source.reference().tableId())
                || !java.security.MessageDigest.isEqual(selected.schemaFence(), source.reference().schemaSha256())) {
            throw new IllegalStateException("Scalar index selection differs from its original accepted source");
        }
        return selected;
    }

    @Override
    public int scalarIndexFieldId(ConnectorSession session, ConnectorTableHandle table, long version, String field) {
        var selected = requireTable(session, table);
        LanceSchemaEvolutionPlan.requireUserColumnName(field);
        if (!selected.requiresStableRowIdentity() || selected.version() != version || selected.rowCount() <= 0
                || selected.columns().stream().noneMatch(column -> column.name().equals(field)
                        && column.type() == org.pangrova.types.enums.PangrovaType.BIGINT)) {
            throw new IllegalArgumentException(
                    "B-tree requires the current nonempty versioned snapshot and a BIGINT field");
        }
        return indexFieldId(session, selected, field);
    }

    @Override
    public OfficialIndexPublicationMetadata.Field officialIndexField(ConnectorSession session,
            ConnectorTableHandle table, long version, String field) {
        var selected = requireTable(session, table);
        LanceSchemaEvolutionPlan.requireUserColumnName(field);
        if (!selected.publishedOrdinaryS3() || selected.version() != version || selected.rowCount() <= 0) {
            throw new IllegalArgumentException("Official index requires the current nonempty S3 snapshot");
        }
        var specification = indexSpecification(selected, field);
        return new OfficialIndexPublicationMetadata.Field(indexFieldId(session, selected, field), specification);
    }

    private static SourceOfficialIndexIntent.Specification indexSpecification(LanceTableHandle table, String name) {
        var column = table.columns().stream().filter(value -> value.name().equals(name)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Missing declared official index field"));
        if (column.type() == org.pangrova.types.enums.PangrovaType.VARCHAR) {
            return new SourceOfficialIndexIntent.Utf8Bm25();
        }
        if (column.type() == org.pangrova.types.enums.PangrovaType.VECTOR
                && column.metadata().parameterizedType() instanceof org.pangrova.types.VectorType vector
                && vector.elementType() == org.pangrova.types.enums.VectorElementType.FLOAT
                && vector.getTypeSignature().equals(column.signature())) {
            return new SourceOfficialIndexIntent.IvfFlatL2(vector.dimension());
        }
        throw new IllegalArgumentException("Official index requires a declared VARCHAR or FLOAT vector field");
    }

    private int indexFieldId(ConnectorSession session, LanceTableHandle selected, String field) {
        requireOrdinaryTable(selected);
        var original = scalarSnapshot(session, selected);
        if (!original.table().equals(selected) || original.reference().exactRevisionScopeSha256().isEmpty()) {
            throw new IllegalStateException("Index selection differs from its original accepted source");
        }
        return nativeControl().schemaEvolutionFields(session, original.reference(),
                        org.pangrova.connector.api.metadata.SplitPlanningBudget.standard(), Set.of(field))
                .fields().stream()
                .filter(column -> column.name().equals(field)).findFirst().orElseThrow(
                        () -> new IllegalStateException("Index field is absent from its SDK manifest")).fieldId();
    }

    private LanceCatalogStore.Snapshot scalarSnapshot(ConnectorSession session, LanceTableHandle selected) {
        if (!selected.datasetUri().startsWith("oss://")) return store.get().loadSnapshot(selected);
        var source = snapshots.currentOssScalarIndexTarget(session, selected.table()).orElseThrow();
        if (!source.table().equals(selected)) throw new IllegalStateException("Original OSS scalar parent changed");
        return new LanceCatalogStore.Snapshot(source.table(), source.publication().orElseThrow());
    }

    /** Submit to the independent producer and observer through the original catalog authority. */
    @Override
    public SourceSnapshot publishQualifiedScalarIndex(ConnectorSession session, ConnectorTableHandle table,
            int stableFieldId, String field, String index,
            SourceScalarIndexIntent.Budget budget,
            byte[] originalAuthorizationScope, Optional<InvalidatedBtree> rebuild) {
        var selected = requireTable(session, table);
        requireOrdinaryTable(selected);
        var owner = session.getQueryAuthority().orElseThrow();
        try (var ignored = owner.enterOperation()) {
            var accepted = scalarSnapshot(session, selected);
            var original = accepted.table();
            if (!original.equals(selected)
                    || original.columns().stream().noneMatch(column -> column.name().equals(field))) {
                throw new IllegalArgumentException("Scalar index differs from its original declared field");
            }
            var next = new LanceTableHandle(original.catalog(), original.tenantId(), original.table(),
                    original.tableId(), original.datasetUri(), original.columns(), original.properties(),
                    original.schemaFence(), Math.addExact(original.version(), 1),
                    Math.addExact(original.revision(), 1), original.rowCount());
            var intent = new SourceScalarIndexIntent(
                    owner.queryId(), new SourceSnapshot(LanceCatalogStore.state(original), accepted.reference()),
                    LanceCatalogStore.state(next), stableFieldId, field, index,
                    SourceScalarIndexKind.BTREE, budget, rebuild);
            return nativeControl().publishScalarIndex(session, intent, originalAuthorizationScope);
        }
    }

    /** Submit one typed SDK index under the same exact source and authorization as the build. */
    @Override
    public SourceSnapshot publishQualifiedOfficialIndex(ConnectorSession session, ConnectorTableHandle table,
            int stableFieldId, String field, String index,
            SourceOfficialIndexIntent.Specification specification, SourceOfficialIndexIntent.Budget budget,
            byte[] originalAuthorizationScope) {
        var selected = requireTable(session, table);
        requireOrdinaryTable(selected);
        var owner = session.getQueryAuthority().orElseThrow();
        try (var ignored = owner.enterOperation()) {
            var accepted = store.get().loadSnapshot(selected);
            var original = accepted.table();
            if (!indexSpecification(original, field).equals(specification)) {
                throw new IllegalArgumentException("Official index specification differs from its declared field");
            }
            var next = new LanceTableHandle(original.catalog(), original.tenantId(), original.table(),
                    original.tableId(), original.datasetUri(), original.columns(), original.properties(),
                    original.schemaFence(), Math.addExact(original.version(), 1),
                    Math.addExact(original.revision(), 1), original.rowCount());
            var intent = new SourceOfficialIndexIntent(
                    owner.queryId(), new SourceSnapshot(LanceCatalogStore.state(original), accepted.reference()),
                    LanceCatalogStore.state(next), stableFieldId, field, index,
                    specification, budget);
            return nativeControl().publishOfficialIndex(session, intent, originalAuthorizationScope);
        }
    }

    private static void requireOrdinaryTable(LanceTableHandle table) {
        if (LanceRealtimeTableDeclaration.declared(table.properties())) {
            throw new UnsupportedOperationException("Realtime event table has a fixed typed event schema");
        }
    }

    private LanceTableHandle unpublished(ConnectorSession session, ConnectorTableHandle table) {
        var selected = requireTable(session, table);
        requireOrdinaryTable(selected);
        // The Blob writer binds a physical extension schema that ordinary DDL cannot reproduce.
        if (LanceManagedBlobDeclaration.declared(selected.properties())) {
            throw new UnsupportedOperationException("Managed Blob tables require their original schema");
        }
        if (selected.version() != 0 || selected.rowCount() != 0) {
            throw new UnsupportedOperationException(
                    "Lance published schema evolution requires a qualified Native commit");
        }
        var current = store.get().load(selected.catalog(), selected.tenantId(), selected.table());
        return LanceSnapshotResolver.requireExactEmptyDefinition(current, selected);
    }

    private void replaceUnpublishedColumns(ConnectorSession session, LanceTableHandle current,
            List<LanceColumn> columns, Map<String, String> properties) {
        LanceFileDeclaration.requireExact(columns, properties);
        var profile = LanceOutputHandle.schemaProfile(current.datasetUri(), properties, columns);
        byte[] schema = nativeControl().schemaFingerprint(session,
                columns.stream().map(LanceColumn::metadata).toList(), profile);
        var next = new LanceTableHandle(catalog, current.tenantId(), current.table(), current.tableId(),
                current.datasetUri(), columns, properties, schema, 0, Math.addExact(current.revision(), 1), 0);
        store.get().replaceUnpublishedDefinition(current, next);
    }

    private Optional<RealtimeCdcPublicationControl> realtimeControl() {
        // The existing host control object may expose this separate shared SPI.
        // Merely having ordinary Native metadata control never qualifies realtime writes.
        return controlPlane.filter(RealtimeCdcPublicationControl.class::isInstance)
                .map(RealtimeCdcPublicationControl.class::cast);
    }

    @Override
    public long realtimeEventBaseVersion(ConnectorSession session, ConnectorTableHandle table) {
        var pinned = requireTable(session, table);
        if (!LanceRealtimeTableDeclaration.declared(pinned.properties())
                || !LanceRealtimeCdcOutputHandle.exactColumns(pinned)) {
            throw new IllegalArgumentException("Expected the original explicitly declared realtime event table");
        }
        return pinned.version();
    }

    @Override
    public ConnectorOutputTableHandle beginOriginalRealtimeEventInsert(ConnectorSession session,
            ConnectorTableHandle table, ConnectorOutputTableHandle originalCreate) {
        if (!nativeControl().supportsRealtimeEventTableCreate()
                || !(originalCreate instanceof LanceOutputHandle original)
                || original.nativeDatasetSchemaProfile()
                    != org.pangrova.connector.api.enums.NativeDatasetSchemaProfile.REALTIME_EVENT
                || original.allocation().operation() != NativeWriteOperation.CREATE
                || original.nativeDatasetFileLimits().isEmpty()) {
            throw new UnsupportedOperationException("Original realtime event empty write is not qualified");
        }
        var owner = session.getQueryAuthority().orElseThrow();
        try (var ignored = owner.enterOperation()) {
            var pinned = requireTable(session, table);
            var originalTable = requireTable(session, original.table());
            LanceSnapshotResolver.requireExactEmptyDefinition(pinned, originalTable);
            return pinned.datasetUri().startsWith("s3://")
                    ? allocateQualifiedS3Ordinary(session, pinned)
                    : beginInsert(session, pinned);
        }
    }

    @Override
    public void initializeRealtimeEventTable(ConnectorSession session, ConnectorTableHandle table,
            byte[] originalAuthorizationScope) {
        var pinned = requireTable(session, table);
        long version = realtimeEventBaseVersion(session, pinned);
        if (version <= 0 || !nativeControl().supportsRealtimeEventTableCreate()) {
            throw new UnsupportedOperationException("Realtime event initialization requires its original empty CREATE");
        }
        var owner = session.getQueryAuthority().orElseThrow();
        try (var ignored = owner.enterOperation()) {
            var accepted = store.get().loadRealtimeInitializationSource(pinned, owner.queryId(),
                    session.getUser(), originalAuthorizationScope);
            if (version >= 2) {
                nativeControl().verifyRealtimeEventTable(session, accepted.reference(), originalAuthorizationScope);
                return;
            }
            var original = accepted.table();
            var successor = new LanceTableHandle(original.catalog(), original.tenantId(), original.table(),
                    original.tableId(), original.datasetUri(), original.columns(), original.properties(),
                    original.schemaFence(), 2, Math.addExact(original.revision(), 1), 0);
            var intent = new org.pangrova.connector.api.metadata.SourceRealtimeEventInitializationIntent(
                    owner.queryId(), new SourceSnapshot(LanceCatalogStore.state(original), accepted.reference()),
                    LanceCatalogStore.state(successor));
            var initialized = nativeControl().initializeRealtimeEventTable(session, intent, originalAuthorizationScope);
            if (initialized == null || initialized.reference().version() != 2
                    || !initialized.reference().tableId().equals(original.tableId())
                    || !initialized.reference().datasetUri().equals(original.datasetUri())) {
                throw new IllegalStateException("Original realtime initialization returned no accepted successor");
            }
            nativeControl().verifyRealtimeEventTable(session, initialized.reference(), originalAuthorizationScope);
        }
    }

    private record RealtimeAdmission(RealtimeCdcWriteQualification qualification,
            Optional<AcceptedSourceSnapshot> mergedBase) {}

    private RealtimeAdmission admitRealtimeBatch(LanceTableHandle pinned) {
        Optional<AcceptedSourceSnapshot> merged = Optional.empty();
        if (!LanceRealtimeTableDeclaration.initialized(pinned)) {
            if (LanceRealtimeTableDeclaration.mergedCandidate(pinned)) {
                merged = store.get().currentRealtimeMergedBase(pinned);
            }
            if (merged.isEmpty()) {
                return new RealtimeAdmission(RealtimeCdcWriteQualification.UNSUPPORTED_TARGET, Optional.empty());
            }
        }
        boolean available = realtimeControl()
                .filter(RealtimeCdcPublicationControl::realtimeEventsQualified).isPresent();
        return new RealtimeAdmission(available ? RealtimeCdcWriteQualification.READY
                : RealtimeCdcWriteQualification.RUNTIME_UNAVAILABLE, merged);
    }

    @Override
    public RealtimeCdcWriteQualification realtimeCdcWriteQualification(
            ConnectorSession session, ConnectorTableHandle table) {
        return admitRealtimeBatch(requireTable(session, table)).qualification();
    }

    @Override
    public RealtimeCdcOutputHandle beginRealtimeCdcEvents(
            ConnectorSession session, ConnectorTableHandle table,
            org.pangrova.connector.api.commit.WriteAuthorizationReceipt authorization) {
        var pinned = requireTable(session, table);
        var admission = admitRealtimeBatch(pinned);
        var qualification = admission.qualification();
        if (qualification != RealtimeCdcWriteQualification.READY) {
            throw new UnsupportedOperationException(qualification == RealtimeCdcWriteQualification.UNSUPPORTED_TARGET
                    ? "New Lance event batches require an initialized v2 or verified merged v3 event table"
                    : "Lance realtime event runtime is not qualified");
        }
        var accepted = admission.mergedBase().orElseGet(() -> store.get().loadSnapshot(pinned).reference());
        var directory = realtimeControl().orElseThrow().observeRealtimeEventStore(session, accepted, authorization);
        var allocation = new RealtimeCdcEventAllocation(
                accepted, directory, UUID.randomUUID());
        return new LanceRealtimeCdcOutputHandle(pinned, allocation,
                RealtimeCdcOutputHandle.MODE);
    }

    @Override
    public CommittedWrite finishRealtimeCdcEvents(ConnectorSession session,
            RealtimeCdcOutputHandle output, List<byte[]> fragments,
            DistributedWriteCommitContext context) {
        if (!(output instanceof LanceRealtimeCdcOutputHandle event)) {
            throw new IllegalArgumentException("Expected the original Lance realtime output handle");
        }
        var table = requireTable(session, event.table());
        var allocation = event.eventAllocation();
        if (context.cdcSource() == null || context.cdcSource().physicalSource().isEmpty() || context.copyFile() != null
                || !context.tenantId().equals(table.tenantId()) || context.baseSnapshotId() != table.version()
                || !allocation.matchesAcceptedBase(store.get().loadSnapshot(table).reference())) {
            throw new IllegalArgumentException(
                    "Lance realtime intent differs from its original accepted source and table");
        }
        var control = realtimeControl().filter(
                RealtimeCdcPublicationControl::realtimeEventsQualified)
                .orElseThrow(() -> new UnsupportedOperationException(
                        "Original realtime event runtime is not qualified"));
        // Native control consumes the current original journal claim and actual independent reopen proof.
        // No ordinary APPEND, base snapshot publication or source offset acknowledgement occurs here.
        return control.publishRealtimeEvents(session, allocation, fragments, context);
    }

    @Override public ConnectorOutputTableHandle beginInsert(ConnectorSession session, ConnectorTableHandle table) {
        var pinned = requireTable(session, table);
        if (pinned.datasetUri().startsWith("oss://") && pinned.supportsStableRowUpdate()
                && snapshots.currentOssMutationTarget(session, pinned.table()).isPresent()) {
            throw new UnsupportedOperationException("OSS stable mutation authority does not permit ordinary APPEND");
        }
        if (LanceRealtimeTableDeclaration.declared(pinned.properties()) && pinned.version() != 0) {
            throw new UnsupportedOperationException("Realtime event rows require the original CDC publication");
        }
        return allocate(pinned, pinned.version() == 0
                ? NativeWriteOperation.CREATE : NativeWriteOperation.APPEND, "INSERT");
    }
    @Override public ConnectorOutputTableHandle beginUpdate(ConnectorSession session, ConnectorTableHandle table) {
        return beginStableMutation(session, table, NativeWriteOperation.UPDATE);
    }

    @Override public ConnectorOutputTableHandle beginMerge(ConnectorSession session, ConnectorTableHandle table) {
        return beginStableMutation(session, table, NativeWriteOperation.MERGE);
    }

    @Override public ConnectorOutputTableHandle beginCdcMerge(ConnectorSession session, ConnectorTableHandle table) {
        throw new UnsupportedOperationException("Ordinary Lance MERGE does not consume CDC row kinds");
    }

    private LanceOutputHandle beginStableMutation(ConnectorSession session, ConnectorTableHandle table,
            NativeWriteOperation operation) {
        var pinned = requireTable(session, table);
        if (!pinned.supportsStableRowUpdate()) {
            throw new UnsupportedOperationException(
                    "Stable row replacement requires a published ordinary remote table");
        }
        if (pinned.datasetUri().startsWith("oss://")) {
            requireWritableDefinition(pinned);
            var owner = session.getQueryAuthority().orElseThrow();
            try (var ignored = owner.enterOperation()) {
                var base = store.get().ordinaryAppendBase(pinned);
                var source = base.snapshot().reference();
                if (!nativeControl().supportsOriginalOssStableMutation(session, source, operation)) {
                    throw new UnsupportedOperationException("Original OSS stable mutation is not qualified");
                }
                return new LanceOutputHandle(pinned, newAllocation(pinned, operation), operation.name(), source,
                        null, base.manifest().revision(), LanceOutputHandle.newOrdinaryLimits());
            }
        }
        return allocate(pinned, operation, operation.name());
    }

    @Override public ConnectorOutputTableHandle beginOverwrite(ConnectorSession session, ConnectorTableHandle table) {
        var pinned = requireTable(session, table);
        requireOrdinaryTable(pinned);
        if (pinned.datasetUri().startsWith("oss://")) {
            return newOriginalOssOverwriteOutput(session, pinned);
        }
        return allocate(pinned, pinned.version() == 0
                ? NativeWriteOperation.CREATE : NativeWriteOperation.OVERWRITE, "OVERWRITE");
    }

    @Override
    public boolean supportsAutomaticMaterializationRetirement() {
        return true;
    }

    @Override public void dropTable(ConnectorSession session, ConnectorTableHandle table) {
        store.get().drop(requireTable(session, table));
    }

    @Override public org.pangrova.connector.api.write.CommittedWrite finishDistributedWrite(
            ConnectorSession session, ConnectorOutputTableHandle output,
            List<byte[]> fragments, DistributedWriteCommitContext context) {
        if (!(output instanceof LanceOutputHandle lance)) {
            throw new IllegalArgumentException("Expected Lance output handle");
        }
        requireTable(session, lance.table());
        if (!context.tenantId().equals(lance.table().tenantId())
                || context.baseSnapshotId() != lance.table().version()) {
            throw new SecurityException("Lance write intent tenant or base snapshot mismatch");
        }
        var counts = LanceCommitFragments.validate(lance, fragments, context);
        long rows = counts.written();
        if (LanceRealtimeTableDeclaration.declared(lance.table().properties())
                && (lance.table().version() != 0 || rows != 0
                    || lance.allocation().operation() != NativeWriteOperation.CREATE)) {
            throw new IllegalArgumentException("Realtime event CREATE must publish an exactly empty original table");
        }
        var accepted = store.get().accepted(lance, fragments, context);
        if (accepted.isEmpty()) {
            var reservation = store.get().reserve(lance, fragments, context);
            var preparation = nativeControl().prepareWrite(session, output, fragments, context, reservation);
            if (preparation.outcome() != org.pangrova.connector.api.enums.NativeWritePreparationOutcome.PREPARED) {
                throw new ConnectorException(PangrovaErrorCode.CONNECTOR_WRITE_ERROR,
                        "Native dataset preparation is UNKNOWN; reserved objects remain held for replay");
            }
            accepted = Optional.of(store.get().accept(
                    lance, reservation, preparation.publication().orElseThrow(), counts.inserted()));
        }
        var reference = accepted.orElseThrow().reference();
        NativeWriteFinalization publication = new NativeWriteFinalization(NativeWriteCommitOutcome.COMMITTED,
                reference.version(), reference.manifestSha256());
        cleanupAfterBarrier(session, lance, context);
        notifyCommitted(lance, context, publication);
        // Replacements affect the SQL count but preserve cardinality in the published dataset.
        return CommittedWrite.of("INSERT".equals(lance.writeMode())
                || lance.allocation().operation().updatesStableRows(), rows);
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
        var type = switch (output.allocation().operation()) {
            case UPDATE, MERGE -> org.pangrova.connector.api.enums.CommitEventType.MERGE;
            case OVERWRITE -> org.pangrova.connector.api.enums.CommitEventType.OVERWRITE;
            case CREATE, APPEND -> org.pangrova.connector.api.enums.CommitEventType.APPEND;
            case DELETE -> throw new IllegalArgumentException("DELETE requires row deletion publication");
        };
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
    private LanceTableHandle requireDefinition(ConnectorSession session, ConnectorTableHandle table) {
        var selector = requireTable(session, table);
        return snapshots.catalogDefinition(session, selector);
    }

    private LanceOutputHandle allocate(LanceTableHandle table,
            NativeWriteOperation operation, String mode) {
        requireWritableDefinition(table);
        return newOutput(table, operation, mode, false);
    }

    private void requireWritableDefinition(LanceTableHandle table) {
        if (LanceManagedBlobDeclaration.declared(table.properties())) {
            throw new UnsupportedOperationException(
                    "Managed Blob requires the qualified original-input and source-publication host");
        }
        table.columns().forEach(LanceColumn::requireManagedWriteSupported);
        if (table.version() == 0) {
            var current = store.get().load(table.catalog(), table.tenantId(), table.table());
            LanceSnapshotResolver.requireExactEmptyDefinition(current, table);
        }
    }

    /**
     * Exact S3 allocation for explicitly admitted schema profiles.
     * Only already admitted INSERT execution may opt into the same closed-file custody contract.
     */
    LanceOutputHandle allocateQualifiedS3Ordinary(ConnectorSession session, ConnectorTableHandle handle) {
        var owner = session.getQueryAuthority().orElseThrow();
        try (var ignored = owner.enterOperation()) {
            var table = requireTable(session, handle);
            if (!table.datasetUri().startsWith("s3://")) {
                throw new IllegalArgumentException("Qualified ordinary S3 allocation requires its original S3 source");
            }
            var operation = table.version() == 0 ? NativeWriteOperation.CREATE : NativeWriteOperation.APPEND;
            requireWritableDefinition(table);
            return newOutput(table, operation, "INSERT", true);
        }
    }

    private LanceOutputHandle newOriginalOssOverwriteOutput(ConnectorSession session, LanceTableHandle table) {
        requireWritableDefinition(table);
        if (table.version() <= 0 || LanceOutputHandle.schemaProfile(table.datasetUri(), table.properties(),
                table.columns()) != org.pangrova.connector.api.enums.NativeDatasetSchemaProfile.STANDARD) {
            throw new UnsupportedOperationException("OSS OVERWRITE requires a positive ordinary standard snapshot");
        }
        var owner = session.getQueryAuthority().orElseThrow();
        try (var ignored = owner.enterOperation()) {
            var base = store.get().ordinaryAppendBase(table);
            if (!nativeControl().supportsOriginalOrdinaryOssOverwrite(session, base.snapshot().reference())) {
                throw new UnsupportedOperationException(
                        "Original ordinary OSS OVERWRITE is not independently qualified");
            }
            var allocation = newAllocation(table, NativeWriteOperation.OVERWRITE);
            return new LanceOutputHandle(table, allocation, "OVERWRITE", base.snapshot().reference(), null,
                    base.manifest().revision(), LanceOutputHandle.newOrdinaryLimits());
        }
    }

    private LanceOutputHandle newOutput(LanceTableHandle table, NativeWriteOperation operation, String mode,
            boolean qualifiedS3) {
        var allocation = newAllocation(table, operation);
        boolean ordinaryS3 = table.datasetUri().startsWith("s3://")
                && !LanceManagedBlobDeclaration.declared(table.properties())
                && !LanceRealtimeTableDeclaration.declared(table.properties());
        if (ordinaryS3 && "OVERWRITE".equals(mode) && LanceOutputHandle.schemaProfile(
                table.datasetUri(), table.properties(), table.columns())
                == org.pangrova.connector.api.enums.NativeDatasetSchemaProfile.ORDINARY_VECTOR) {
            throw new UnsupportedOperationException("Ordinary VECTOR supports only CREATE and APPEND");
        }
        boolean exactFiles = qualifiedS3 || ordinaryS3 || table.datasetUri().startsWith("oss://");
        boolean replace = ordinaryS3 && "OVERWRITE".equals(mode) && operation == NativeWriteOperation.OVERWRITE;
        if (table.version() > 0 && (operation == NativeWriteOperation.APPEND && exactFiles
                || replace || operation.updatesStableRows())) {
            var original = store.get().ordinaryAppendBase(table);
            return new LanceOutputHandle(table, allocation, mode, original.snapshot().reference(), null,
                    original.manifest().revision(), LanceOutputHandle.newOrdinaryLimits());
        }
        if (table.version() == 0 && operation == NativeWriteOperation.CREATE
                && exactFiles && ("INSERT".equals(mode) || ordinaryS3 && "OVERWRITE".equals(mode))
                && !LanceManagedBlobDeclaration.declared(table.properties())) {
            return initialOutput(table, allocation, mode);
        }
        return new LanceOutputHandle(table, allocation, mode,
                table.version() == 0 ? null : store.get().loadSnapshot(table).reference());
    }
    static LanceOutputHandle initialOutput(LanceTableHandle table, NativeWriteAllocation allocation, String mode) {
        return new LanceOutputHandle(table, allocation, mode, null, null, null, LanceOutputHandle.newOrdinaryLimits());
    }

    static NativeWriteAllocation newAllocation(LanceTableHandle table, NativeWriteOperation operation) {
        String writeId = UUID.randomUUID().toString();
        return new NativeWriteAllocation(table.datasetUri(), operation, table.version(),
                table.schemaFence(), writeId, "_pangrova/write-staging/" + writeId, UUID.randomUUID().toString(),
                table.columns().stream().map(LanceColumn::name).toList());
    }

    record LanceColumnHandle(String columnName) implements ColumnHandle {}
}
