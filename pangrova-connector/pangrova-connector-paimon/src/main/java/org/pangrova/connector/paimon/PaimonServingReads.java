package org.pangrova.connector.paimon;

import org.pangrova.connector.paimon.enums.PaimonRetainedCompactionCohort;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.enums.DeleteMutationMode;
import org.pangrova.connector.api.enums.MetadataTableKind;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.enums.MergeMutationMode;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import org.pangrova.connector.api.enums.WriterFenceKind;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.compaction.CompactionMaintenanceProvider;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.ConnectorIndexCapabilities;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.ConnectorSplitSource;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.MetadataTableListing;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.RetainedGenerationOutput;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableCapabilities;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.ExternalSourceRegistrationService;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.paimon.handle.PaimonColumnHandle;
import org.pangrova.connector.paimon.type.PaimonTypeMapper;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.protocol.catalog.PaimonAppendSelection;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.protocol.catalog.PaimonServingCatalog.Selected;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.v2.DataSplit;

/** Observes schema before query admission and holds the original physical publication until query drain. */
final class PaimonServingReads implements ConnectorMetadata, ConnectorSplitManager,
        CompactionMaintenanceProvider {
    private static final TableCapabilities CAPABILITIES = new TableCapabilities(false, false, false, true, false,
            false, Set.of(), Set.of(), WriterFenceKind.NONE);
    private final String catalog;
    private final Map<String, String> config;
    private final PaimonServingCatalog host;
    private final Optional<PaimonCompactionAuthority> compaction;
    private final PaimonCompactionAuthority.MowQualification mowCompaction;
    private final PaimonCompactionAuthority.DynamicHashQualification dynamicHash;
    private final PaimonCompactionAuthority.LookupMorQualification lookupMor;
    private final Function<StorageProfile, ObjectStoreAccessorProvider> compactionProviders;
    private final PaimonSdkCatalogFormat format = new PaimonSdkCatalogFormat();
    private final PaimonSdkCatalogFormat dynamicFormat = format.withDynamicHashCompaction();
    private final PaimonSdkCatalogFormat lookupCompactionFormat = format.withLookupMorCompaction();
    private final Optional<ExternalSourceRegistrationService> externalRegistration;
    private record QueryHold(ConnectorSession session,
            Map<PaimonRetainedPublication, SnapshotPinOwner> pins) {}
    private final Map<ConnectorQueryAuthority, QueryHold> holds = new IdentityHashMap<>();

    PaimonServingReads(String catalog, Map<String, String> config, PaimonServingCatalog host,
            Optional<PaimonCompactionAuthority> compaction,
            Function<StorageProfile, ObjectStoreAccessorProvider> compactionProviders) {
        this(catalog, config, host, compaction, compactionProviders, PaimonCompactionAuthority.MowQualification.NONE);
    }

    PaimonServingReads(String catalog, Map<String, String> config, PaimonServingCatalog host,
            Optional<PaimonCompactionAuthority> compaction,
            Function<StorageProfile, ObjectStoreAccessorProvider> compactionProviders,
            PaimonCompactionAuthority.MowQualification mowCompaction) {
        this(catalog, config, host, compaction, compactionProviders, mowCompaction, Optional.empty());
    }

    PaimonServingReads(String catalog, Map<String, String> config, PaimonServingCatalog host,
            Optional<PaimonCompactionAuthority> compaction,
            Function<StorageProfile, ObjectStoreAccessorProvider> compactionProviders,
            PaimonCompactionAuthority.MowQualification mowCompaction,
            Optional<ExternalSourceRegistrationService> externalRegistration) {
        this(catalog, config, host, compaction, compactionProviders, mowCompaction,
                PaimonCompactionAuthority.DynamicHashQualification.NONE, externalRegistration);
    }

    PaimonServingReads(String catalog, Map<String, String> config, PaimonServingCatalog host,
            Optional<PaimonCompactionAuthority> compaction,
            Function<StorageProfile, ObjectStoreAccessorProvider> compactionProviders,
            PaimonCompactionAuthority.MowQualification mowCompaction,
            PaimonCompactionAuthority.DynamicHashQualification dynamicHash,
            Optional<ExternalSourceRegistrationService> externalRegistration) {
        this(catalog, config, host, compaction, compactionProviders, mowCompaction, dynamicHash,
                PaimonCompactionAuthority.LookupMorQualification.NONE, externalRegistration);
    }

    PaimonServingReads(String catalog, Map<String, String> config, PaimonServingCatalog host,
            Optional<PaimonCompactionAuthority> compaction,
            Function<StorageProfile, ObjectStoreAccessorProvider> compactionProviders,
            PaimonCompactionAuthority.MowQualification mowCompaction,
            PaimonCompactionAuthority.DynamicHashQualification dynamicHash,
            PaimonCompactionAuthority.LookupMorQualification lookupMor,
            Optional<ExternalSourceRegistrationService> externalRegistration) {
        this.lookupMor = Objects.requireNonNull(lookupMor);
        this.dynamicHash = Objects.requireNonNull(dynamicHash);
        this.mowCompaction = Objects.requireNonNull(mowCompaction);
        this.externalRegistration = Objects.requireNonNull(externalRegistration);
        this.catalog = catalog;
        this.config = Map.copyOf(config);
        this.host = host;
        this.compaction = compaction;
        this.compactionProviders = compactionProviders;
    }

    @Override public Optional<ConnectorIndexCapabilities> getScopedIndexSupport(ConnectorSession session) {
        var tenant = tenant(session);
        return host.scalarIndexPins(session, tenant).map(pins -> new PaimonRetainedScalarIndex(
                this, host, session, tenant, config, compactionProviders, pins));
    }

    // Scalar retention never supplies a Dataset or generated-value authority.
    @Override public Optional<org.pangrova.connector.api.metadata.SnapshotPinProvider>
            getRetainedSnapshotPinProvider(ConnectorSession session) {
        return Optional.empty();
    }

    Selected scalarSource(ConnectorSession session, ConnectorReadSelection binding) {
        if (!(binding.handle() instanceof Handle handle) || binding.state() != ReadSnapshotState.SNAPSHOT
                || binding.schemaIdentity().isEmpty() || binding.physicalOwner().isEmpty()) {
            throw new IllegalArgumentException("Scalar indexing requires an accepted Paimon snapshot");
        }
        validateReadBinding(session, binding);
        return handle.observed();
    }

    @Override public Optional<ExternalSourceRegistrationService> externalSourceRegistration(ConnectorSession session) {
        return externalRegistration;
    }

    private record Handle(Selected observed, long version, ConnectorReadSelection schema, boolean timeTravel)
            implements ConnectorTableHandle {
        @Override public String toString() { return "PaimonAcceptedSnapshot[version=" + version + "]"; }
        @Override public Handle withTimeTravelSnapshot(String token) {
            long target = Long.parseLong(token);
            if (target <= 0 || !Long.toString(target).equals(token)) {
                throw new IllegalArgumentException("Invalid Paimon snapshot");
            }
            return new Handle(observed, target, schema, true);
        }
        @Override public DeleteMutationMode plannedDeleteMode() {
            return !timeTravel && observed.pendingAddition().isEmpty()
                    && PaimonFixedPrimaryKeyWriteEffect.supportsInsert(
                    org.apache.paimon.schema.TableSchema.fromJson(observed.seed().json()))
                    ? DeleteMutationMode.MATCHED_ROWS : DeleteMutationMode.COPY_ON_WRITE;
        }
        @Override public MergeMutationMode mergeMutationMode() {
            return plannedDeleteMode() == DeleteMutationMode.MATCHED_ROWS
                    ? MergeMutationMode.ORDERED_ACTIONS : MergeMutationMode.COPY_ON_WRITE;
        }
        @Override public List<String> mutationKeyColumns() {
            return mergeMutationMode() == MergeMutationMode.ORDERED_ACTIONS
                    ? List.copyOf(org.apache.paimon.schema.TableSchema.fromJson(observed.seed().json()).primaryKeys())
                    : List.of();
        }
        @Override public TableCapabilities capabilities() { return CAPABILITIES; }
        @Override public Optional<TableIdentity> tableIdentity() { return schema.handle().tableIdentity(); }
        @Override public List<String> partitionKeys() { return schema.handle().partitionKeys(); }
    }

    private record InitialHandle(PaimonServingCatalog.Initial original, ConnectorReadSelection schema)
            implements ConnectorTableHandle {
        @Override public TableCapabilities capabilities() { return CAPABILITIES; }
        @Override public Optional<TableIdentity> tableIdentity() { return schema.handle().tableIdentity(); }
        @Override public List<String> partitionKeys() { return schema.handle().partitionKeys(); }
        @Override public String toString() { return "PaimonRegisteredEmptyTable"; }
    }

    private record HistoryHandle(SourceTableKey table, Selected boundary) implements ConnectorTableHandle {
        @Override public Optional<TableIdentity> tableIdentity() {
            return Optional.of(PaimonRetainedReadSelection.tableIdentity(boundary.publication().root()));
        }
        @Override public String toString() { return "PaimonAcceptedSnapshotHistory"; }
        @Override public ConnectorTableHandle withTimeTravelSnapshot(String token) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "Explicit time travel is not supported on Paimon retained snapshot history");
        }
    }

    private String tenant(ConnectorSession session) {
        var tenant = session.getProperties().get("tenant_id");
        if (tenant == null || tenant.isBlank() || session.getUser() == null || session.getUser().isBlank()
                || !session.getCatalog().equals(Optional.of(catalog))) {
            throw new SecurityException("Paimon serving requires the authorized tenant and catalog");
        }
        if (host instanceof PaimonServingCatalog.InsertContext initial) initial.requireSession(session);
        return tenant;
    }

    @Override public List<String> listSchemaNames(ConnectorSession session) {
        var tenant = tenant(session);
        return host.tables(session, tenant).stream().map(SchemaTableName::schema).distinct().toList();
    }
    @Override public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schema) {
        var tenant = tenant(session);
        return host.tables(session, tenant).stream().filter(table -> schema.isEmpty()
                || schema.orElseThrow().equals(table.schema())).toList();
    }
    @Override public boolean supportsExactTableNameLookup() { return true; }

    /**
     * This serving view owns no namespace lifecycle: it only observes retained publications.
     * Creation is explicitly unsupported instead of reporting a success that created nothing.
     */
    @Override public void createSchema(ConnectorSession session, String schemaName, Map<String, String> properties) {
        throw new UnsupportedOperationException("Paimon serving reads cannot create schemas");
    }

    /**
     * This serving view publishes no schema properties at all, so it never answers an option map.
     * The enrolled publication set is the only existence evidence it has: a name the host does not
     * serve is reported as absent rather than assumed to exist with no properties.
     */
    @Override public Optional<Map<String, String>> schemaProperties(ConnectorSession session, String schemaName) {
        if (listSchemaNames(session).stream().noneMatch(schemaName::equals)) {
            throw new SchemaNotFoundException(schemaName);
        }
        return Optional.empty();
    }

    private Handle handle(Selected selected, boolean timeTravel) {
        // The independent LOOKUP role exposes the exact maintenance declaration, not a row-read grant.
        var metadataFormat = qualifiedLookupMor(selected) || qualifiedLookupRead(selected)
                ? lookupCompactionFormat : servingFormat(selected);
        var schema = metadataFormat.metadataSelection(selected.publication(), selected.seed());
        if (selected.pendingAddition().isPresent()) {
            schema = PaimonRetainedReadSelection.afterAddition(selected, TableStatistics.UNKNOWN);
        }
        return new Handle(selected, selected.publication().snapshot(), schema, timeTravel);
    }

    @Override public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName table) {
        var key = new SourceTableKey(tenant(session), table);
        var selected = host.select(session, key, OptionalLong.empty());
        if (selected.isPresent()) return handle(selected.orElseThrow(), false);
        return host.initial(session, key).map(initial -> new InitialHandle(initial, format.emptySelection(initial)))
                .orElse(null);
    }

    @Override public ConnectorTableHandle getMetadataTableHandle(ConnectorSession session,
            SchemaTableName base, MetadataTableKind kind) {
        if ((kind == MetadataTableKind.FILES || kind == MetadataTableKind.PARTITIONS)
                && base.table().indexOf('$') < 0) {
            var key = new SourceTableKey(tenant(session), base);
            return host.select(session, key, OptionalLong.empty()).map(selected ->
                    PaimonAcceptedManifestReads.discover(host, session, catalog, key, selected, kind)).orElse(null);
        }
        if (kind != MetadataTableKind.SNAPSHOTS || base.table().indexOf('$') >= 0) {
            return ConnectorMetadata.super.getMetadataTableHandle(session, base, kind);
        }
        var table = new SourceTableKey(tenant(session), base);
        return host.select(session, table, OptionalLong.empty())
                .map(boundary -> qualifiedHistory(table, boundary)).orElse(null);
    }

    /** Each advertised metadata relation still requires independent authorization at discovery. */
    @Override public Optional<MetadataTableListing> getMetadataListing(ConnectorSession session,
            MetadataTableKind requested) {
        return requested == MetadataTableKind.SNAPSHOTS || requested == MetadataTableKind.FILES
                || requested == MetadataTableKind.PARTITIONS
                ? Optional.of(new MetadataTableListing(requested)) : Optional.empty();
    }

    private HistoryHandle qualifiedHistory(SourceTableKey table, Selected boundary) {
        var root = boundary.publication().root();
        if (!root.tenant().equals(table.tenant()) || !catalog.equals(root.deployment().catalog())
                || !root.schema().equals(table.table().schema()) || !root.table().equals(table.table().table())
                || !boundary.declaration().deployment().equals(root.deployment())) {
            throw new IllegalStateException("Paimon history does not match its authorized catalog and table");
        }
        if (!host.supportsSnapshotHistory(boundary)) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "The original Paimon catalog has not qualified Native snapshot history");
        }
        return new HistoryHandle(table, boundary);
    }

    private ConnectorReadSelection bindHistory(ConnectorSession session, HistoryHandle handle) {
        if (!tenant(session).equals(handle.table().tenant())) {
            throw new SecurityException("Paimon history belongs to another tenant");
        }
        var boundary = handle.boundary().publication();
        var verified = host.select(session, handle.table(), OptionalLong.of(boundary.snapshot())).orElseThrow();
        if (!verified.equals(handle.boundary().physical())) {
            throw new IllegalStateException("Paimon history changed since discovery");
        }
        var bound = qualifiedHistory(handle.table(), verified);
        var base = handle.table().table();
        var columns = PaimonTypeMapper.toPangrovaColumns(org.apache.paimon.table.system.SnapshotsTable.TABLE_TYPE);
        var metadata = new ConnectorTableMetadata(new SchemaTableName(base.schema(), base.table() + "$snapshots"),
                columns.stream().map(ConnectorTableMetadata.Column::name).toList(), columns, Map.of());
        return new ConnectorReadSelection(bound, new ConnectorTableReadMetadata(metadata,
                TableDeclarationEvidence.EXACT), TableStatistics.UNKNOWN, ReadSnapshotState.METADATA,
                OptionalLong.empty(), "paimon-history:" + boundary.fingerprint(), Optional.empty(), Optional.empty(),
                Optional.empty());
    }

    private Handle selected(ConnectorSession session, ConnectorTableHandle table) {
        var requested = (Handle) table;
        var original = requested.observed().publication().root();
        var key = new SourceTableKey(tenant(session), new SchemaTableName(original.schema(), original.table()));
        var selection = host.select(session, key, OptionalLong.of(requested.version())).orElseThrow();
        if ((!selection.publication().root().equals(original)
                && !(requested.timeTravel() && original.followsOriginal(selection.publication().root())))
                || (requested.version() == requested.observed().publication().snapshot()
                    && !selection.publication().equals(requested.observed().publication()))) {
            throw new IllegalStateException("Paimon source changed since discovery");
        }
        if (!requested.timeTravel() && requested.observed().pendingAddition().isPresent()) {
            if (!selection.equals(requested.observed().physical())) {
                throw new IllegalStateException("Paimon pending schema lost its original publication");
            }
            return handle(requested.observed(), false);
        }
        return handle(selection, requested.timeTravel());
    }

    private SourceTableKey initialKey(ConnectorSession session, InitialHandle observed) {
        var root = observed.original().root();
        var authorized = tenant(session);
        if (!authorized.equals(root.tenant()) || !catalog.equals(root.deployment().catalog())) {
            throw new IllegalArgumentException("Paimon initial declaration belongs to another tenant or catalog");
        }
        return new SourceTableKey(authorized, new SchemaTableName(root.schema(), root.table()));
    }

    private InitialHandle currentInitial(ConnectorSession session, InitialHandle observed) {
        var current = host.initial(session, initialKey(session, observed)).orElseThrow();
        if (!current.equals(observed.original())) {
            throw new IllegalStateException("Original Paimon empty head changed");
        }
        return new InitialHandle(current, format.emptySelection(current));
    }

    private InitialHandle readInitial(ConnectorSession session, InitialHandle observed) {
        var original = observed.original();
        var retained = host.initialForRead(session, initialKey(session, observed), original).orElseThrow(
                () -> new IllegalStateException("Original Paimon empty read declaration is no longer retained"));
        if (!retained.equals(original)) {
            throw new IllegalStateException("Original Paimon empty read differs from its observed declaration");
        }
        return new InitialHandle(retained, format.emptySelection(retained));
    }

    private ConnectorReadSelection selection(ConnectorSession session, ConnectorTableHandle table) {
        if (table instanceof PaimonAcceptedManifestReads.Relation manifest) {
            return PaimonAcceptedManifestReads.bind(host, session, catalog, tenant(session), manifest);
        }
        if (table instanceof HistoryHandle history) return bindHistory(session, history);
        return table instanceof InitialHandle initial ? readInitial(session, initial).schema()
                : selected(session, table).schema();
    }

    @Override public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table) {
        return selection(session, table).declaration().metadata();
    }

    @Override public ConnectorTableReadMetadata getTableReadMetadata(ConnectorSession session,
            ConnectorTableHandle table) {
        if (table instanceof PaimonAcceptedManifestReads.Relation) return selection(session, table).declaration();
        if (table instanceof HistoryHandle history) return bindHistory(session, history).declaration();
        return ConnectorMetadata.super.getTableReadMetadata(session, table);
    }

    @Override public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle table) {
        Map<String, ColumnHandle> result = new LinkedHashMap<>();
        for (var col : getTableMetadata(session, table).typedColumns()) {
            int id = table instanceof PaimonAcceptedManifestReads.Relation
                    ? col.fieldId().orElse(result.size() + 1) : col.fieldId().orElseThrow();
            result.put(col.name(), new PaimonColumnHandle(id, col.name(), col.type()));
        }
        return Map.copyOf(result);
    }

    @Override public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle table) {
        if (table instanceof PaimonAcceptedManifestReads.Relation) return selection(session, table).statistics();
        if (table instanceof HistoryHandle history) return bindHistory(session, history).statistics();
        if (table instanceof InitialHandle initial) return readInitial(session, initial).schema().statistics();
        var chosen = selected(session, table);
        var query = session.getQueryAuthority();
        var schema = org.apache.paimon.schema.TableSchema.fromJson(chosen.observed().seed().json());
        boolean keyed = !schema.primaryKeys().isEmpty();
        if (PaimonManifestClosure.supportsLookupMor(schema)) {
            return lookupStatistics(session, chosen, query);
        }
        if (query.isEmpty() || (keyed && !PaimonRetainedMowScan.supports(schema)
                && !PaimonFixedPrimaryKeyCompaction.supports(schema) && !qualifiedDynamicHash(chosen.observed()))) {
            return chosen.schema().statistics();
        }
        var authority = query.orElseThrow();
        try (var operation = authority.enterOperation()) {
            var publication = chosen.observed().publication();
            var owner = hold(session, authority, publication);
            // Fixed append manifests carry per-bucket sequence intervals. Reconcile the exact SDK
            // inventory under the same query hold as SELECT before publishing bytes and file counts.
            boolean fixedAppend = publication.root().scope().tableRoot().startsWith("s3://")
                    && PaimonFixedSequenceCompaction.managed(schema);
            if (keyed || fixedAppend) {
                Runnable checkpoint = () -> {
                    if (authority.isClosed()) throw new IllegalStateException("Paimon query admission closed");
                };
                var checked = inspectServing(session, chosen.observed(), chosen.schema(), owner, checkpoint,
                        candidates -> checkpoint.run());
                return checked.statistics();
            }
            var accepted = host.acceptedRequest(session, publication, owner);
            if (!publication.equals(accepted.accepted())) {
                throw new IllegalStateException("Paimon statistics receipt differs from the selected publication");
            }
            // The original accepted request holds the SDK summary. Do not reopen the latest snapshot
            // or use physical records as a logical count for primary-key tables.
            var snapshot = PaimonAcceptedSnapshot.require(accepted);
            host.validate(session, publication, owner);
            Long rows = snapshot.totalRecordCount();
            return new TableStatistics(rows == null ? -1 : rows, -1);
        }
    }

    private TableStatistics lookupStatistics(ConnectorSession session, Handle chosen,
            Optional<ConnectorQueryAuthority> query) {
        var selected = chosen.observed();
        if (query.isEmpty() || !(qualifiedLookupMor(selected) || qualifiedLookupRead(selected))) {
            throw new SecurityException("LOOKUP metadata requires its qualified publication and query authority");
        }
        var authority = query.orElseThrow();
        try (var operation = authority.enterOperation()) {
            var owner = hold(session, authority, selected.publication());
            return PaimonLookupMorStatistics.inspect(session, host, selected, chosen.schema(), owner,
                    config, compactionProviders, () -> {
                        if (authority.isClosed()) throw new IllegalStateException("Paimon query admission closed");
                    });
        }
    }

    @Override public Optional<TableIdentity> getTableIdentity(ConnectorSession session, ConnectorTableHandle table) {
        return selection(session, table).handle().tableIdentity();
    }

    @Override public Optional<TableVersionToken> observeVersion(ConnectorSession session, ConnectorTableHandle table) {
        if (table instanceof InitialHandle initial) {
            currentInitial(session, initial);
            return Optional.empty();
        }
        return Optional.of(PaimonCompactionAuthority.version(selected(session, table).observed().publication()));
    }

    /** Only binds the exact retained candidate; the host's qualified Worker scheduler owns activation. */
    /** Retained authority never allows coordinator-local physical compaction. */
    @Override public boolean requiresQualifiedWorkerCompaction(ConnectorSession session, ConnectorTableHandle table) {
        return table instanceof Handle;
    }

    @Override public Optional<CompactionMaintenance> compactionMaintenance(
            ConnectorSession session, ConnectorTableHandle table, ConnectorMaintenanceRun run) {
        if (compaction.isEmpty() || !(table instanceof Handle requested) || requested.timeTravel()
                || requested.observed().pendingAddition().isPresent()) {
            return Optional.empty();
        }
        boolean lookup = isLookupMor(requested.observed());
        if (lookup && !qualifiedLookupMor(requested.observed())) return Optional.empty();
        boolean dynamic = isDynamicHash(requested.observed());
        if (dynamic && !qualifiedDynamicHash(requested.observed())) {
            return Optional.empty();
        }
        boolean mow = isMow(requested);
        if (mow && !mowCompaction.qualifies(requested.observed().declaration(), tenant(session))) {
            return Optional.empty();
        }
        var current = currentTarget(session, selected(session, table).observed());
        var root = current.publication().root();
        if (mow && !mowCompaction.qualifies(current.declaration(), root.tenant())) return Optional.empty();
        if (dynamic && !qualifiedDynamicHash(current)) return Optional.empty();
        if (lookup && !qualifiedLookupMor(current)) return Optional.empty();
        var key = new SourceTableKey(root.tenant(), new SchemaTableName(root.schema(), root.table()));
        var target = new PaimonRetainedCompactionMaintenance.Target(key, session.getUser(), run, current);
        var drafts = java.nio.file.Path.of(config.getOrDefault("temp-dir", PaimonConnectorFactory.defaultTempDir()))
                .toAbsolutePath().normalize();
        return Optional.of(new PaimonRetainedCompactionMaintenance(target, compaction.orElseThrow(), config, drafts,
                compactionProviders, lookup ? PaimonRetainedCompactionCohort.LOOKUP_MOR
                        : dynamic ? PaimonRetainedCompactionCohort.DYNAMIC_HASH
                        : mow ? PaimonRetainedCompactionCohort.FIXED_MOW : PaimonRetainedCompactionCohort.ORIGINAL));
    }

    @Override public boolean supportsOriginalSdkInsert(ConnectorSession session, ConnectorTableHandle table) {
        if (table instanceof InitialHandle initial) {
            var source = initial.original();
            return allowsAppend(session, source.declaration(), source.seed());
        }
        return table instanceof Handle handle && !handle.timeTravel() && !isDynamicHash(handle.observed())
                && allowsAppend(session, handle.observed().declaration(), handle.observed().seed());
    }

    private boolean allowsAppend(ConnectorSession session,
            org.pangrova.connector.api.metadata.SourceCatalogDeclaration declaration,
            org.pangrova.protocol.catalog.PaimonInitialSchema seed) {
        var schema = org.apache.paimon.schema.TableSchema.fromJson(seed.json());
        if (PaimonManifestClosure.supportsLookupMor(schema)) {
            return PaimonFixedPrimaryKeyWriteEffect.managedLookupMor(schema, seed.objectUri());
        }
        if (!PaimonRetainedMowScan.supports(schema)) return true;
        // Only managed, write-only roots with independent maintenance authority may stage level zero.
        return !schema.options().containsKey("path") && PaimonFixedPrimaryKeyWriteEffect.writeOnlyMow(schema)
                && compaction.isPresent() && mowCompaction.qualifies(declaration, tenant(session));
    }

    @Override public boolean supportsOriginalSdkMerge(ConnectorSession session, ConnectorTableHandle table) {
        return table instanceof Handle handle && handle.mergeMutationMode() == MergeMutationMode.ORDERED_ACTIONS;
    }

    @Override public ConnectorOutputTableHandle beginMerge(ConnectorSession session, ConnectorTableHandle table) {
        if (!supportsOriginalSdkMerge(session, table)) {
            throw new IllegalArgumentException("Paimon MERGE requires its exact fixed-primary-key serving snapshot");
        }
        var current = currentTarget(session, ((Handle) table).observed());
        var parent = current.publication();
        return format.planMergeHandle(current.declaration(), new PaimonAppendSelection(parent.root(),
                parent.revision(), parent.snapshot(), current.seed(), Optional.of(parent)));
    }

    @Override public boolean supportsOriginalSdkDelete(ConnectorSession session, ConnectorTableHandle table) {
        return table instanceof Handle handle && handle.plannedDeleteMode() == DeleteMutationMode.MATCHED_ROWS;
    }

    @Override public ConnectorOutputTableHandle beginDelete(ConnectorSession session, ConnectorTableHandle table) {
        if (!supportsOriginalSdkDelete(session, table)) {
            throw new IllegalArgumentException("Paimon DELETE requires the exact fixed-primary-key serving snapshot");
        }
        var current = currentTarget(session, ((Handle) table).observed());
        var parent = current.publication();
        return format.planDeleteHandle(current.declaration(), new PaimonAppendSelection(parent.root(),
                parent.revision(), parent.snapshot(), current.seed(), Optional.of(parent)));
    }

    /** Planning allocates names only. The host must still admit the writer and issue its exact journal. */
    @Override public ConnectorOutputTableHandle beginInsert(ConnectorSession session, ConnectorTableHandle table) {
        if (table instanceof InitialHandle initial) {
            var current = currentInitial(session, initial).original();
            if (!allowsAppend(session, current.declaration(), current.seed())) {
                throw new IllegalArgumentException("Paimon MOW insert requires qualified write-only maintenance");
            }
            return format.planAppendHandle(current.declaration(), new PaimonAppendSelection(current.root(),
                    current.revision(), 0, current.seed(), Optional.empty()));
        }
        var requested = (Handle) table;
        if (requested.timeTravel()) {
            throw new IllegalArgumentException("Paimon historical selection cannot be an insert target");
        }
        if (!supportsOriginalSdkInsert(session, requested)) {
            throw new IllegalArgumentException("Paimon read-only keyed selection cannot be an insert target");
        }
        var current = currentTarget(session, requested.observed());
        var parent = current.publication();
        return format.planAppendHandle(current.declaration(), new PaimonAppendSelection(current.targetRoot(),
                parent.revision(), parent.snapshot(), current.pendingAddition().orElse(current.seed()),
                Optional.of(parent), current.seed().sha256()));
    }

    private static boolean isLookupMor(Selected selected) {
        return PaimonManifestClosure.supportsLookupMor(
                org.apache.paimon.schema.TableSchema.fromJson(selected.seed().json()));
    }

    private boolean qualifiedLookupRead(Selected selected) {
        return isLookupMor(selected) && host.supportsLookupMorRead(selected);
    }

    private boolean qualifiedLookupMor(Selected selected) {
        return isLookupMor(selected) && lookupMor.qualifies(selected.declaration(), selected.publication());
    }

    private static boolean isDynamicHash(Selected selected) {
        return PaimonManifestClosure.supportsDynamicHash(
                org.apache.paimon.schema.TableSchema.fromJson(selected.seed().json()));
    }

    private boolean qualifiedDynamicHash(Selected selected) {
        return isDynamicHash(selected) && dynamicHash.qualifies(selected.declaration(), selected.publication());
    }

    private PaimonSdkCatalogFormat servingFormat(Selected selected) {
        return qualifiedDynamicHash(selected) ? dynamicFormat : format;
    }

    private static boolean isMow(Handle handle) {
        return PaimonRetainedMowScan.supports(
                org.apache.paimon.schema.TableSchema.fromJson(handle.observed().seed().json()));
    }

    private Selected currentTarget(ConnectorSession session, Selected observed) {
        var root = observed.publication().root();
        var authorizedTenant = tenant(session);
        if (!authorizedTenant.equals(root.tenant()) || !catalog.equals(root.deployment().catalog())) {
            throw new IllegalArgumentException("Paimon mutation target belongs to another tenant or catalog");
        }
        var key = new SourceTableKey(authorizedTenant, new SchemaTableName(root.schema(), root.table()));
        var current = host.select(session, key, OptionalLong.empty()).orElseThrow();
        if (!current.equals(observed) || !root.deployment().equals(current.declaration().deployment())) {
            throw new IllegalStateException("Paimon mutation requires the current original accepted publication");
        }
        return current;
    }

    @Override public TableCapabilities getTableCapabilities(ConnectorSession session, ConnectorTableHandle table) {
        return table.capabilities();
    }

    @Override public Optional<org.pangrova.connector.api.metadata.SnapshotPinProvider>
            getGeneratedValueSnapshotPinProvider(ConnectorSession session) {
        return Optional.of(new PaimonGeneratedSnapshotPinProvider(catalog, tenant(session), session,
                host, format, config));
    }

    @Override public Optional<RetainedGenerationOutput> generationOutputRetention(ConnectorSession session) {
        return Optional.of(new PaimonGenerationOutputRetention(session, host, tenant(session)));
    }

    @Override public ConnectorReadSelection bindRead(ConnectorSession session, ConnectorTableHandle table) {
        if (table instanceof PaimonAcceptedManifestReads.Relation manifest) {
            return PaimonAcceptedManifestReads.bind(host, session, catalog, tenant(session), manifest);
        }
        if (table instanceof HistoryHandle history) return bindHistory(session, history);
        if (table instanceof InitialHandle initial) {
            var chosen = readInitial(session, initial);
            return chosen.schema().withHandle(chosen);
        }
        var chosen = selected(session, table);
        return chosen.schema().withHandle(chosen);
    }

    @Override public void validateReadBinding(ConnectorSession session, ConnectorReadSelection binding) {
        if (!bindRead(session, binding.handle()).equals(binding)) {
            throw new IllegalStateException("Paimon accepted read binding changed");
        }
    }

    @Override public synchronized void beginQuery(ConnectorQueryAuthority authority) {
        try (var operation = authority.enterOperation()) {
            holds.computeIfAbsent(authority, unused -> new QueryHold(null, new HashMap<>()));
        }
    }

    private synchronized SnapshotPinOwner hold(ConnectorSession session, ConnectorQueryAuthority authority,
            PaimonRetainedPublication publication) {
        var hold = holds.get(authority);
        if (hold == null) throw new IllegalStateException("Paimon serving requires its admitted query owner");
        if (hold.session() == null) {
            hold = new QueryHold(session, hold.pins());
            holds.put(authority, hold);
        } else if (hold.session() != session && (!Objects.equals(hold.session().getProperties().get("tenant_id"),
                session.getProperties().get("tenant_id"))
                || !Objects.equals(hold.session().getUser(), session.getUser())
                || !hold.session().getQueryAuthority().equals(session.getQueryAuthority()))) {
            throw new SecurityException("Paimon query hold session changed");
        }
        var owner = hold.pins().computeIfAbsent(publication, unused -> new SnapshotPinOwner(
                UUID.randomUUID().toString(), 0, authority.queryId()));
        host.pin(hold.session(), publication, owner);
        return owner;
    }

    @Override public synchronized void cleanupQuery(ConnectorQueryAuthority authority) {
        if (!authority.isClosed()) throw new IllegalStateException("Paimon cleanup requires closed query admission");
        authority.requireDrained();
        var hold = holds.get(authority);
        if (hold != null) {
            if (!hold.pins().isEmpty() && hold.session() == null) {
                throw new IllegalStateException("Paimon query hold has no original session owner");
            }
            hold.pins().forEach((publication, owner) -> host.revoke(hold.session(), publication, owner));
            holds.remove(authority);
        }
    }

    @Override public ConnectorSplitSource getSplits(ConnectorTransactionHandle transaction, ConnectorSession session,
            ConnectorTableHandle table, DynamicFilter dynamic, Constraint constraint) {
        return getBoundSplits(transaction, session, this, bindRead(session, table), dynamic, constraint,
                SplitPlanningBudget.standard());
    }

    @Override public ConnectorSplitSource getBoundSplits(ConnectorTransactionHandle transaction,
            ConnectorSession session,
            ConnectorMetadata metadata, ConnectorReadSelection binding, DynamicFilter dynamic, Constraint constraint,
            SplitPlanningBudget budget) {
        if (metadata != this) throw new IllegalArgumentException("Paimon split belongs to another catalog");
        if (binding.handle() instanceof Handle handle && isLookupMor(handle.observed())
                && !qualifiedLookupRead(handle.observed())) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "LOOKUP MOR maintenance qualification does not authorize ordinary row reads");
        }
        var authority = session.getQueryAuthority().orElseThrow();
        try (var operation = authority.enterOperation()) {
            validateReadBinding(session, binding);
            if (binding.handle() instanceof PaimonAcceptedManifestReads.Input input) {
                var owner = hold(session, authority, input.boundary().publication());
                return PaimonAcceptedManifestSource.plan(session, host, input, owner, authority, config,
                        compactionProviders, budget);
            }
            if (binding.handle() instanceof HistoryHandle history) {
                return new PaimonSnapshotHistorySplitSource(session, host, history.table(), history.boundary(),
                        authority, publication -> hold(session, authority, publication), budget);
            }
            if (binding.handle() instanceof InitialHandle) {
                return ConnectorSplitSource.fixed(List.of());
            }
            var selected = ((Handle) binding.handle()).observed();
            var publication = selected.publication();
            var owner = hold(session, authority, publication);
            Runnable checkpoint = () -> {
                budget.check(0);
                if (authority.isClosed()) throw new IllegalStateException("Paimon query admission closed");
            };
            var splits = new ArrayList<ConnectorSplit>();
            var checked = inspectServing(session, selected, binding, owner, checkpoint, candidates -> {
                checkpoint.run();
                budget.check(Math.addExact(splits.size(), candidates.size()));
                for (var file : host.requireFiles(session, publication, owner, candidates)) {
                    checkpoint.run();
                    var descriptor = file.submissionSplit();
                    if (org.pangrova.protocol.source.ExactSourceReadContract.isPaimonLogicalRead(descriptor)) {
                        int size = descriptor.getSerializedSize();
                        int granted = budget.encodedMetadata().reserve(size);
                        if (granted != size) {
                            budget.encodedMetadata().refund(granted);
                            throw new IllegalStateException(
                                    "Paimon logical split exceeds the original metadata grant");
                        }
                    }
                    splits.add(new Split(descriptor));
                }
            });
            if (checked.statistics().sourceWorkUnits() != splits.size()) {
                throw new IllegalStateException("Paimon split count differs from the verified SDK plan");
            }
            return ConnectorSplitSource.fixed(splits);
        }
    }

    private ConnectorReadSelection inspectServing(ConnectorSession session, Selected selected,
            ConnectorReadSelection binding, SnapshotPinOwner owner, Runnable checkpoint,
            java.util.function.Consumer<List<PaimonRetainedFileRead.Candidate>> visitor) {
        var publication = selected.publication();
        var accepted = host.acceptedRequest(session, publication, owner);
        if (!publication.equals(accepted.accepted())) {
            throw new IllegalStateException("Paimon receipt differs from the selected publication");
        }
        var members = publication.sdkMembers(
                start -> host.members(session, publication, owner, start, PaimonRetainedFileRead.MAX_BATCH),
                checkpoint);
        try {
            ConnectorReadSelection checked;
            if (selected.pendingAddition().isPresent()) {
                var location = PaimonObjectStoreCatalog.retainedRoute(config, publication.root().scope().tableRoot());
                checked = PaimonRetainedMergeScan.inspectAddition(accepted, members, location,
                        () -> compactionProviders.apply(location.profile()), selected,
                        value -> host.validate(session, value, owner), checkpoint, visitor);
            } else if (isLookupMor(selected)) {
                var location = PaimonObjectStoreCatalog.retainedRoute(config, publication.root().scope().tableRoot());
                checked = PaimonRetainedMergeScan.inspectLookup(accepted, members, location,
                        () -> compactionProviders.apply(location.profile()), selected.declaration(), value -> {
                            host.validate(session, value, owner);
                            if (!host.supportsLookupMorRead(selected)) {
                                throw new SecurityException("Original Paimon LOOKUP READ cohort is unavailable");
                            }
                        }, checkpoint, visitor);
            } else {
                checked = servingFormat(selected).inspectServing(
                        accepted, members, config, selected.declaration(), selected.seed(), compactionProviders,
                        host::supportsOssLogicalRead,
                        value -> host.validate(session, value, owner), checkpoint, visitor);
            }
            if (!binding.sourceIdentity().equals(checked.sourceIdentity())
                    || !binding.schemaIdentity().equals(checked.schemaIdentity()) || members.hasNext()) {
                throw new IllegalStateException("Paimon SDK scan differs from the selected publication");
            }
            return checked;
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot scan the selected Paimon publication", failure);
        } catch (RuntimeException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new IllegalStateException("Cannot scan the selected Paimon publication", failure);
        }
    }

    private record Split(DataSplit toDataSplit) implements CanonicalConnectorSplit {
        @Override public List<String> indexPruningFilePaths() {
            return org.pangrova.protocol.source.ExactSourceReadContract.indexPruningFilePaths(toDataSplit);
        }

        @Override public long estimatedScanBytes() {
            if (org.pangrova.protocol.source.ExactSourceReadContract.isPaimonMow(toDataSplit)) {
                var scan = toDataSplit.getFileDetail().getPhysicalFileScan();
                long additional = scan.hasDeletionVector()
                        ? Math.addExact(scan.getDeletionVector().getByteLength(), 16) : 0L;
                return Math.addExact(toDataSplit.getLength(), additional);
            }
            if (!org.pangrova.protocol.source.ExactSourceReadContract.isPaimonMerge(toDataSplit)) {
                return toDataSplit.getLength();
            }
            return toDataSplit.getFileDetail().getPaimon().getLsmLevelsList().stream()
                    .flatMap(level -> level.getFilesList().stream())
                    .mapToLong(file -> file.getScan().hasDeletionVector()
                            ? Math.addExact(file.getFileSize(),
                                    Math.addExact(file.getScan().getDeletionVector().getByteLength(), 16))
                            : file.getFileSize()).reduce(0, Math::addExact);
        }

        @Override public long estimatedScanRows() {
            if (!org.pangrova.protocol.source.ExactSourceReadContract.isPaimonMerge(toDataSplit)) {
                return toDataSplit.getFileDetail().getPhysicalFileScan().getPhysicalRows();
            }
            return toDataSplit.getFileDetail().getPaimon().getLsmLevelsList().stream()
                    .mapToLong(level -> level.getTotalRecordCount()).reduce(0, Math::addExact);
        }
    }
}
