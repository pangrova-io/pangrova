package org.pangrova.planner.metadata.catalog;

import org.pangrova.connector.api.metadata.ConnectorMetadataScope;
import org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot;
import org.pangrova.table.api.ownership.TableReadAuthority;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.metadata.api.catalog.CatalogReadAccess;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.metadata.api.exception.MetadataResolutionException;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorReadDiscovery;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.parser.api.ast.SystemTableReference;
import org.pangrova.planner.statistics.StatisticsCollector.ConnectorStatisticsProvider;
import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.table.api.statistics.CurrentTableStatistics;
import org.pangrova.table.api.statistics.TableControlStatistics;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Consumer;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/** Query-local owner of immutable read bindings shared by schema and cost-statistic lookup. */
@org.pangrova.common.concurrency.ThreadSafe
public final class PlanningReadBindingResolver implements ConnectorStatisticsProvider {
    private final CatalogReadAccess catalogs;
    private final ConnectorSession authenticatedSession;
    private final CurrentTableStatistics persistedStatistics;
    private final Map<QualifiedTableName, ConnectorReadDiscovery> selectedDiscoveries;
    private final Map<QualifiedTableName, ConnectorReadSelection> exactSelections;
    private final Map<QualifiedTableName, SourceCatalogDeployment> metadataOnlyDeployments;
    private final PlanningRelationDeclarations relations;
    private final Function<QualifiedTableName, Optional<PinnedPublication>> pinnedPublications;

    /** Existing query-owned generation publication; cannot authorize catalog or table access. */
    public record PinnedPublication(long snapshotId, Consumer<ConnectorReadSelection> verifyIdentity) {
        public PinnedPublication {
            if (snapshotId <= 0) throw new IllegalArgumentException("Published output snapshot must be positive");
            java.util.Objects.requireNonNull(verifyIdentity);
        }

        void requireSelection(ConnectorReadSelection read) {
            if (read.snapshotId().orElse(-1L) != snapshotId) {
                throw new IllegalStateException("Read differs from the original pinned generation snapshot");
            }
            verifyIdentity.accept(read);
        }
    }

    private final ConcurrentHashMap<PlanningRelationAuthority, CompletableFuture<AdmittedRead>> bindings =
            new ConcurrentHashMap<>();

    private final Optional<ConnectorReadDiscovery.SelectCheck> externalSelectCheck;

    /** Creates one binding owner for an authenticated compilation, not a cross-query live cache. */
    public PlanningReadBindingResolver(CatalogReadAccess catalogs, ConnectorSession session) {
        this(catalogs, session, null);
    }

    /** Creates a compilation owner with access to versioned ANALYZE results. */
    public PlanningReadBindingResolver(CatalogReadAccess catalogs, ConnectorSession session,
            CurrentTableStatistics persistedStatistics) {
        this(catalogs, session, persistedStatistics, ignored -> Optional.empty());
    }

    /** Supplies the original query pin's output selector before ordinary connector binding. */
    public PlanningReadBindingResolver(CatalogReadAccess catalogs, ConnectorSession session,
            CurrentTableStatistics persistedStatistics,
            Function<QualifiedTableName, Optional<PinnedPublication>> pinnedPublications) {
        this.externalSelectCheck = PlanningSnapshotSelectors.selectCheck(session);
        this.catalogs = java.util.Objects.requireNonNull(catalogs, "catalogs");
        this.pinnedPublications = java.util.Objects.requireNonNull(pinnedPublications, "pinnedPublications");
        this.authenticatedSession = PlanningConnectorSession.bind(session,
                session.getCatalog().orElse(null), session.getSchema().orElse(null));
        this.relations = new PlanningRelationDeclarations(authenticatedSession);
        this.persistedStatistics = persistedStatistics;
        this.selectedDiscoveries = PlanningSnapshotSelectors.discoveries(session);
        this.exactSelections = PlanningSnapshotSelectors.exactSelections(session);
        this.metadataOnlyDeployments = PlanningSnapshotSelectors.metadataOnlyDeployments(session);
    }

    boolean matchesExactSelections(Map<QualifiedTableName, ConnectorReadSelection> selections) {
        return exactSelections.equals(selections);
    }

    /** Resolves once; the winning owner performs actual connector I/O without a cache lock. */
    public Optional<ConnectorReadSelection> resolve(String catalog, String schema, String table) {
        return resolve(new QualifiedTableName(catalog, schema, table), null);
    }

    Optional<ConnectorReadSelection> resolve(QualifiedTableName table, ConnectorReadDiscovery discovery) {
        var authority = relations.canonical(table);
        if (authority.isEmpty()) return Optional.empty();
        var admitted = resolveAdmitted(authority.orElseThrow(), discovery);
        requireCurrentOwnership(authority.orElseThrow().base(), admitted.owner());
        return admitted.binding();
    }

    /** Discovers a named source without opening its schema or collecting its statistics. */
    MetadataResolvedTable discover(QualifiedTableName table) {
        return discover(table, false);
    }

    MetadataResolvedTable discoverExactSpelling(QualifiedTableName table) {
        return discover(table, true);
    }

    List<SchemaTableName> listTableNames(String catalog, String schema) {
        if (!exactSelections.isEmpty()) {
            return exactSelections.keySet().stream().filter(table -> table.catalog().equals(catalog)
                    && table.schema().equals(schema)).map(table -> new SchemaTableName(schema, table.table()))
                    .sorted(java.util.Comparator.comparing(SchemaTableName::table)).toList();
        }
        return withSession(catalog, schema, session -> catalogs.metadataForQuery(catalog, session)
                .listTables(session, Optional.of(schema)));
    }

    List<String> listSchemaNames(String catalog) {
        if (!exactSelections.isEmpty()) {
            return exactSelections.keySet().stream().filter(table -> table.catalog().equals(catalog))
                    .map(QualifiedTableName::schema).distinct().sorted().toList();
        }
        return withSession(catalog, null, session -> catalogs.metadataForQuery(catalog, session)
                .listSchemaNames(session));
    }

    boolean hasExactSchemaName(String catalog, String schema) {
        if (!exactSelections.isEmpty()) return listSchemaNames(catalog).contains(schema);
        return withSession(catalog, null, session -> catalogs.metadataForQuery(catalog, session)
                .hasExactSchemaName(session, schema));
    }

    QualifiedTableName qualifyMetadataRelation(SystemTableReference reference, List<String> defaultSchemaPath) {
        return relations.qualify(reference, defaultSchemaPath);
    }

    /** Receives source provenance directly from typed AST conversion in the resolved namespace. */
    void declareMetadataRelation(SystemTableReference reference, QualifiedTableName base) {
        if (!exactSelections.isEmpty()) {
            throw new IllegalArgumentException("Selected physical source compilation excludes metadata relations");
        }
        relations.declare(reference, base);
    }

    Optional<PlanningRelationAuthority> requestedMetadataRelation(QualifiedTableName display, boolean ignoreCase) {
        return relations.requested(display, ignoreCase);
    }

    MetadataResolvedTable discoverMetadata(QualifiedTableName base, PlanningRelationAuthority requested) {
        return discover(relations.canonicalize(base, requested), false);
    }

    private MetadataResolvedTable discover(QualifiedTableName table, boolean requireExactSpelling) {
        return relations.canonical(table).map(key -> discover(key, requireExactSpelling)).orElse(null);
    }

    private MetadataResolvedTable discover(PlanningRelationAuthority authority, boolean requireExactSpelling) {
        var table = authority.display();
        if (!allows(authority)) return null;
        if (!exactSelections.isEmpty()) {
            return MetadataResolvedTable.fromReadBinding(this, authority, null);
        }
        if (!requireExactSpelling) {
            var admitted = bindings.get(authority);
            if (admitted != null) return discoveredFromBinding(authority, admitted);
        }
        return withSession(authority.base(), session -> {
            // Registered external tables are absent from the serving connector's ordinary catalog.
            // Check the protected registration before asking that catalog for exact spelling.
            if (authority.relation().metadataKind().isEmpty() && externalSelectCheck.isPresent()) {
                var registration = catalogs.externalRegistrationDeclaration(
                        authority.base(), session, externalSelectCheck.orElseThrow());
                if (registration.isPresent()) {
                    var bound = resolveAdmitted(authority, null, Optional.empty(), registration);
                    if (!bound.binding().equals(registration)) {
                        throw new SecurityException("External registration selection changed");
                    }
                    return MetadataResolvedTable.fromReadBinding(this, authority, null);
                }
                var frozen = catalogs.externalIcebergHint(authority.base(), session, externalSelectCheck.orElseThrow());
                if (frozen.isPresent()) {
                    var admitted = resolveAdmitted(authority, null, frozen);
                    requireFrozenExternalSelection(admitted.binding().orElseThrow(), frozen.orElseThrow());
                    return MetadataResolvedTable.fromReadBinding(this, authority, null);
                }
            }
            var metadata = catalogs.metadataForQuery(table.catalog(), session);
            if (requireExactSpelling) {
                if (!metadata.supportsExactTableNameLookup()) return null;
                var admitted = bindings.get(authority);
                if (admitted != null) return discoveredFromBinding(authority, admitted);
            }
            // The physical owner gates format-level discovery for metadata relations as well.
            if (authority.relation().metadataKind().isPresent() && catalogs.tableControl().enabled()) {
                catalogs.tableControl().findForRead(authority.base(), "SQL metadata discovery");
            }
            var discovery = discoverSource(authority, session, metadata);
            if (discovery == null) return null;
            var definition = session.getQueryAuthority().filter(ConnectorMetadataScope.class::isInstance)
                    .map(ConnectorMetadataScope.class::cast).filter(scope -> !scope.isClosed())
                    .flatMap(scope -> scope.originalInputDefinition().filter(original ->
                            original.executionId().equals(scope.queryId()) && original.table().equals(table)
                                    && original.tenant().equals(session.getProperties().get("tenant_id"))));
            if (definition.isEmpty() || authority.relation().metadataKind().isPresent()) {
                return MetadataResolvedTable.fromReadBinding(this, authority, discovery);
            }
            var control = tableAuthority(table);
            if (control.enabled()) {
                control.findForRead(table, "Admitted write definition").ifPresent(owner ->
                        control.requireReadIdentity(owner, metadata.getTableIdentity(session, discovery.handle()),
                                "Admitted write definition"));
            }
            var target = metadata.getTableReadMetadata(session, discovery.handle()).requireExactDeclaration();
            if (!target.table().equals(new SchemaTableName(table.schema(), table.table()))) {
                throw new IllegalStateException("Admitted write declaration belongs to another table");
            }
            return MetadataResolvedTable.fromDiscovery(this, authority, discovery, target);
        });
    }

    private boolean allows(PlanningRelationAuthority authority) {
        return exactSelections.isEmpty() || (authority.relation().metadataKind().isEmpty()
                && exactSelections.containsKey(authority.base()));
    }

    private ConnectorReadDiscovery discoverSource(
            PlanningRelationAuthority authority, ConnectorSession session, ConnectorMetadata metadata) {
        var table = authority.display();
        if (authority.relation().metadataKind().isPresent()) {
            return metadata.discoverRelation(session, table.schema(), authority.relation());
        }
        var selected = selectedDiscoveries.get(table);
        if (selected == null) {
            return metadata.discoverRelation(session, table.schema(), authority.relation());
        }
        if (selected.metadata() != metadata) {
            throw new IllegalStateException("Selected source belongs to another catalog deployment: " + table);
        }
        return selected;
    }

    private MetadataResolvedTable discoveredFromBinding(PlanningRelationAuthority authority,
            CompletableFuture<AdmittedRead> admitted) {
        return await(admitted).binding().isPresent()
                ? MetadataResolvedTable.fromReadBinding(this, authority, null) : null;
    }

    /** Supplies the immutable declaration and cardinality for this compilation. */
    ConnectorReadSelection selectedRead(QualifiedTableName table, ConnectorReadDiscovery discovery) {
        var authority = relations.canonical(table).orElseThrow(() ->
                new IllegalStateException("Selected relation has no typed authority"));
        var admitted = resolveAdmitted(authority, discovery);
        if (!exactSelections.isEmpty()) requireCurrentOwnership(authority.base(), admitted.owner());
        return admitted.binding().orElseThrow(() -> new IllegalStateException("Selected table disappeared"));
    }

    /** Memoizes optimizer estimates for this compilation, including absent statistics. */
    @Override
    public TableStatistics statistics(QualifiedTableName table) {
        var authority = relations.canonical(table);
        if (authority.isEmpty()) return TableStatistics.UNKNOWN;
        var admitted = resolveAdmitted(authority.orElseThrow(), null);
        var memo = admitted.statistics();
        var existing = memo.get();
        if (existing != null) return await(existing);
        var proposed = new CompletableFuture<TableStatistics>();
        existing = memo.compareAndExchange(null, proposed);
        if (existing != null) return await(existing);
        try {
            // These estimates describe the previously admitted immutable source. Schema
            // reuse and split enumeration enforce their own live ownership checks.
            proposed.complete(loadStatistics(admitted));
        } catch (RuntimeException | Error failure) {
            proposed.completeExceptionally(failure);
            throw failure;
        }
        return proposed.join();
    }

    /** Claims the exact sources requested together by a cost estimate. */
    @Override
    public void prepareStatistics(Set<QualifiedTableName> tables) {
        if (persistedStatistics == null) return;
        var pending = new ArrayList<PendingEstimate>();
        try {
            for (var table : tables) {
                var authority = relations.canonical(table);
                if (authority.isEmpty()) continue;
                var admitted = resolveAdmitted(authority.orElseThrow(), null);
                var owner = statisticsOwner(admitted);
                if (owner == null || admitted.statistics().get() != null) continue;
                var future = new CompletableFuture<TableStatistics>();
                if (admitted.statistics().compareAndSet(null, future)) {
                    pending.add(new PendingEstimate(admitted, owner, future));
                }
            }
            if (pending.isEmpty()) return;
            var owners = pending.stream().map(PendingEstimate::owner)
                    .collect(java.util.stream.Collectors.toUnmodifiableSet());
            var estimates = persistedStatistics.freshBatch(owners);
            for (var request : pending) {
                var estimate = estimates.get(request.owner());
                request.future().complete(selectedEstimate(request.admitted(), request.owner(), estimate));
            }
        } catch (RuntimeException | Error failure) {
            pending.forEach(request -> request.future().completeExceptionally(failure));
            throw failure;
        }
    }

    private record PendingEstimate(AdmittedRead admitted, TableControlRecord owner,
            CompletableFuture<TableStatistics> future) { }

    private TableStatistics loadStatistics(AdmittedRead admitted) {
        var owner = statisticsOwner(admitted);
        var estimate = persistedStatistics == null || owner == null ? null
                : persistedStatistics.freshBatch(Set.of(owner)).get(owner);
        return selectedEstimate(admitted, owner, estimate);
    }

    private static TableStatistics selectedEstimate(AdmittedRead admitted, TableControlRecord owner,
            TableControlStatistics estimate) {
        if (estimate != null && estimate.tableId().equals(owner.tableId())
                && estimate.matchesVersion(owner.versionToken())) {
            return estimate.statistics();
        }
        return admitted.binding().map(ConnectorReadSelection::statistics).orElse(TableStatistics.UNKNOWN);
    }

    private static TableControlRecord statisticsOwner(AdmittedRead admitted) {
        if (admitted.metadataRelation()) return null;
        var owner = admitted.owner().orElse(null);
        var version = admitted.binding().flatMap(ConnectorReadSelection::statisticsVersion).orElse(null);
        return owner != null && owner.state() == TableControlState.ACTIVE && version != null
                && version.format().equals(owner.format())
                && version.token().equals(owner.versionToken()) ? owner : null;
    }

    private AdmittedRead resolveAdmitted(PlanningRelationAuthority authority, ConnectorReadDiscovery discovery) {
        return resolveAdmitted(authority, discovery, Optional.empty());
    }

    private AdmittedRead resolveAdmitted(PlanningRelationAuthority authority, ConnectorReadDiscovery discovery,
            Optional<ExternalIcebergReadSnapshot> frozen) {
        return resolveAdmitted(authority, discovery, frozen, Optional.empty());
    }

    private AdmittedRead resolveAdmitted(PlanningRelationAuthority authority, ConnectorReadDiscovery discovery,
            Optional<ExternalIcebergReadSnapshot> frozen, Optional<ConnectorReadSelection> registration) {
        var key = authority.display();
        if (!allows(authority)) {
            throw new IllegalArgumentException("Source is outside the exact selected vector: " + key);
        }
        var cached = bindings.get(authority);
        if (cached != null) return requirePinnedPublication(authority, await(cached));
        var proposed = new CompletableFuture<AdmittedRead>();
        var existing = bindings.putIfAbsent(authority, proposed);
        if (existing != null) return requirePinnedPublication(authority, await(existing));
        try {
            proposed.complete(withSession(authority.base(), session ->
                    loadAdmitted(authority, session, discovery, frozen, registration)));
        } catch (RuntimeException e) {
            proposed.completeExceptionally(
                    new MetadataResolutionException(key.catalog(), key.schema(), key.table(), e));
        } catch (Error e) {
            proposed.completeExceptionally(e);
            throw e;
        }
        return requirePinnedPublication(authority, await(proposed));
    }

    private AdmittedRead requirePinnedPublication(PlanningRelationAuthority authority, AdmittedRead admitted) {
        if (authority.relation().metadataKind().isEmpty()) {
            pinnedPublications.apply(authority.base()).ifPresent(output ->
                    output.requireSelection(admitted.binding().orElseThrow()));
        }
        return admitted;
    }

    private static <T> T await(CompletableFuture<T> selected) {
        try {
            return selected.join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof RuntimeException cause) throw cause;
            if (e.getCause() instanceof Error cause) throw cause;
            throw e;
        }
    }

    /** Uses the same authenticated table scope as the planner's snapshot selection. */
    public Optional<org.pangrova.connector.api.index.SnapshotAwareMetadata> snapshotAwareMetadata(
            QualifiedTableName table) {
        return withSession(table, session -> catalogs.metadataForQuery(table.catalog(), session)
                .getScopedIndexSupport(session)
                .flatMap(support -> support.getSnapshotAwareMetadata(table.schema(), table.table())));
    }

    private <T> T withSession(QualifiedTableName key, Function<ConnectorSession, T> action) {
        return withSession(key.catalog(), key.schema(), action);
    }

    private <T> T withSession(String catalog, String schema, Function<ConnectorSession, T> action) {
        var session = PlanningConnectorSession.bind(authenticatedSession, catalog, schema);
        if (session.getQueryAuthority().isPresent()) {
            try (var operation = session.getQueryAuthority().orElseThrow().enterOperation()) {
                return action.apply(session);
            }
        }
        return action.apply(session);
    }

    static void requireFrozenExternalSelection(ConnectorReadSelection binding, ExternalIcebergReadSnapshot original) {
        if (binding.snapshotId().orElse(0) != original.snapshot()
                || !ExternalIcebergReadSnapshot.hasRegistration(binding, original.registrationSha256())
                || binding.physicalOwner().isPresent() || binding.statisticsVersion().isPresent()) {
            throw new IllegalStateException("External Iceberg declaration differs from the frozen V161 source");
        }
    }

    private AdmittedRead loadAdmitted(PlanningRelationAuthority authority,
            ConnectorSession session, ConnectorReadDiscovery discovery, Optional<ExternalIcebergReadSnapshot> hint,
            Optional<ConnectorReadSelection> registrationHint) {
        var key = authority.display();
        var metadataRelation = authority.relation().metadataKind().isPresent();
        var check = externalSelectCheck;
        if (!metadataRelation && check.isPresent()) {
            var acl = check.orElseThrow();
            var registration = registrationHint.or(() ->
                    catalogs.externalRegistrationDeclaration(authority.base(), session, acl));
            if (registration.isPresent()) {
                var binding = registration.orElseThrow();
                var override = PlanningSnapshotSelectors.snapshot(session, key.catalog(), key.schema(), key.table());
                if (!exactSelections.isEmpty() || pinnedPublications.apply(key).isPresent()
                        || PlanningSnapshotSelectors.range(session, key.catalog(), key.schema(), key.table())
                                .isPresent()
                        || (override.isPresent() && !override.equals(binding.snapshotId()))
                        || !org.pangrova.connector.api.metadata.ExternalRegistrationReadDiscovery
                                .isExternalRead(binding)
                        || binding.physicalOwner().isPresent() || binding.snapshotId().isEmpty()) {
                    throw new IllegalArgumentException("External SELECT differs from its V161 registration");
                }
                acl.require(session, authority.base());
                requireCurrentOwnership(authority.base(), Optional.empty());
                return new AdmittedRead(registration, Optional.empty(), false);
            }
            var frozen = hint.or(() -> catalogs.externalIcebergHint(authority.base(), session, acl));
            if (frozen.isPresent()) {
                var original = frozen.orElseThrow();
                var override = PlanningSnapshotSelectors.snapshot(session, key.catalog(), key.schema(), key.table());
                if (!exactSelections.isEmpty() || pinnedPublications.apply(key).isPresent()
                        || PlanningSnapshotSelectors.range(session, key.catalog(), key.schema(), key.table())
                                .isPresent()
                        || (override.isPresent() && override.getAsLong() != original.snapshot())) {
                    throw new IllegalArgumentException("External Iceberg SELECT differs from the frozen V161 source");
                }
                acl.require(session, authority.base());
                requireCurrentOwnership(authority.base(), Optional.empty());
                var binding = catalogs.bindExternalIcebergDeclaration(authority.base(), session, acl, original);
                requireFrozenExternalSelection(binding, original);
                return new AdmittedRead(Optional.of(binding), Optional.empty(), false);
            }
        }
        var control = tableAuthority(authority.base());
        var controlled = control.enabled() ? control.findForRead(authority.base(), "SQL read binding")
                : Optional.<TableControlRecord>empty();
        if (!exactSelections.isEmpty()) {
            var selection = exactSelections.get(key);
            controlled.ifPresent(owner -> control.requireRetainedReadIdentity(owner,
                    PlanningSnapshotSelectors.requireExactTableIdentity(selection), "Exact selected SQL read"));
            return new AdmittedRead(Optional.of(selection), controlled, false);
        }
        var metadata = catalogs.metadataForQuery(key.catalog(), session);
        var discovered = discovery != null && discovery.metadata() == metadata ? discovery
                : discoverSource(authority, session, metadata);
        if (discovered == null) return new AdmittedRead(Optional.empty(), controlled, metadataRelation);
        var handle = discovered.handle();
        var liveHandle = handle;
        var snapshot = PlanningSnapshotSelectors.snapshot(session, key.catalog(), key.schema(), key.table());
        var range = PlanningSnapshotSelectors.range(session, key.catalog(), key.schema(), key.table());
        var output = metadataRelation ? Optional.<PinnedPublication>empty() : pinnedPublications.apply(key);
        if (output.isPresent()) {
            long original = output.orElseThrow().snapshotId();
            if (snapshot.isPresent() && snapshot.getAsLong() != original) {
                throw new IllegalStateException("Explicit source differs from the originally pinned output");
            }
            snapshot = OptionalLong.of(original);
        }
        if (snapshot.isPresent() && range.isPresent()) {
            throw new IllegalStateException("A source cannot bind both an exact snapshot and an incremental range");
        }
        if (snapshot.isPresent()) handle = handle.withTimeTravelSnapshot(Long.toString(snapshot.getAsLong()));
        if (range.isPresent()) handle = handle.withIncrementalRange(range.orElseThrow());
        ConnectorReadSelection binding;
        if (discovered.externalBinder().isPresent()) {
            if (metadataRelation || range.isPresent() || controlled.isEmpty()) {
                throw new IllegalStateException("External SQL read lacks its exact original table owner");
            }
            var record = controlled.orElseThrow();
            var original = externalSelectCheck.orElseThrow(() ->
                    new IllegalStateException("External SQL read requires authenticated SELECT before object access"));
            var base = authority.base();
            original.require(session, base);
            binding = discovered.externalBinder().orElseThrow().bind(session, handle, (caller, table) -> {
                if (!base.equals(table)) {
                    throw new SecurityException("External SELECT is confined to its original table");
                }
                original.require(caller, base);
            }, identity -> control.requireReadIdentity(record, identity, "External SQL read binding"));
            control.requireReadIdentity(record,
                    binding.schemaIdentity().map(ConnectorReadSchemaIdentity::tableIdentity),
                    "External SQL read binding");
        } else if (controlled.isPresent()) {
            var record = controlled.orElseThrow();
            binding = discovered.binder().bind(session, handle,
                    identity -> control.requireReadIdentity(record, identity, "SQL read binding"));
            control.requireReadIdentity(record, binding.schemaIdentity().map(ConnectorReadSchemaIdentity::tableIdentity)
                    .or(() -> metadata.getTableIdentity(session, liveHandle)), "SQL read binding");
        } else {
            binding = discovered.binder().bind(session, handle, null);
        }
        if (snapshot.isPresent() && (binding.snapshotId().isEmpty()
                || binding.snapshotId().getAsLong() != snapshot.getAsLong())) {
            throw new IllegalStateException("Connector did not bind the explicit source snapshot");
        }
        if (range.isPresent()) {
            if (!range.equals(binding.handle().incrementalRange())
                    || binding.snapshotId().isEmpty()
                    || binding.snapshotId().getAsLong() != range.orElseThrow().toInclusive()) {
                throw new IllegalStateException(
                        "Connector did not bind the requested incremental range and upper endpoint");
            }
            if (!"true".equals(session.getProperties().get(ConnectorSession.INTERNAL_MATERIALIZATION_EXECUTION))
                    && binding.declaration().metadata().columns().stream().anyMatch("_change_type"::equalsIgnoreCase)) {
                throw new IllegalArgumentException("CHANGES requires a table without a reserved _change_type column");
            }
        }
        if (snapshot.isPresent() || range.isPresent()) binding.declaration().requireExactDeclaration();
        if (!binding.declaration().metadata().table().equals(new SchemaTableName(key.schema(), key.table()))) {
            throw new IllegalStateException("Connector read binding resolved another table");
        }
        return new AdmittedRead(Optional.of(binding), controlled, metadataRelation);
    }

    private TableReadAuthority tableAuthority(QualifiedTableName table) {
        var deployment = metadataOnlyDeployments.get(table);
        if (deployment == null) {
            return catalogs.tableControl();
        }
        return catalogs.retainedMetadataTableControl(table, deployment,
                authenticatedSession.getProperties().get("tenant_id"));
    }

    private void requireCurrentOwnership(QualifiedTableName key, Optional<TableControlRecord> expected) {
        var control = tableAuthority(key);
        if (expected.isPresent()) {
            control.requireReadOwner(expected.orElseThrow(), "Cached SQL read binding");
        } else if (control.enabled() && control.find(key.catalog(), key.schema(), key.table()).isPresent()) {
            throw new org.pangrova.security.api.exception.AccessDeniedException(
                    "SQL table ownership changed during read binding; resolve the table again");
        }
    }

    private record AdmittedRead(Optional<ConnectorReadSelection> binding, Optional<TableControlRecord> owner,
            boolean metadataRelation, AtomicReference<CompletableFuture<TableStatistics>> statistics) {
        private AdmittedRead(Optional<ConnectorReadSelection> binding, Optional<TableControlRecord> owner,
                boolean metadataRelation) {
            this(binding, owner, metadataRelation, new AtomicReference<>());
        }
    }
}
