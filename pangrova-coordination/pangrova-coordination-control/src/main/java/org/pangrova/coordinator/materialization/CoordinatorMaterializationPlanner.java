package org.pangrova.coordinator.materialization;

import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.governance.api.enums.ColumnDerivationKind;
import org.pangrova.materialization.api.enums.PartitionAlignmentShape;
import org.pangrova.common.crypto.Sha256Digests;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.IntStream;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.materialization.api.domain.DefinitionFingerprint;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.materialization.api.domain.ColumnDefinition;
import org.pangrova.materialization.api.domain.Dependency;
import org.pangrova.materialization.api.enums.DependencyKind;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.OutputSchema;
import org.pangrova.materialization.api.domain.PartitionAlignment;
import org.pangrova.materialization.api.domain.PolicySnapshot;
import org.pangrova.materialization.api.domain.QualifiedName;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.domain.TenantId;
import org.pangrova.materialization.api.port.DefinitionPlanner;
import org.pangrova.persistence.materialization.api.publication.MaterializationCatalog;
import org.pangrova.materialization.api.port.PlannedDefinition;
import org.pangrova.materialization.api.port.PlanningRequest;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.planner.analysis.PlannedQuery;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.api.lineage.ColumnDerivation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.MaterializationCapabilities;
import org.pangrova.connector.api.exception.MaterializationSourceException;
import org.pangrova.connector.api.materialization.SourceProvider;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.identity.UserIdentity;

/**
 * Production definition planner for the materialization kernel.
 *
 * <p>The adapter compiles the definition with the real Calcite planner, pins
 * every versioned source snapshot, derives the output schema from the planned
 * row type, and resolves durable upstream materializations into dependency
 * edges. A source without a pinned snapshot is rejected: the kernel has no
 * unpinned production path.</p>
 */
public final class CoordinatorMaterializationPlanner implements DefinitionPlanner {

    private static final long VECTOR_VERSION = 1;

    private final SqlCompiler compiler;
    private final QuerySession session;
    private final CatalogRegistry catalogs;
    private final MaterializationCatalog materializations;
    private final TenantId tenant;
    private final AccessControl accessControl;

    /**
     * Creates the definition planner for one kernel session.
     *
     * @param compiler session compiler snapshot
     * @param session authenticated session
     * @param catalogs connector catalog registry
     * @param materializations published-materialization catalog
     * @param tenant authenticated tenant
     * @param accessControl current access-control policy source
     */
    public CoordinatorMaterializationPlanner(SqlCompiler compiler, QuerySession session,
            CatalogRegistry catalogs, MaterializationCatalog materializations, TenantId tenant,
            AccessControl accessControl) {
        this.compiler = java.util.Objects.requireNonNull(compiler, "compiler");
        this.session = java.util.Objects.requireNonNull(session, "session");
        this.catalogs = java.util.Objects.requireNonNull(catalogs, "catalogs");
        this.materializations = java.util.Objects.requireNonNull(materializations, "materializations");
        this.tenant = java.util.Objects.requireNonNull(tenant, "tenant");
        this.accessControl = java.util.Objects.requireNonNull(accessControl, "accessControl");
    }

    @Override
    public String canonicalDefinitionSql(String sql) {
        return new org.pangrova.parser.format.AstPrinter().print(compiler.parseToAst(sql));
    }

    @Override
    public PlannedDefinition plan(PlanningRequest request) {
        ConnectorSession connectorSession = SessionContextConverter.toConnectorSession(
                withDefinitionProperties(session, request.sessionProperties()));
        PlannedQuery planned = compiler.forSession(connectorSession)
                .compileDefinitionQuery(request.definitionSql());
        OutputSchema schema = outputSchema(planned);
        PartitionAlignment alignment = partitionAlignment(planned);
        Map<SourceRef, SourceSnapshotRef> snapshots = new LinkedHashMap<>();
        pinSources(planned, request, snapshots, alignment);
        String planDigest = planned.effectivePlanDigest();
        PolicySnapshot policies = new PolicySnapshot(
                policyFingerprints(snapshots.keySet(), request, planned));
        return new PlannedDefinition(
                new DefinitionFingerprint(canonicalDefinitionSql(request.definitionSql()), planDigest),
                schema,
                new SourceVector(snapshots, VECTOR_VERSION),
                dependencies(planned, request),
                policies,
                refreshKinds(request, planned, snapshots, alignment),
                alignment);
    }

    /**
     * Observes one current complete source under the original definition's authenticated context.
     * This is metadata observation only, not a new execution or a substitute for an exact pin.
     */
    @Override
    public Optional<SourceVector> observeExactCurrent(DefinitionRevision definition,
            org.pangrova.materialization.api.enums.MaterializationKind kind, SourceVector published) {
        var actor = session.userIdentity();
        if (actor == null || !actor.principal().equals(definition.definer().name())
                || !actor.groups().equals(definition.definerGroups())
                || !session.sessionProperties().equals(definition.sessionProperties())
                || !definition.object().tenant().equals(tenant) || session.internalMaterializationExecution()
                || !session.sourceSnapshots().isEmpty() || !session.sourceIncrementalRanges().isEmpty()
                || session.snapshotReadFence().isPresent() || !definition.dependencies().isEmpty()
                || published.canonicalVersion() != VECTOR_VERSION || published.snapshots().size() != 1
                || !definition.sources().equals(published.snapshots().keySet())) {
            return Optional.empty();
        }
        SourceRef source = definition.sources().iterator().next();
        SourceSnapshotRef previous = published.snapshotOf(source).orElseThrow();
        try {
            return observeCurrentSource(definition, kind, source, previous, actor);
        } catch (MaterializationSourceException | PangrovaException | IllegalStateException unavailable) {
            return Optional.empty();
        }
    }

    private Optional<SourceVector> observeCurrentSource(DefinitionRevision definition,
            org.pangrova.materialization.api.enums.MaterializationKind kind, SourceRef source,
            SourceSnapshotRef previous, UserIdentity actor) {
        accessControl.checkCanSelectFromTable(actor, source.catalog(), source.schema(), source.table());
        accessControl.checkCanReadTableMetadata(actor, source.catalog(), source.schema(), source.table());
        var deployment = RetainedCatalogDeployment.open(catalogs, source.catalog(), tenant.value());
        var provider = provider(source, source.connectorId());
        if (!provider.recognizesExactReadToken(previous)) {
            return Optional.empty();
        }
        var connectorSession = SessionContextConverter.toConnectorSession(session);
        var planned = compiler.forSession(connectorSession).compileDefinitionQuery(definition.sql());
        var selected = exactCurrentSelection(definition, source, planned);
        if (selected.isEmpty()) {
            return Optional.empty();
        }
        var read = selected.orElseThrow();
        var request = new PlanningRequest(definition.object(), kind, RefreshMode.FULL, definition.sql(),
                definition.definer(), definition.definerGroups(), definition.revision(),
                definition.sessionProperties());
        String policy = policyFingerprint(source, request, planned);
        if (!policy.equals(previous.policyFingerprint())
                || !policy.equals(definition.policySnapshot().fingerprints().get(source))) {
            return Optional.empty();
        }
        var prior = provider.describe(source, tenant.value(), previous.snapshotToken(), policy);
        var current = provider.describeExactSelected(source, tenant.value(), read, policy);
        if (!prior.snapshotToken().equals(previous.snapshotToken()) || !prior.hasSameShape(previous)
                || !current.hasSameShape(previous) || !provider.recognizesExactReadToken(current)) {
            return Optional.empty();
        }
        var metadata = catalogs.metadataForQuery(source.catalog(), connectorSession);
        if (!read.statisticsVersion().equals(metadata.observeVersion(connectorSession, read.handle()))
                || !policy.equals(policyFingerprint(source, request, planned))) {
            return Optional.empty();
        }
        accessControl.checkCanReadTableMetadata(actor, source.catalog(), source.schema(), source.table());
        deployment.verifyCurrent();
        return Optional.of(new SourceVector(Map.of(source, current), VECTOR_VERSION));
    }

    private Optional<org.pangrova.connector.api.metadata.table.ConnectorReadSelection> exactCurrentSelection(
            DefinitionRevision definition, SourceRef source, PlannedQuery planned) {
        if (!planned.isResultCacheSafe() || !outputSchema(planned).equals(definition.outputSchema())
                || !planned.effectivePlanDigest().equals(definition.binding().planFingerprint())
                || planned.splitSources().size() != 1) {
            return Optional.empty();
        }
        var descriptor = planned.splitSources().get(0);
        if (!source.catalog().equals(descriptor.catalogName()) || !source.schema().equals(descriptor.schemaName())
                || !source.table().equals(descriptor.tableName())) {
            return Optional.empty();
        }
        // Statistics version is present only for a complete unqualified current table selection.
        return descriptor.readBinding().filter(read -> read.state() == ReadSnapshotState.SNAPSHOT
                && read.statisticsVersion().isPresent() && read.schemaIdentity().isPresent());
    }

    /**
     * Maps the directly derived output columns that a partition rewrite can
     * filter on. The connector reports partition columns by source name, so
     * only a direct projection of that source column can carry the predicate
     * into the definition result.
     */
    static PartitionAlignment partitionAlignment(PlannedQuery planned) {
        PartitionAlignmentShape shape = planned.isAppendOnlyScanCompatible()
                ? PartitionAlignmentShape.SCAN
                : planned.isPartitionLocalAggregate()
                        ? PartitionAlignmentShape.AGGREGATE
                        : PartitionAlignmentShape.UNSUPPORTED;
        if (shape == PartitionAlignmentShape.UNSUPPORTED) {
            return PartitionAlignment.NONE;
        }
        boolean groupingKey = shape == PartitionAlignmentShape.AGGREGATE;
        Map<String, PartitionAlignment.Column> columns = new LinkedHashMap<>();
        for (ColumnDerivation derivation : planned.columnLineage()) {
            if (derivation.expression() != ColumnDerivationKind.DIRECT
                    || derivation.sourceColumns().size() != 1) {
                continue;
            }
            String sourceColumn = derivation.sourceColumns().get(0).column();
            columns.putIfAbsent(sourceColumn.toLowerCase(Locale.ROOT),
                    new PartitionAlignment.Column(
                            sourceColumn, derivation.outputColumn(), groupingKey));
        }
        return new PartitionAlignment(shape, List.copyOf(columns.values()));
    }

    /**
     * Returns the refresh kinds this exact plan and its connectors can serve.
     *
     * <p>Append-only refresh requires a single-table projection/filter plan.
     * Partition replacement additionally accepts a single-table grouping
     * aggregate. Both require a connector that can pin snapshots, enumerate
     * the interval, and prove the corresponding change set. Every other shape
     * is full-only; there is no heuristic downgrade at refresh time.</p>
     */
    private Set<RefreshKind> refreshKinds(PlanningRequest request, PlannedQuery planned,
            Map<SourceRef, SourceSnapshotRef> snapshots, PartitionAlignment alignment) {
        if (snapshots.entrySet().stream().anyMatch(member ->
                provider(member.getKey(), member.getKey().connectorId()).recognizesExactReadToken(member.getValue()))) {
            if (request.publishedInterval().isPresent()) {
                var kind = request.publishedInterval().orElseThrow().kind();
                if (supportedRefreshKinds(planned, snapshots.keySet(), alignment).contains(kind)) {
                    return Set.of(RefreshKind.FULL, kind);
                }
                return Set.of(RefreshKind.FULL);
            }
            if (request.refreshMode() == RefreshMode.INCREMENTAL) {
                var qualified = supportedRefreshKinds(planned, snapshots.keySet(), alignment);
                var keyed = new LinkedHashSet<RefreshKind>();
                for (var kind : List.of(RefreshKind.INCREMENTAL_AFFECTED_KEY, RefreshKind.INCREMENTAL_CDC)) {
                    if (qualified.contains(kind)) {
                        keyed.add(kind);
                    }
                }
                if (!keyed.isEmpty()) {
                    keyed.add(RefreshKind.FULL);
                    return Set.copyOf(keyed);
                }
            }
            return Set.of(RefreshKind.FULL);
        }
        var kinds = new LinkedHashSet<>(supportedRefreshKinds(planned, snapshots.keySet(), alignment));
        kinds.remove(RefreshKind.INCREMENTAL_AFFECTED_KEY);
        kinds.remove(RefreshKind.INCREMENTAL_CDC);
        return Set.copyOf(kinds);
    }

    private Set<RefreshKind> supportedRefreshKinds(PlannedQuery planned, Set<SourceRef> sources,
            PartitionAlignment alignment) {
        Set<RefreshKind> kinds = new LinkedHashSet<>();
        kinds.add(RefreshKind.FULL);
        // An upstream materialization is read through its current physical
        // table, and every publication replaces that table. A change proof can
        // therefore never span the base generation and the newly pinned table,
        // so a dependent definition is full-only even when the connector could
        // prove append-only intervals on a stable source.
        boolean generatedSource = sources.stream()
                .anyMatch(source -> InternalNamespace.SCHEMA_NAME.equals(source.schema()));
        if (sources.size() != 1 || generatedSource
                || !planned.isResultCacheSafe()) {
            return Set.copyOf(kinds);
        }
        SourceRef source = sources.iterator().next();
        Optional<SourceProvider> provider =
                catalogs.getCatalog(source.catalog()).getMaterializationSourceProvider();
        if (provider.isEmpty() || !provider.get().connectorId().equals(source.connectorId())) {
            return Set.copyOf(kinds);
        }
        MaterializationCapabilities capabilities = provider.get().capabilities(source);
        capabilities.requireCompatibleVersion();
        if (capabilities.supports(ChangeSetMode.APPEND_ONLY)
                && planned.isAppendOnlyScanCompatible()) {
            kinds.add(RefreshKind.INCREMENTAL_APPEND_ONLY);
        }
        if (capabilities.supports(ChangeSetMode.PARTITION_REPLACE)
                && partitionReplaceAligned(alignment, provider.get().partitionColumns(source))) {
            kinds.add(RefreshKind.INCREMENTAL_PARTITION_REPLACE);
        }
        if (alignment.shape() == PartitionAlignmentShape.AGGREGATE
                && alignment.columns().stream().anyMatch(PartitionAlignment.Column::groupingKey)) {
            if (capabilities.supports(ChangeSetMode.AFFECTED_KEY)) {
                kinds.add(RefreshKind.INCREMENTAL_AFFECTED_KEY);
            }
            if (capabilities.supports(ChangeSetMode.CDC)) {
                kinds.add(RefreshKind.INCREMENTAL_CDC);
            }
        }
        return Set.copyOf(kinds);
    }

    private static boolean partitionReplaceAligned(
            PartitionAlignment alignment, List<String> partitionColumns) {
        if (alignment.shape() == PartitionAlignmentShape.UNSUPPORTED
                || partitionColumns.isEmpty()) {
            return false;
        }
        for (String column : partitionColumns) {
            Optional<PartitionAlignment.Column> mapped = alignment.columnFor(column);
            if (mapped.isEmpty()) {
                return false;
            }
            if (alignment.shape() == PartitionAlignmentShape.AGGREGATE
                    && !mapped.get().groupingKey()) {
                return false;
            }
        }
        return true;
    }

    /** Resolves SQL defaults consistently while preserving the original typed query and read authorities. */
    static QuerySession withDefinitionProperties(QuerySession session, Map<String, String> definitionProperties) {
        Map<String, String> properties = new java.util.HashMap<>(session.sessionProperties());
        properties.putAll(definitionProperties);
        return session.withSessionProperties(properties);
    }

    private OutputSchema outputSchema(PlannedQuery planned) {
        List<String> names = planned.queryOutputColumns();
        List<String> types = planned.queryOutputColumnTypeNames();
        if (names.isEmpty() || names.size() != types.size()) {
            throw MaterializationException.invalidDefinition(
                    "definition output schema must expose matching names and types");
        }
        return new OutputSchema(IntStream.range(0, names.size())
                .mapToObj(index -> new ColumnDefinition(names.get(index), types.get(index), true, index))
                .toList());
    }

    private void pinSources(PlannedQuery planned, PlanningRequest request,
            Map<SourceRef, SourceSnapshotRef> snapshots, PartitionAlignment alignment) {
        for (SplitSourceDescriptor descriptor : planned.splitSources()) {
            var binding = descriptor.readBinding().orElseThrow(() ->
                    MaterializationException.capabilityUnavailable(
                            "source " + descriptor.qualifiedName()
                                    + " cannot be pinned for materialization"));
            boolean empty = binding.state() == ReadSnapshotState.EMPTY;
            if (binding.state() != ReadSnapshotState.SNAPSHOT && !empty) {
                throw MaterializationException.capabilityUnavailable(
                        "source " + descriptor.qualifiedName() + " in state " + binding.state()
                                + " has no exact snapshot and cannot be materialized");
            }
            String connectorId = connectorId(descriptor.catalogName());
            SourceRef source = new SourceRef(connectorId, descriptor.catalogName(),
                    descriptor.schemaName(), descriptor.tableName());
            SourceProvider provider = provider(source, connectorId);
            String policy = policyFingerprint(source, request, planned);
            SourceSnapshotRef described;
            try {
                provider.capabilities(source).requireCompatibleVersion();
                described = empty
                        ? provider.describeEmpty(source, tenant.value(), binding.sourceIdentity(), policy)
                        : describeSource(planned, request, descriptor, source, provider, binding, policy, alignment);
            } catch (MaterializationSourceException failure) {
                throw MaterializationException.capabilityUnavailable(
                        "cannot describe source " + source.canonicalName()
                                + ": " + failure.reason(), failure);
            }
            if (!connectorId.equals(described.connectorId()) || empty != described.isEmptySource()) {
                throw MaterializationException.capabilityUnavailable(
                        "connector " + connectorId + " returned an inconsistent snapshot identity for "
                                + source.canonicalName());
            }
            if (empty) {
                String identity = MaterializationSourceReadAdmission.emptyIdentity(source, described);
                if (!identity.equals(binding.sourceIdentity())) {
                    throw MaterializationException.evidenceMismatch("Empty source differs from the planned selection");
                }
            } else {
                MaterializationSourceReadAdmission.requireSource(source, described);
            }
            snapshots.put(source, described);
        }
    }

    private SourceSnapshotRef describeSource(PlannedQuery planned, PlanningRequest request,
            SplitSourceDescriptor descriptor, SourceRef source, SourceProvider provider,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection selected, String policy,
            PartitionAlignment alignment) {
        var original = request.publishedInterval().map(PlanningRequest.PublishedInterval::sources).map(vector -> {
            if (vector.canonicalVersion() != VECTOR_VERSION || !vector.snapshots().keySet().equals(Set.of(source))) {
                throw MaterializationException.evidenceMismatch("Interval source changed since publication");
            }
            return vector.snapshotOf(source).orElseThrow();
        });
        boolean originalInterval = original.filter(provider::recognizesExactReadToken).isPresent();
        if (original.isPresent() && !originalInterval) {
            // Keep numeric cohorts numeric. Never reinterpret an unknown opaque token as an ordinary read.
            MaterializationSourceReadAdmission.requireNumericCtas(source, original.orElseThrow());
        }
        boolean keyedAggregate = keyedAggregateIncremental(planned, request, source, provider, alignment);
        if ((request.refreshMode() == RefreshMode.FULL || originalInterval || keyedAggregate)
                && originalSourceShape(planned, request, descriptor, source, selected, keyedAggregate)
                && MaterializationSourceReadAdmission.supportsOriginalReadContract(source, provider)) {
            var retained = provider.describeOriginalRetainedFull(source, tenant.value(), selected, policy);
            if (retained.isPresent()) {
                var snapshot = retained.orElseThrow();
                MaterializationSourceReadAdmission.requireOriginalRetainedCtas(source, snapshot, provider);
                if (originalInterval) {
                    requirePublishedInterval(planned, request, source, provider, original.orElseThrow(), snapshot);
                }
                return snapshot;
            }
        }
        if (originalInterval) {
            throw MaterializationException.capabilityUnavailable(
                    "Original published interval source is not selectable");
        }
        var ordinary = provider.describeSelected(source, tenant.value(), selected, policy);
        long snapshot = MaterializationSourceReadAdmission.requireNumericCtas(source, ordinary);
        if (selected.snapshotId().isEmpty() || selected.snapshotId().getAsLong() != snapshot) {
            throw MaterializationException.capabilityUnavailable(
                    "Ordinary materialization snapshot differs from the selected source " + source.canonicalName());
        }
        return ordinary;
    }

    private void requirePublishedInterval(PlannedQuery planned, PlanningRequest request, SourceRef source,
            SourceProvider provider, SourceSnapshotRef previous, SourceSnapshotRef current) {
        var actor = session.userIdentity();
        if (actor == null || !actor.principal().equals(request.definer().name())
                || !actor.groups().equals(request.definerGroups()) || !tenant.equals(request.object().tenant())
                || !session.tenantId().equals(tenant.value()) || session.internalMaterializationExecution()
                || session.queryAuthority().filter(owner -> owner.queryId().equals(session.queryId())).isEmpty()
                || !session.sourceSnapshots().isEmpty() || !session.sourceIncrementalRanges().isEmpty()
                || session.snapshotReadFence().isPresent() || session.stageImportWrite().isPresent()
                || session.sqlSessionAdmission().isPresent()) {
            throw MaterializationException.fenceRejected(
                    "Original retained interval requires its admitted definer query");
        }
        accessControl.checkCanSelectFromTable(actor, source.catalog(), source.schema(), source.table());
        accessControl.checkCanReadTableMetadata(actor, source.catalog(), source.schema(), source.table());
        var columns = referencedColumns(planned, source);
        var masks = accessControl.getColumnMasks(actor, source.catalog(), source.schema(), source.table());
        if (columns.isEmpty() || columns.stream().anyMatch(column -> masks.mask(column).isPresent())
                || accessControl.getRowFilter(actor, source.catalog(), source.schema(), source.table()).isPresent()) {
            throw MaterializationException.capabilityUnavailable(
                    "Original retained interval requires untransformed input");
        }
        var reopened = provider.describe(source, tenant.value(), previous.snapshotToken(), current.policyFingerprint());
        if (!previous.pinnable() || !previous.hasSameShape(current) || !reopened.hasSameShape(previous)
                || !reopened.snapshotToken().equals(previous.snapshotToken())) {
            throw MaterializationException.evidenceMismatch("Original published source schema or policy changed");
        }
    }

    private static boolean keyedAggregateIncremental(PlannedQuery planned, PlanningRequest request,
            SourceRef source, SourceProvider provider, PartitionAlignment alignment) {
        if (request.kind() != MaterializationKind.DYNAMIC_TABLE
                || request.refreshMode() != RefreshMode.INCREMENTAL
                || InternalNamespace.SCHEMA_NAME.equals(source.schema())
                || alignment.shape() != PartitionAlignmentShape.AGGREGATE
                || alignment.columns().stream().noneMatch(PartitionAlignment.Column::groupingKey)) {
            return false;
        }
        MaterializationCapabilities capabilities = provider.capabilities(source);
        capabilities.requireCompatibleVersion();
        return capabilities.supports(ChangeSetMode.AFFECTED_KEY) || capabilities.supports(ChangeSetMode.CDC);
    }

    private static boolean originalSourceShape(PlannedQuery planned, PlanningRequest request,
            SplitSourceDescriptor descriptor, SourceRef source,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection selected,
            boolean keyedAggregate) {
        return request.kind() == MaterializationKind.DYNAMIC_TABLE
                && !InternalNamespace.SCHEMA_NAME.equals(source.schema())
                && planned.splitSources().size() == 1 && planned.physicalToLogicalDynamicTables().isEmpty()
                && (planned.isAppendOnlyScanCompatible() || keyedAggregate)
                && planned.isResultCacheSafe()
                && descriptor.relationAuthority().relation().metadataKind().isEmpty()
                && selected.state() == ReadSnapshotState.SNAPSHOT && selected.statisticsVersion().isPresent()
                && selected.schemaIdentity().isPresent();
    }

    private SourceProvider provider(SourceRef source, String connectorId) {
        SourceProvider provider = catalogs.getCatalog(source.catalog())
                .getMaterializationSourceProvider()
                .orElseThrow(() -> MaterializationException.capabilityUnavailable(
                        "catalog " + source.catalog()
                                + " cannot pin materialization source snapshots"));
        if (!provider.connectorId().equals(connectorId)) {
            throw MaterializationException.requestRejected(
                    "source connector " + connectorId + " does not match catalog "
                            + source.catalog());
        }
        return provider;
    }

    private Set<Dependency> dependencies(PlannedQuery planned, PlanningRequest request) {
        Set<Dependency> dependencies = new LinkedHashSet<>();
        planned.physicalToLogicalDynamicTables().values().forEach(logical -> {
            MaterializationId upstream = new MaterializationId(tenant,
                    QualifiedName.parse(logical.toString()));
            if (upstream.equals(request.object())) {
                return;
            }
            materializations.findPublished(upstream).ifPresent(published ->
                    dependencies.add(new Dependency(upstream, request.object(),
                            request.definitionRevision(), DependencyKind.DIRECT)));
        });
        return dependencies;
    }

    private Map<SourceRef, String> policyFingerprints(
            Set<SourceRef> sources, PlanningRequest request, PlannedQuery planned) {
        Map<SourceRef, String> fingerprints = new LinkedHashMap<>();
        for (SourceRef source : sources) {
            fingerprints.put(source, policyFingerprint(source, request, planned));
        }
        return fingerprints;
    }

    /**
     * Captures the row filter and column masks that the definer would see.
     *
     * <p>The identity is rebuilt from the durable definer principal instead of
     * the current session, so a manual refresh by another principal computes
     * the same fingerprint as the create command that recorded it.</p>
     */
    private String policyFingerprint(SourceRef source, PlanningRequest request,
            PlannedQuery planned) {
        StringBuilder state = new StringBuilder("policy:")
                .append(request.definer().name()).append(':')
                .append(source.canonicalName()).append(':')
                .append(planned.effectivePlanDigest());
        UserIdentity definer = new UserIdentity(request.definer().name(),
                request.definerGroups(), Map.of(), java.time.Instant.now());
        state.append(":row=").append(accessControl.getRowFilter(definer,
                source.catalog(), source.schema(), source.table()).orElse(""));
        var columns = referencedColumns(planned, source);
        if (!columns.isEmpty()) {
            var masks = accessControl.getColumnMasks(definer, source.catalog(), source.schema(), source.table());
            for (String column : columns) {
                state.append(":mask:").append(column).append('=').append(masks.mask(column).orElse(""));
            }
        }
        return Sha256Digests.sha256Hex(state.toString());
    }

    private static List<String> referencedColumns(PlannedQuery planned, SourceRef source) {
        java.util.TreeSet<String> columns = new java.util.TreeSet<>(
                String.CASE_INSENSITIVE_ORDER);
        for (ColumnDerivation derivation : planned.columnLineage()) {
            for (ColumnDerivation.SourceColumn column : derivation.sourceColumns()) {
                String table = column.table();
                if (table.equals(source.table())
                        || table.endsWith('.' + source.table())) {
                    columns.add(column.column());
                }
            }
        }
        return List.copyOf(columns);
    }

    private String connectorId(String catalogName) {
        return catalogs.getCatalog(catalogName).getDescriptor().provider()
                .toLowerCase(Locale.ROOT);
    }
}
