package org.pangrova.coordinator.query.execution.split;

import org.pangrova.execution.authority.MaterializationScanScope;
import org.pangrova.execution.api.stage.MaterializationReadScope;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.common.crypto.Sha256Digests;
import java.util.Optional;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;

import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import org.pangrova.protocol.index.IndexEvalHintProtoCodec;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.enums.FileGranularity;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.ConnectorSplitSource;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.indexing.api.evaluation.IndexEvaluatedSplit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Fetches splits from connector catalogs based on extracted table scan descriptors.
 *
 * <p>This class is Calcite-free: all plan analysis and predicate extraction is
 * performed by {@link org.pangrova.planner.analysis.PlanSplitSourceExtractor} in the planner
 * module. SplitFetcher works exclusively with the Calcite-free
 * {@link SplitSourceDescriptor} representation.</p>
 */
public final class SplitFetcher {

    private static final Logger LOG = LoggerFactory.getLogger(SplitFetcher.class);

    /** Maximum time to resolve and enumerate all sources of a stage. */
    private static final long SPLIT_FETCH_TIMEOUT_MS = SplitPlanningBudget.DEFAULT_TIMEOUT_MS;

    /** Maximum number of splits per stage to prevent unbounded memory growth. */
    private static final int MAX_SPLITS_PER_STAGE = SplitPlanningBudget.DEFAULT_MAX_SPLITS;
    private static final int SPLIT_BATCH_SIZE = 1000;
    private static final int VISITOR_BATCH_SIZE = 64;

    private SplitFetcher() {}

    /**
     * Fetches raw ConnectorSplit objects from split source descriptors.
     *
     * @throws PangrovaException if any table scan's split enumeration fails
     */
    public static List<ConnectorSplit> fetchRawConnectorSplits(
            List<SplitSourceDescriptor> sources, CatalogRegistry registry,
            Map<String, Long> snapshotOverrides, List<String> queryOutputColumns,
            QuerySession context, FileGranularity fileGranularity) {
        if (sources.isEmpty()) return List.of();
        List<ConnectorSplit> allSplits = new ArrayList<>();
        enumerate(sources, registry, snapshotOverrides, queryOutputColumns, context, fileGranularity,
                SplitSink.collecting(allSplits), Optional.empty());
        return allSplits;
    }

    /**
     * Synchronously visit the same admitted split stream in small batches without retaining an additional
     * raw split list. A visitor failure aborts enumeration and closes its owner; no partial plan is returned.
     * A caller must publish any accumulated result only after successful return.
     */
    public static void visitRawConnectorSplits(
            List<SplitSourceDescriptor> sources, CatalogRegistry registry,
            Map<String, Long> snapshotOverrides, List<String> queryOutputColumns,
            QuerySession context, FileGranularity fileGranularity, Consumer<ConnectorSplit> visitor) {
        enumerate(sources, registry, snapshotOverrides, queryOutputColumns, context, fileGranularity,
                SplitSink.visiting(visitor), Optional.empty());
    }

    /**
     * Synchronously visits a complete bound source set using a caller-owned metadata budget.
     * Unlike the stage collector, this variant never accumulates a list. The budget is shared
     * across sources, including their encoded metadata credits and deadline.
     */
    public static void visitBoundConnectorSplits(
            List<SplitSourceDescriptor> sources, CatalogRegistry registry,
            Map<String, Long> snapshotOverrides, List<String> queryOutputColumns,
            QuerySession context, SplitPlanningBudget budget, Consumer<ConnectorSplit> visitor) {
        Objects.requireNonNull(budget, "metadata budget");
        enumerate(sources, registry, snapshotOverrides, queryOutputColumns, context,
                SplitSink.visiting(visitor, budget.remainingSplits()), Optional.empty(), budget);
    }

    private static void enumerate(List<SplitSourceDescriptor> sources, CatalogRegistry registry,
            Map<String, Long> snapshotOverrides, List<String> queryOutputColumns, QuerySession context,
            FileGranularity fileGranularity, SplitSink sink, Optional<MaterializationScanScope> materialization) {
        enumerate(sources, registry, snapshotOverrides, queryOutputColumns, context, sink, materialization,
                new SplitPlanningBudget(deadlineAfter(SPLIT_FETCH_TIMEOUT_MS), MAX_SPLITS_PER_STAGE,
                        fileGranularity));
    }

    private static void enumerate(List<SplitSourceDescriptor> sources, CatalogRegistry registry,
            Map<String, Long> snapshotOverrides, List<String> queryOutputColumns, QuerySession context,
            SplitSink sink, Optional<MaterializationScanScope> materialization, SplitPlanningBudget stage) {
        if (sources.isEmpty()) return;
        if (registry == null) {
            throw new PangrovaException(PangrovaErrorCode.CONNECTOR_SPLIT_FETCH_FAILED,
                    "Table split enumeration requires a configured catalog registry");
        }
        Map<PlanningRelationAuthority, SplitSourceDescriptor> unique = deduplicateSources(sources);
        for (SplitSourceDescriptor desc : unique.values()) {
            requireUninterruptedEnumeration();
            sink.checkLimits(sink.count(), stage.deadlineNanos());
            fetchConnectorSplits(desc, registry, snapshotOverrides, queryOutputColumns, context, sink,
                    stage, materialization);
        }
        requireUninterruptedEnumeration();
        sink.checkLimits(sink.count(), stage.deadlineNanos());
    }

    /**
     * Converts raw connector splits to the canonical stage representation.
     */
    public static List<QuerySplit> toSplitWithPaths(List<ConnectorSplit> splits) {
        return splits.stream()
                .map(split -> QuerySplit.fromScanMetadata(canonicalSplit(split), extractFilePaths(split),
                        split.estimatedScanBytes(), split.estimatedScanRows()))
                .toList();
    }

    /**
     * Fetches splits with file path metadata from split source descriptors.
     *
     * @throws PangrovaException if any table scan's split enumeration fails
     */
    public static List<QuerySplit> fetchSplitsWithFilePaths(
            List<SplitSourceDescriptor> sources, CatalogRegistry registry,
            Map<String, Long> snapshotOverrides, List<String> queryOutputColumns,
            QuerySession context, FileGranularity fileGranularity) {
        List<ConnectorSplit> allSplits = fetchRawConnectorSplits(sources, registry, snapshotOverrides,
                queryOutputColumns, context, fileGranularity);
        LOG.info("event=split_fetch_summary total_splits={}", allSplits.size());
        return toSplitWithPaths(allSplits);
    }

    /** Exact split enumeration for the separately admitted internal INSERT; never index or latest fallback. */
    public static List<QuerySplit> fetchAdmittedMaterializationSplits(List<SplitSourceDescriptor> sources,
            CatalogRegistry registry, List<String> columns, QuerySession session, FileGranularity granularity,
            MaterializationScanScope scope) {
        scope.requireSession(session);
        List<ConnectorSplit> selected = new ArrayList<>();
        enumerate(sources, registry, session.sourceSnapshots(), columns, session, granularity,
                SplitSink.collecting(selected), Optional.of(scope));
        return toSplitWithPaths(selected);
    }

    /**
     * Extracts file paths from a ConnectorSplit for cache affinity routing.
     */
    private static List<String> extractFilePaths(ConnectorSplit split) {
        List<String> paths = split.dataFilePaths();
        if (!paths.isEmpty()) {
            return paths;
        }
        var props = split.typedSplitProperties();
        String filePath = props.filePath();
        if (filePath != null && !filePath.isEmpty() && !"unknown".equals(filePath)) {
            return List.of(filePath);
        }
        return List.of();
    }

    /**
     * Takes the connector's execution split and attaches any admitted index hints.
     */
    private static org.pangrova.protocol.v2.DataSplit canonicalSplit(ConnectorSplit split) {
        try {
            if (split instanceof IndexEvaluatedSplit evaluated) {
                return IndexEvalHintProtoCodec.withHints(
                        org.pangrova.protocol.source.CanonicalConnectorSplit.from(evaluated.unwrap()),
                        evaluated.evalResult());
            }
            return org.pangrova.protocol.source.CanonicalConnectorSplit.from(split);
        } catch (IllegalArgumentException failure) {
            throw new PangrovaException(PangrovaErrorCode.CONNECTOR_SPLIT_FETCH_FAILED,
                    "Connector did not supply valid canonical DataSplit metadata: " + failure.getMessage(), failure);
        }
    }

    private static void fetchConnectorSplits(
            SplitSourceDescriptor desc, CatalogRegistry registry,
            Map<String, Long> snapshotOverrides, List<String> queryOutputColumns,
            QuerySession context, SplitSink sink, SplitPlanningBudget stage,
            Optional<MaterializationScanScope> materialization) {
        var protectedBinding = desc.readBinding();
        if (protectedBinding.isPresent() && (org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot
                .isExternalRead(protectedBinding.orElseThrow())
                || org.pangrova.connector.api.metadata.ExternalRegistrationReadDiscovery
                        .isExternalRead(protectedBinding.orElseThrow()))) {
            var session = SessionContextConverter.toConnectorSession(context, desc.catalogName(), desc.schemaName());
            var owner = org.pangrova.connector.api.metadata.ConnectorMetadataScope.require(
                    session.getQueryAuthority().orElseThrow());
            try (var operation = owner.enterOperation()) {
                var selection = protectedBinding.orElseThrow();
                var key = desc.relationAuthority().base();
                owner.requireProtectedExternalRead(session, key, selection);
                var override = snapshotOverrides.get(org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors
                        .tableKey(desc.catalogName(), desc.schemaName(), desc.tableName()));
                if (materialization.isPresent() || context.snapshotReadFence().isPresent()
                        || (override != null && selection.snapshotId().orElseThrow() != override)) {
                    throw new SecurityException("External Iceberg requires the protected original SELECT");
                }
                if (desc.constraint() == Constraint.NONE) return;
                var splits = registry.planExternalIcebergRead(key, session, selection,
                        stage.forSource(stage.remainingSplits() - sink.count(), FileGranularity.WHOLE_OBJECT));
                sink.checkLimits((long) sink.count() + splits.size(), stage.deadlineNanos());
                for (var split : splits) {
                    sink.checkItem(stage.deadlineNanos());
                    owner.requireProtectedExternalRead(session, key, selection);
                    sink.accept(split);
                }
                return;
            }
        }
        var expectedCatalog = materialization.map(scope ->
                RetainedScanEvidence.require(scope.readScope(), desc).catalogSha256())
                .or(() -> context.snapshotReadFence().map(fence ->
                        RetainedScanEvidence.require(fence, desc).catalogSha256()));
        var deployment = expectedCatalog.map(expected -> RetainedCatalogDeployment
                .open(registry, desc.catalogName(), context.tenantId()).requireExpected(expected));
        CatalogHandle catalog = deployment.map(RetainedCatalogDeployment::serving)
                .orElseGet(() -> registry.getCatalog(desc.catalogName()));
        ConnectorSession session = SessionContextConverter.toConnectorSession(
                context, desc.catalogName(), desc.schemaName());
        var metadata = catalog.getMetadata(session);
        var binding = desc.readBinding().orElseGet(() -> metadata.bindRead(session,
                applySnapshotOverride(resolveTableHandle(catalog, session, desc), desc, snapshotOverrides)));
        Long override = snapshotOverrides.get(org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors.tableKey(
                desc.catalogName(), desc.schemaName(), desc.tableName()));
        if (override != null && (binding.snapshotId().isEmpty()
                || binding.snapshotId().getAsLong() != override)) {
            throw new PangrovaException(PangrovaErrorCode.CONNECTOR_SPLIT_FETCH_FAILED,
                    "Selected planning snapshot differs from execution selector: " + desc.qualifiedName());
        }
        verifyAppend(materialization, desc, catalog, binding);
        ConnectorTableHandle tableHandle = binding.handle();

        java.util.Set<String> tableColumnSet = new java.util.LinkedHashSet<>(desc.tableColumns());
        List<String> projectedColumns = queryOutputColumns.stream()
                .filter(tableColumnSet::contains)
                .toList();
        if (!projectedColumns.isEmpty()) {
            metadata.validateColumnAccess(session, tableHandle, projectedColumns);
        }

        if (binding.state() == org.pangrova.connector.api.enums.ReadSnapshotState.EMPTY
                || desc.constraint() == Constraint.NONE) {
            metadata.validateReadBinding(session, binding);
            verifyAppend(materialization, desc, catalog, binding);
            deployment.ifPresent(RetainedCatalogDeployment::verifyCurrent);
            return;
        }

        var fileGranularity = stage.fileGranularity();
        if (fileGranularity == FileGranularity.BYTE_RANGES) {
            var properties = binding.declaration().metadata().properties();
            if (properties.containsKey(GeneratedColumnMetadataCodec.PAYLOAD_PROPERTY)
                    || properties.containsKey(GeneratedColumnMetadataCodec.SHA256_PROPERTY)) {
                fileGranularity = FileGranularity.WHOLE_OBJECT;
            }
        }
        var nativeBinding = NativeSplitAuthorizer.prepare(catalog, session);
        ConnectorSplitSource source = catalog.getSplitManager().getBoundSplits(
                ConnectorTransactionHandle.empty(), session, metadata, binding,
                DynamicFilter.ALL, desc.constraint(),
                stage.forSource(stage.remainingSplits() - sink.count(), fileGranularity));
        int previousCount = sink.count();
        drainSource(source, sink, stage.deadlineNanos(), nativeBinding::bind);
        verifyAppend(materialization, desc, catalog, binding);
        deployment.ifPresent(RetainedCatalogDeployment::verifyCurrent);
        LOG.debug("event=splits_fetched table={} splitCount={}", desc.qualifiedName(), sink.count() - previousCount);
    }

    /** Reobserve the two actual provider holds and append proof before returning any admitted range splits. */
    private static void verifyAppend(Optional<MaterializationScanScope> materialization,
            SplitSourceDescriptor desc, CatalogHandle catalog, ConnectorReadSelection binding) {
        var scope = materialization.flatMap(MaterializationScanScope::appendAuthority);
        if (scope.isEmpty()) return;
        var authority = scope.orElseThrow();
        var member = RetainedScanEvidence.require(materialization.orElseThrow().readScope(), desc);
        if (!(member instanceof MaterializationReadScope.AppendMember append)) return;
        if (!authority.name().equals(append.name())
                || !authority.target().source().catalog().equals(desc.catalogName())
                || !authority.target().source().schema().equals(desc.schemaName())
                || !authority.target().source().table().equals(desc.tableName())) {
            throw new IllegalStateException("Append range differs from its admitted provider source");
        }
        var provider = catalog.getMaterializationSourceProvider().orElseThrow();
        var before = provider.resolveExactSnapshot(authority.before());
        var target = provider.resolveExactSnapshot(authority.target());
        if (before.snapshotId().orElse(-1) != append.beforeSnapshot()
                || !before.sourceIdentity().equals(append.beforeIdentity())
                || target.snapshotId().orElse(-1) != append.selected().snapshot()
                || !target.sourceIdentity().equals(append.selected().sourceIdentity())
                || before.schemaIdentity().isEmpty() || !before.schemaIdentity().equals(target.schemaIdentity())
                || !target.schemaIdentity().equals(binding.schemaIdentity())) {
            throw new IllegalStateException("Append range lost its original exact retained endpoints");
        }
        var proof = provider.verify(authority.before(), authority.target(), authority.changeSet());
        if (!proof.complete() || !proof.source().equals(authority.proof().source())
                || proof.mode() != authority.proof().mode() || !proof.fromToken().equals(authority.proof().fromToken())
                || !proof.toToken().equals(authority.proof().toToken())
                || !proof.strategyVersion().equals(authority.proof().strategyVersion())
                || !Sha256Digests.equalSha256(proof.proofFingerprint(), authority.proof().proofFingerprint())) {
            throw new IllegalStateException("Append range lost its original verified connector proof");
        }
    }

    private static ConnectorTableHandle applySnapshotOverride(
            ConnectorTableHandle handle, SplitSourceDescriptor desc,
            Map<String, Long> overrides) {
        if (overrides.isEmpty()) {
            return handle;
        }
        String fqn = desc.qualifiedName();
        Long snapshotId = overrides.get(org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors.tableKey(
                desc.catalogName(), desc.schemaName(), desc.tableName()));
        if (snapshotId == null) {
            return handle;
        }
        LOG.info("event=time_travel_snapshot_override table={} snapshotId={}", fqn, snapshotId);
        return handle.withTimeTravelSnapshot(Long.toString(snapshotId));
    }

    private static Map<PlanningRelationAuthority, SplitSourceDescriptor> deduplicateSources(
            List<SplitSourceDescriptor> sources) {
        LinkedHashMap<PlanningRelationAuthority, SplitSourceDescriptor> unique = new LinkedHashMap<>();
        for (SplitSourceDescriptor desc : sources) {
            var key = desc.relationAuthority();
            var existing = unique.get(key);
            if (existing != null && (!existing.readBinding().equals(desc.readBinding())
                    || !existing.tableColumns().equals(desc.tableColumns()))) {
                throw new PangrovaException(PangrovaErrorCode.CONNECTOR_SPLIT_FETCH_FAILED,
                        "Conflicting read bindings for one source table: " + desc.qualifiedName());
            }
            if (!unique.containsKey(key)) {
                unique.put(key, desc);
            } else if (unique.get(key).constraint() != Constraint.EMPTY) {
                // Clear constraint on duplicates to avoid pruning splits
                // that other branches need
                unique.put(key, desc.withConstraint(Constraint.EMPTY));
            }
        }
        return unique;
    }

    private static ConnectorTableHandle resolveTableHandle(
            CatalogHandle catalog, ConnectorSession session, SplitSourceDescriptor desc) {
        var base = desc.relationAuthority().base();
        SchemaTableName stn = new SchemaTableName(base.schema(), base.table());
        ConnectorTableHandle handle = catalog.getMetadata(session).getPhysicalTableHandle(session, stn);
        if (handle == null) {
            throw new PangrovaException(PangrovaErrorCode.CONNECTOR_TABLE_NOT_FOUND,
                    "Table not found: " + desc.qualifiedName()
                            + ". Catalog may have returned null for getTableHandle.");
        }
        return handle;
    }

    /** Owns enumeration and the exact source close, including interruption and close failures. */
    static List<ConnectorSplit> drainSource(ConnectorSplitSource source, long timeoutMs) {
        List<ConnectorSplit> splits = new ArrayList<>();
        drainSource(source, splits, deadlineAfter(timeoutMs), java.util.function.UnaryOperator.identity());
        return splits;
    }

    private static long deadlineAfter(long timeoutMillis) {
        return System.nanoTime() + java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
    }

    static void drainSource(ConnectorSplitSource source, List<ConnectorSplit> splits, long deadlineNanos,
                            java.util.function.UnaryOperator<ConnectorSplit> bind) {
        drainSource(source, SplitSink.collecting(splits), deadlineNanos, bind);
    }

    static void visitSource(ConnectorSplitSource source, long timeoutMs, Consumer<ConnectorSplit> visitor) {
        drainSource(source, SplitSink.visiting(visitor), deadlineAfter(timeoutMs),
                java.util.function.UnaryOperator.identity());
    }

    /**
     * Visits a caller-owned bound source under its exact connector budget. The caller must only publish
     * its accumulated result after this method succeeds, and must not close the source again.
     */
    public static void visitBoundSource(ConnectorSplitSource source, SplitPlanningBudget budget,
            java.util.function.UnaryOperator<ConnectorSplit> bind, Consumer<ConnectorSplit> visitor) {
        drainSource(source, SplitSink.visiting(visitor, budget.remainingSplits()), budget.deadlineNanos(), bind);
    }

    private static final class SplitSink {
        private final Consumer<ConnectorSplit> target;
        private final int batchSize;
        private final int maxSplits;
        private final boolean perItemLimits;
        private int count;

        private SplitSink(Consumer<ConnectorSplit> target, int batchSize, int count, boolean perItemLimits,
                int maxSplits) {
            this.target = Objects.requireNonNull(target);
            this.batchSize = batchSize;
            this.count = count;
            this.perItemLimits = perItemLimits;
            this.maxSplits = maxSplits;
        }

        static SplitSink collecting(List<ConnectorSplit> target) {
            return new SplitSink(target::add, SPLIT_BATCH_SIZE, target.size(), false, MAX_SPLITS_PER_STAGE);
        }

        static SplitSink visiting(Consumer<ConnectorSplit> visitor) {
            return visiting(visitor, MAX_SPLITS_PER_STAGE);
        }

        static SplitSink visiting(Consumer<ConnectorSplit> visitor, int maxSplits) {
            return new SplitSink(visitor, VISITOR_BATCH_SIZE, 0, true, maxSplits);
        }

        int count() { return count; }
        int requestedBatchSize() {
            return (int) Math.min(batchSize, (long) maxSplits - count + 1);
        }

        void checkLimits(long splitCount, long deadline) {
            checkSplitFetchLimits(splitCount, deadline, maxSplits);
        }

        void checkItem(long deadline) {
            if (perItemLimits) {
                requireUninterruptedEnumeration();
                checkLimits(count, deadline);
            }
        }

        void accept(ConnectorSplit split) {
            target.accept(split);
            count++;
        }
    }

    private static void drainSource(ConnectorSplitSource source, SplitSink sink, long deadlineNanos,
            java.util.function.UnaryOperator<ConnectorSplit> bind) {
        Throwable primaryFailure = null;
        try {
            while (true) {
                requireUninterruptedEnumeration();
                sink.checkLimits(sink.count(), deadlineNanos);
                boolean finished = source.isFinished();
                requireUninterruptedEnumeration();
                sink.checkLimits(sink.count(), deadlineNanos);
                if (finished) break;

                // Allow an EOF probe at the exact cap without retaining another split.
                int requested = sink.requestedBatchSize();
                List<ConnectorSplit> batch = source.getNextBatch(requested);
                requireUninterruptedEnumeration();
                sink.checkLimits((long) sink.count() + batch.size(), deadlineNanos);
                if (batch.size() > requested) {
                    throw new PangrovaException(PangrovaErrorCode.CONNECTOR_SPLIT_FETCH_FAILED,
                            "Connector produced " + batch.size() + " splits for a request of " + requested);
                }
                for (ConnectorSplit split : batch) {
                    sink.checkItem(deadlineNanos);
                    var bound = bind.apply(split);
                    sink.checkItem(deadlineNanos);
                    sink.accept(bound);
                }
            }
        } catch (RuntimeException | Error failure) {
            primaryFailure = failure;
            throw failure;
        } finally {
            closeSource(source, primaryFailure);
        }
        requireUninterruptedEnumeration();
        sink.checkLimits(sink.count(), deadlineNanos);
    }

    private static void requireUninterruptedEnumeration() {
        if (Thread.currentThread().isInterrupted()) {
            throw new PangrovaException(PangrovaErrorCode.CONNECTOR_SPLIT_FETCH_FAILED,
                    "Connector split enumeration was interrupted",
                    new InterruptedException("Connector split enumeration was interrupted"));
        }
    }

    private static void closeSource(ConnectorSplitSource source, Throwable primaryFailure) {
        boolean interruptedBeforeClose = Thread.currentThread().isInterrupted();
        try {
            if (primaryFailure == null) {
                source.close();
                return;
            }
            try {
                source.close();
            } catch (RuntimeException | Error closeFailure) {
                if (closeFailure != primaryFailure) primaryFailure.addSuppressed(closeFailure);
            }
        } finally {
            if (interruptedBeforeClose) Thread.currentThread().interrupt();
        }
    }

    /**
     * Checks timeout and split-count limits during split enumeration.
     * Throws instead of silently returning partial results.
     */
    public static void checkSplitFetchLimits(long splitCount, long deadlineNanos) {
        checkSplitFetchLimits(splitCount, deadlineNanos, MAX_SPLITS_PER_STAGE);
    }

    private static void checkSplitFetchLimits(long splitCount, long deadlineNanos, int maxSplits) {
        if (System.nanoTime() - deadlineNanos >= 0) {
            throw new PangrovaException(PangrovaErrorCode.CONNECTOR_SPLIT_FETCH_TIMEOUT,
                    "Split enumeration timed out with " + splitCount + " splits fetched");
        }
        if (splitCount > maxSplits) {
            throw new PangrovaException(PangrovaErrorCode.CONNECTOR_SPLIT_LIMIT_REACHED,
                    "Split enumeration exceeded limit: " + splitCount
                            + " splits (max=" + maxSplits + ")");
        }
    }

}
