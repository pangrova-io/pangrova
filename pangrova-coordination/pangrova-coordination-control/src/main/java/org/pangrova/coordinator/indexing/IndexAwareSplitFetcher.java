package org.pangrova.coordinator.indexing;

import org.pangrova.query.api.session.QuerySession;
import org.pangrova.connector.api.index.predicate.IndexPredicate;
import java.util.Optional;
import org.pangrova.coordinator.query.execution.split.QuerySplit;

import org.pangrova.indexing.pruning.IndexSplitFilter;
import org.pangrova.indexing.pruning.IndexSplitSourceProof;
import org.pangrova.planner.analysis.ScanPredicates;
import org.pangrova.coordinator.query.execution.split.SplitFetcher;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.indexing.api.metadata.IndexQueryMetadata;
import org.pangrova.persistence.indexing.api.metadata.PublishedIndexCandidate;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.indexing.evaluation.IndexEvaluationFailures;
import org.pangrova.planner.analysis.PlanFragment;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.indexing.api.pruning.IndexHint;
import org.pangrova.indexing.pruning.IndexPredicateAnalyzer;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.enums.FileGranularity;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.indexing.api.evaluation.IndexEvaluatedSplit;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.function.UnaryOperator;
import java.util.Map;

/**
 * Fetches splits with optional index-based filtering.
 *
 * <p>Encapsulates the fetch → filter pipeline used by the unified
 * DAG dispatch path in DAGDispatchEngine.
 * When indexing is not enabled, delegates directly to SplitFetcher.</p>
 */
public final class IndexAwareSplitFetcher implements org.pangrova.coordinator.query.execution.split.StageSplitSource {

    private static final Logger LOG = LoggerFactory.getLogger(IndexAwareSplitFetcher.class);

    private final CatalogRegistry catalogRegistry;
    private final IndexSplitFilter splitFilter;
    private final IndexQueryMetadata metadataStore;
    private final IndexPredicateAnalyzer predicateAnalyzer;
    private final IndexSkipRatioRecorder skipRatioRecorder;

    /**
     * Creates a split fetcher with optional index filtering and metadata.
     *
     * @param catalogRegistry   catalog registry for split enumeration
     * @param splitFilter       index split filter (nullable — null disables filtering)
     * @param metadataStore     index metadata store (nullable)
     */
    public IndexAwareSplitFetcher(
            CatalogRegistry catalogRegistry,
            IndexSplitFilter splitFilter,
            IndexQueryMetadata metadataStore,
            IndexSkipRatioRecorder skipRatioRecorder) {
        this.catalogRegistry = catalogRegistry;
        this.splitFilter = splitFilter;
        this.metadataStore = metadataStore;
        this.skipRatioRecorder = java.util.Objects.requireNonNull(
                skipRatioRecorder, "skipRatioRecorder");
        this.predicateAnalyzer = new IndexPredicateAnalyzer();
    }

    /** Returns true if index filtering is active. */
    public boolean isIndexFilteringEnabled() {
        return splitFilter != null && metadataStore != null;
    }

    /**
     * Looks up index descriptors for metadata inspection.
     * Query dispatch must use {@link #lookupIndexesForQuery(String, String, String, List, Map)}.
     *
     * @param tableName  fully qualified table name (catalog.schema.table)
     * @param columnName column name to look up indexes for
     * @return matching index descriptors, or empty list if metadata store is unavailable
     */
    public List<org.pangrova.indexing.api.descriptor.IndexDescriptor> lookupIndexes(
            String tenantId, String tableName, String columnName) {
        if (metadataStore == null) {
            return List.of();
        }
        String[] parts = tableName.split("\\.", 3);
        if (parts.length < 3) {
            return List.of();
        }
        return metadataStore.findIndexesByTable(
                tenantId, parts[0], parts[1], parts[2]).stream()
                .filter(d -> d.columnNames().contains(columnName))
                .toList();
    }

    /** Returns READY indexes only when their exact indexed-column schema matches the planned scan. */
    public List<org.pangrova.indexing.api.descriptor.IndexDescriptor> lookupIndexesForQuery(
            String tenantId, String tableName, String columnName, List<SplitSourceDescriptor> sources,
            Map<String, Long> snapshotOverrides) {
        if (metadataStore == null) {
            return List.of();
        }
        String[] parts = tableName.split("\\.", 3);
        if (parts.length < 3) {
            return List.of();
        }
        var table = new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                parts[0], parts[1], parts[2]);
        var source = sourceForTable(sources, table);
        if (source.isEmpty()) {
            return List.of();
        }
        String snapshot = selectedSnapshotToken(source.orElseThrow(), snapshotOverrides);
        if (snapshot == null) {
            return List.of();
        }
        String resolvedColumn;
        try {
            var fields = source.orElseThrow().readBinding()
                    .flatMap(org.pangrova.connector.api.metadata.table.ConnectorReadSelection::schemaIdentity)
                    .orElseThrow().fields();
            resolvedColumn = org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint
                    .resolveColumn(columnName, fields).name();
        } catch (IllegalArgumentException unresolved) {
            return List.of();
        }
        return metadataStore.findPublishedIndexCandidates(
                        tenantId, parts[0], parts[1], parts[2], snapshot, List.of(resolvedColumn)).stream()
                .filter(candidate -> snapshot.equals(candidate.sourceSnapshot()))
                .filter(candidate -> matchesPublishedFormat(candidate, table.toString(), source.orElseThrow()))
                .map(PublishedIndexCandidate::descriptor)
                .filter(index -> matchesSourceSchema(index, source.orElseThrow()))
                .toList();
    }

    private static boolean matchesPublishedFormat(PublishedIndexCandidate candidate, String table,
                                                  SplitSourceDescriptor source) {
        var index = candidate.descriptor();
        if (!index.indexType().requiresNativeArtifact()) {
            return candidate.format().isExactScalar(index.indexType(), candidate.artifactType())
                    && source.readBinding().map(binding -> binding.sourceIdentity().equals(candidate.sourceId()))
                            .orElse(false);
        }
        if (!candidate.sourceId().equals(table)) {
            return false;
        }
        boolean vector = index.indexType() == IndexType.VECTOR;
        if (!(vector ? GenerationOutputTypeIds.VECTOR_INDEX : GenerationOutputTypeIds.TEXT_INDEX)
                .equals(candidate.artifactType())) {
            return false;
        }
        final org.pangrova.protocol.v2.ArtifactFormatRef supported;
        try {
            supported = vector ? BuiltInCapabilityCatalog.vectorArtifactFormat(
                    index.properties().getOrDefault("algorithm", "HNSW"))
                    : BuiltInCapabilityCatalog.bm25ArtifactFormat();
        } catch (IllegalArgumentException unsupported) {
            return false;
        }
        var actual = candidate.format();
        return supported.getFormatId().equals(actual.formatId())
                && supported.getMajorVersion() == actual.majorVersion()
                && supported.getMinorVersion() == actual.minorVersion()
                && supported.getWriterBuildId().equals(actual.writerBuildId())
                && Sha256Digests.equalSha256(actual.schemaSha256(),
                        java.util.HexFormat.of().formatHex(supported.getSchemaSha256().toByteArray()));
    }

    /**
     * Fetches splits for a PlanFragment and applies index-based filtering when enabled.
     * Coordinator dispatch code calls this overload to avoid importing Calcite types.
     *
     * @param fragment          plan fragment (encapsulates RelNode)
     * @param sources           bound scan descriptors and their exact planning constraints
     * @param snapshotOverrides time-travel snapshot overrides (table FQN → snapshot ID)
     * @param fileGranularity   physical file units accepted by the stage
     * @return filtered splits with file path metadata
     */
    @Override
    public List<QuerySplit> fetchAndFilterSplits(
            PlanFragment fragment, List<SplitSourceDescriptor> sources, Map<String, Long> snapshotOverrides,
            QuerySession session, FileGranularity fileGranularity) {
        String queryId = session.queryId();
        boolean filtering = isIndexFilteringEnabled();
        LOG.debug("event=index_aware_fetch_entry queryId={} filteringEnabled={}", queryId, filtering);
        List<String> outputColumns = fragment.queryOutputColumns();
        if (!filtering) {
            return SplitFetcher.fetchSplitsWithFilePaths(
                    sources, catalogRegistry, snapshotOverrides, outputColumns, session, fileGranularity);
        }
        List<ConnectorSplit> rawSplits =
                SplitFetcher.fetchRawConnectorSplits(
                        sources, catalogRegistry, snapshotOverrides, outputColumns, session, fileGranularity);
        if (rawSplits.isEmpty()) {
            return List.of();
        }
        List<ConnectorSplit> filtered = applyIndexFiltering(
                fragment, sources, rawSplits, snapshotOverrides, session, fileGranularity);
        return SplitFetcher.toSplitWithPaths(filtered);
    }

    private List<ConnectorSplit> applyIndexFiltering(
            PlanFragment fragment, List<SplitSourceDescriptor> sources,
            List<ConnectorSplit> splits, Map<String, Long> snapshotOverrides,
            QuerySession session, FileGranularity fileGranularity) {
        String queryId = session.queryId();
        try {
            var scope = fragment.singleScanPredicates();
            if (scope.isEmpty()) return splits;
            var filtered = filterSelectedSplits(scope.orElseThrow(), sources, splits, snapshotOverrides,
                    session, fileGranularity);
            logFilteringResult(queryId, splits.size(), filtered.size());
            return filtered;
        } catch (org.pangrova.security.api.exception.AccessDeniedException | SecurityException authorityFailure) {
            throw authorityFailure;
        } catch (Exception e) {
            IndexEvaluationFailures.propagateIfTerminal(e);
            LOG.warn("event=index_filtering_failed queryId={} error={} action=skip_filtering",
                    queryId, e.getMessage());
            return splits;
        }
    }

    List<ConnectorSplit> filterSelectedSplits(ScanPredicates scan, List<SplitSourceDescriptor> sources,
            List<ConnectorSplit> splits, Map<String, Long> snapshotOverrides,
            QuerySession session, FileGranularity fileGranularity) {
        return filterSelectedSplits(scan, sources, splits, snapshotOverrides, session, fileGranularity, false);
    }

    /** Private qualification path; not enabled by production dispatch before Native acceptance. */
    List<ConnectorSplit> filterSelectedSplits(ScanPredicates scan, List<SplitSourceDescriptor> sources,
            List<ConnectorSplit> splits, Map<String, Long> snapshotOverrides,
            QuerySession session, FileGranularity fileGranularity, boolean compositeTupleQualified) {
        var table = scan.table();
        var predicates = scan.predicates();
        var columns = predicates.stream().map(IndexPredicate::column)
                .distinct().toList();
        var source = sourceForTable(sources, table);
        if (source.isEmpty()) return splits;
        String snapshotToken = selectedSnapshotToken(source.orElseThrow(), snapshotOverrides);
        if (snapshotToken == null) return splits;
        var selected = source.orElseThrow();
        var schemaMatched = metadataStore.findPublishedIndexCandidates(
                        session.tenantId(), table.catalog(), table.schema(), table.table(), snapshotToken, columns)
                .stream()
                .filter(candidate -> !candidate.descriptor().indexType().requiresNativeArtifact()
                        && snapshotToken.equals(candidate.sourceSnapshot())
                        && matchesPublishedFormat(candidate, table.toString(), selected))
                .map(PublishedIndexCandidate::descriptor)
                .filter(index -> matchesSourceSchema(index, selected))
                .toList();
        if (schemaMatched.isEmpty()) return splits;
        var hints = compositeTupleQualified
                ? predicateAnalyzer.analyzeQualifiedComposite(predicates, schemaMatched)
                : predicateAnalyzer.analyze(predicates, schemaMatched);
        if (hints.isEmpty()) return splits;
        var filtered = filterSplitsForTable(splits, table, hints, snapshotToken,
                selected.readBinding().orElseThrow().sourceIdentity(), fileGranularity);
        skipRatioRecorder.record(session.tenantId(), table, columns, splits.size(), filtered.size());
        return filtered;
    }

    private List<ConnectorSplit> filterSplitsForTable(
            List<ConnectorSplit> splits, org.pangrova.connector.api.metadata.table.QualifiedTableName table,
            List<IndexHint> hints, String snapshotToken, String sourceIdentity, FileGranularity fileGranularity) {
        String catalogName = table.catalog();
        // Cached L0 bounds and the path-only L1 evaluators do not yet carry
        // exact selected schema provenance. They cannot authorize SKIP.
        // Keep the separately qualified generation's L2 artifact hints.
        if (fileGranularity == FileGranularity.BYTE_RANGES) {
            return filterByDataObject(splits, table.toString(), files -> splitFilter.filterSplits(
                    files, hints, catalogName, null, snapshotToken, sourceIdentity, Map.of(), 0));
        }
        return splitFilter.filterSplits(splits, hints, catalogName, null, snapshotToken, sourceIdentity, Map.of(), 0);
    }

    /** Evaluates each immutable file once and shares its decision with every physical byte range. */
    static List<ConnectorSplit> filterByDataObject(List<ConnectorSplit> splits, String tableKey,
            UnaryOperator<List<ConnectorSplit>> filter) {
        boolean hasByteRanges = splits.stream().anyMatch(split ->
                split instanceof CanonicalConnectorSplit canonical && canonical.toDataSplit().getStartOffset() > 0);
        if (!hasByteRanges) return filter.apply(splits);

        Map<IndexFile, ConnectorSplit> firstByFile = new HashMap<>();
        Map<ConnectorSplit, ConnectorSplit> siblings = new IdentityHashMap<>();
        List<ConnectorSplit> representatives = new ArrayList<>(splits.size());
        for (ConnectorSplit split : splits) {
            var file = immutableIndexFile(split, tableKey);
            if (file != null) {
                var first = firstByFile.putIfAbsent(file, split);
                if (first != null) {
                    siblings.put(split, first);
                    continue;
                }
            }
            representatives.add(split);
        }
        if (siblings.isEmpty()) return filter.apply(splits);

        Map<ConnectorSplit, ConnectorSplit> surviving = new IdentityHashMap<>();
        for (var kept : filter.apply(representatives)) {
            ConnectorSplit original = kept instanceof IndexEvaluatedSplit evaluated ? evaluated.unwrap() : kept;
            surviving.put(original, kept);
        }
        List<ConnectorSplit> result = new ArrayList<>(splits.size());
        for (var split : splits) {
            var first = siblings.get(split);
            var kept = surviving.get(first == null ? split : first);
            if (kept != null) {
                result.add(first == null ? kept : replicateEvaluation(split, kept));
            }
        }
        return result;
    }

    private static ConnectorSplit replicateEvaluation(ConnectorSplit sibling, ConnectorSplit representative) {
        return representative instanceof IndexEvaluatedSplit evaluated
                ? new IndexEvaluatedSplit(sibling, evaluated.evalResult()) : sibling;
    }

    private static IndexFile immutableIndexFile(ConnectorSplit split, String tableKey) {
        if (!(split instanceof CanonicalConnectorSplit canonical)) return null;
        var data = canonical.toDataSplit();
        if (!data.hasFileDetail() || !data.getFileDetail().hasIceberg()
                || !IndexSplitSourceProof.matches(data, tableKey, data.getSourceSnapshot())
                || data.getDataObjectId().isBlank()) {
            return null;
        }
        return new IndexFile(data.getSourceSnapshot(), data.getDataObjectId());
    }

    private record IndexFile(String snapshot, String object) {}

    private static Optional<SplitSourceDescriptor> sourceForTable(
            List<SplitSourceDescriptor> sources,
            org.pangrova.connector.api.metadata.table.QualifiedTableName table) {
        var matching = sources.stream()
                .filter(source -> source.catalogName().equals(table.catalog())
                        && source.schemaName().equals(table.schema())
                        && source.tableName().equals(table.table()))
                .toList();
        if (matching.isEmpty()) {
            return Optional.empty();
        }
        var selected = matching.get(0).readBinding().orElse(null);
        if (!supportsSnapshotRead(selected)
                || matching.stream().anyMatch(source -> source.readBinding()
                        .map(other -> !sameSelectedSource(selected, other)).orElse(true))) {
            return Optional.empty();
        }
        return Optional.of(matching.get(0));
    }

    /** Verify a named index against the original physical scan and its selected typed column schema. */
    public static boolean originalPhysicalIndex(org.pangrova.indexing.api.descriptor.IndexDescriptor index,
            List<SplitSourceDescriptor> sources,Map<String,Long> snapshots) {
        var table=new org.pangrova.connector.api.metadata.table.QualifiedTableName(index.catalogName(),index.schemaName(),index.tableName());
        var source=sourceForTable(sources,table);
        return source.filter(s->index.buildSnapshotId().equals(selectedSnapshotToken(s,snapshots)) && matchesSourceSchema(index,s)).isPresent();
    }

    /** Only an independently retained, measured embedding may serve this generated column. */
    public static boolean originalGeneratedVector(org.pangrova.indexing.api.descriptor.IndexDescriptor index,
            List<SplitSourceDescriptor> sources, Map<String, Long> snapshots) {
        if (index.indexType() != org.pangrova.indexing.api.enums.IndexType.VECTOR
                || index.columnNames().size() != 1) return false;
        var table = new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                index.catalogName(), index.schemaName(), index.tableName());
        return sourceForTable(sources, table)
                .filter(s -> index.buildSnapshotId().equals(selectedSnapshotToken(s, snapshots)))
                .filter(s -> matchesSelectedSchema(index, s))
                .flatMap(SplitSourceDescriptor::readBinding)
                .filter(selected -> generatedVectorTarget(selected, index.columnNames().get(0))).isPresent();
    }

    public static boolean generatedVectorTarget(ConnectorReadSelection selected, String column) {
        var definitions = org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec.decode(
                selected.declaration().requireExactDeclaration().properties());
        return definitions.getDefinitionsList().stream()
                .filter(d -> column.equals(d.getTargetColumn()))
                .filter(d -> d.getExecutionMode() == org.pangrova.protocol.v2.ExecutionMode.EXECUTION_MODE_ASYNC)
                .filter(d -> org.pangrova.protocol.capability.CapabilityIdentities.matches(d.getCapability(),
                        org.pangrova.protocol.capability.BuiltInCapabilityCatalog.aiEmbeddingPlanRef()))
                .count() == 1;
    }

    private static boolean matchesSourceSchema(
            org.pangrova.indexing.api.descriptor.IndexDescriptor index,
            SplitSourceDescriptor source) {
        return matchesSelectedSchema(index, source) && source.readBinding().filter(selected ->
                PhysicalIndexColumnAuthority.supports(selected, index.columnNames())).isPresent();
    }

    private static boolean matchesSelectedSchema(
            org.pangrova.indexing.api.descriptor.IndexDescriptor index,
            SplitSourceDescriptor source) {
        if (!org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint.isCurrent(index.sourceSchemaFingerprint())) {
            return false;
        }
        var schema = source.readBinding()
                .flatMap(org.pangrova.connector.api.metadata.table.ConnectorReadSelection::schemaIdentity);
        if (schema.isEmpty()) {
            return false;
        }
        String fingerprint;
        try {
            fingerprint = org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint.of(
                    index.columnNames(), schema.orElseThrow().fields());
        } catch (IllegalArgumentException missing) {
            logSelectedSchemaMismatch(index, source, "indexed_column_missing");
            return false;
        }
        if (fingerprint.equals(index.sourceSchemaFingerprint())) return true;
        logSelectedSchemaMismatch(index, source, "source_schema_mismatch");
        return false;
    }

    private static void logSelectedSchemaMismatch(
            org.pangrova.indexing.api.descriptor.IndexDescriptor index,
            SplitSourceDescriptor source, String reason) {
        // The selected read may be historical, or its captured current declaration
        // may have been superseded since planning. Only live reconciliation can
        // establish a durable descriptor mismatch. This read must simply skip.
        LOG.debug("event=index_selected_schema_mismatch indexId={} table={} reason={} action=skip_index",
                index.indexId(), source.qualifiedName(), reason);
    }

    private static void logFilteringResult(String queryId, int before, int after) {
        int skipped = before - after;
        if (skipped > 0) {
            LOG.info("event=index_split_filtering queryId={} before={} after={} skipped={}",
                    queryId, before, after, skipped);
        }
    }

    static String selectedSnapshotToken(SplitSourceDescriptor source, Map<String, Long> overrides) {
        Long override = overrides == null ? null : overrides.get(source.qualifiedName());
        return selectedSnapshotToken(source.readBinding().orElse(null), override);
    }

    /** The planner resolves this same selected token before any split exists. */
    public static String selectedSnapshotToken(ConnectorReadSelection selected, Long override) {
        if (!supportsSnapshotRead(selected)) return null;
        long snapshot = selected.snapshotId().orElseThrow();
        // The override is only a requested selector, not selected read authority.
        return override == null || override == snapshot ? Long.toString(snapshot) : null;
    }

    private static boolean supportsSnapshotRead(ConnectorReadSelection selected) {
        return selected != null && selected.state() == ReadSnapshotState.SNAPSHOT
                && selected.schemaIdentity().isPresent() && selected.physicalOwner().isPresent()
                && selected.handle().incrementalRange().isEmpty();
    }

    private static boolean sameSelectedSource(ConnectorReadSelection first, ConnectorReadSelection other) {
        return supportsSnapshotRead(other) && first.snapshotId().equals(other.snapshotId())
                && first.sourceIdentity().equals(other.sourceIdentity())
                && first.schemaIdentity().equals(other.schemaIdentity())
                && first.physicalOwner().equals(other.physicalOwner())
                && PhysicalIndexColumnAuthority.sameGeneratedDeclaration(first, other);
    }
}
