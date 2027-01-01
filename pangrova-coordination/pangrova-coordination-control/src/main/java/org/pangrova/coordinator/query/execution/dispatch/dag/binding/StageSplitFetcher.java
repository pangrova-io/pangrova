package org.pangrova.coordinator.query.execution.dispatch.dag.binding;

import org.pangrova.execution.authority.MaterializationScanScope;
import java.util.Optional;
import org.pangrova.planner.enums.StagePlanMode;
import org.pangrova.coordinator.query.execution.split.QuerySplit;
import org.pangrova.coordinator.indexing.read.OfficialRankedReadPlan;
import org.pangrova.connector.api.enums.FileGranularity;

import java.util.List;
import java.util.Map;
import java.util.LinkedHashMap;

import org.pangrova.coordinator.query.execution.split.StageSplitSource;
import org.pangrova.coordinator.query.execution.split.CatalogStageSplitSource;
import org.pangrova.coordinator.query.execution.split.SplitFetcher;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.coordinator.query.stage.StageNode;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.planner.analysis.PlanSplitSourceExtractor.PreparedSources;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.Domain;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.coordinator.query.execution.dispatch.dag.runtime.BuildFilterGate;
import org.pangrova.planner.analysis.StageRuntimeFilter;
import org.pangrova.query.api.stage.StageCompletionCallback.BuildKeyRange;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Fetches stage splits with snapshot and index-aware query constraints. */
public final class StageSplitFetcher {
    private static final Logger LOG = LoggerFactory.getLogger(StageSplitFetcher.class);
    private final CatalogRegistry catalogRegistry;
    private final StageSplitSource splitSource;

    /** Creates a split fetcher with an optional index-aware source. */
    public StageSplitFetcher(
            CatalogRegistry catalogRegistry,
            StageSplitSource indexAwareSplitFetcher) {
        this.catalogRegistry = catalogRegistry;
        this.splitSource = indexAwareSplitFetcher == null
                ? new CatalogStageSplitSource(catalogRegistry) : indexAwareSplitFetcher;
    }

    /** The enumerated splits and the exact compilation observations that admitted them. */
    public record FetchedSplits(List<QuerySplit> splits, PreparedSources sources, boolean acceptsLateFilter,
            Optional<StageSplitSource.SelectedSplit> selected) {
        public FetchedSplits(List<QuerySplit> splits, PreparedSources sources, boolean acceptsLateFilter) {
            this(splits, sources, acceptsLateFilter, Optional.empty());
        }

        public FetchedSplits {
            splits = List.copyOf(splits);
            java.util.Objects.requireNonNull(sources, "Fetched stage splits require exact source observations");
        }
    }

    /** Fetches a live stage using only its authenticated session, pinned selectors and write mode. */
    public FetchedSplits fetch(
            StageNode plan,
            QuerySession session,
            Map<String, Long> snapshotOverrides,
            String writeMode) {
        return fetch(plan, session, snapshotOverrides, writeMode, null, FileGranularity.WHOLE_OBJECT);
    }

    /** Applies proven probe ranges within the normal authorized catalog enumeration. */
    public FetchedSplits fetch(StageNode plan, QuerySession session,
            Map<String, Long> snapshotOverrides, String writeMode, BuildFilterGate filter,
            FileGranularity fileGranularity) {
        return fetch(plan, session, snapshotOverrides, writeMode, filter, fileGranularity, Optional.empty());
    }

    /** Uses the original retained read scope for an admitted internal materialization, if present. */
    public FetchedSplits fetch(StageNode plan, QuerySession session, Map<String, Long> snapshotOverrides,
            String writeMode, BuildFilterGate filter, FileGranularity fileGranularity,
            Optional<MaterializationScanScope> materialization) {
        return fetch(plan, session, snapshotOverrides, writeMode, filter, fileGranularity,
                materialization, Optional.empty());
    }

    /** Selected remote producers enumerate full objects even for single-partition probe stages. */
    public FetchedSplits fetch(StageNode plan, QuerySession session, Map<String, Long> snapshotOverrides,
            String writeMode, BuildFilterGate filter, FileGranularity fileGranularity,
            Optional<MaterializationScanScope> materialization,
            Optional<org.pangrova.coordinator.query.stage.StageDAG> remote) {
        if (session == null) {
            throw new IllegalStateException("Query session is required for authenticated split lookup");
        }
        if (plan.stagePlan().mode() == StagePlanMode.DURABLE_REPLAY) {
            throw new IllegalStateException(
                    "Durable stage allocations require the current exact persisted partition gate");
        }
        Map<String, Long> overrides = snapshotOverrides == null ? Map.of() : Map.copyOf(snapshotOverrides);
        if (plan.stagePlan() instanceof OfficialRankedReadPlan.LiveStage ranked) {
            if (!overrides.isEmpty() || writeMode != null || filter != null || materialization.isPresent()
                    || fileGranularity != FileGranularity.WHOLE_OBJECT) {
                throw new IllegalStateException("Private ranked read requires all original source objects");
            }
            var sourcePlan = ranked.prepareSources(session);
            var original = SplitFetcher.fetchSplitsWithFilePaths(sourcePlan.descriptors(), catalogRegistry,
                    Map.of(), ranked.requireLiveFragment().queryOutputColumns(), session, fileGranularity);
            sourcePlan.requireCurrent();
            return new FetchedSplits(original, sourcePlan, false);
        }
        var fragment = plan.stagePlan().requireLiveFragment();
        var sourcePlan = fragment.prepareSplitSources();
        var sources = sourcePlan.descriptors();
        if (sources.stream().anyMatch(source -> source.relationAuthority().empty().isPresent())) {
            if (sources.size() != 1 || materialization.isPresent()
                    || writeMode != null && !"INSERT".equals(writeMode) || filter != null
                    || !overrides.isEmpty() || !session.sourceSnapshots().isEmpty()
                    || fileGranularity == null) {
                throw new SecurityException("Selected empty reads require one original unversioned input");
            }
            if ("INSERT".equals(writeMode)) {
                var prepared=splitSource.prepareEmptyMaterialization(sources.get(0),session);
                if (!prepared.verifiedEmpty() || !prepared.splits().isEmpty()) {
                    throw new SecurityException("Changed original empty materialization scope");
                }
                sourcePlan.requireCurrent();
                return new FetchedSplits(List.of(),sourcePlan,false,Optional.of(prepared));
            }
            splitSource.requireSelectedEmpty(sources.get(0),session);
            sourcePlan.requireCurrent();
            return new FetchedSplits(List.of(), sourcePlan, false);
        }
        if (sources.stream().anyMatch(source -> source.relationAuthority().selected().isPresent())) {
            if(sources.size()==2 && sources.stream().allMatch(source->source.relationAuthority().selected().isPresent())
                    && "INSERT".equals(writeMode) && materialization.isEmpty() && filter==null
                    && overrides.isEmpty() && session.sourceSnapshots().isEmpty() && fileGranularity==FileGranularity.WHOLE_OBJECT){
                var interval=splitSource.prepareIntervalMaterialization(sources,session);
                if(interval.verifiedEmpty())throw new SecurityException("Missing two original positive interval roles");
                sourcePlan.requireCurrent();
                return new FetchedSplits(interval.splits(),sourcePlan,false,Optional.of(interval));
            }
            if (sources.size()==1 && ("DELETE".equals(writeMode) || "MERGE".equals(writeMode)) && materialization.isEmpty() && filter==null
                    && overrides.isEmpty() && session.sourceSnapshots().isEmpty() && fileGranularity==FileGranularity.WHOLE_OBJECT
                    && "PAIMON".equals(sources.get(0).relationAuthority().selected().orElseThrow().identity().format())) {
                var admitted=splitSource.preparePaimonDelete(sources.get(0),session);
                if (admitted.verifiedEmpty() || admitted.splits().isEmpty()) throw new SecurityException("Missing pinned Paimon inputs");
                sourcePlan.requireCurrent();
                return new FetchedSplits(admitted.splits(),sourcePlan,false,Optional.of(admitted));
            }
            if (sources.size() != 1 || materialization.isPresent()
                    || writeMode != null && !"INSERT".equals(writeMode) || filter != null
                    || !overrides.equals(session.sourceSnapshots()) || fileGranularity == null) {
                throw new SecurityException("Selected table reads require one exact whole-file source");
            }
            StageSplitSource.SelectedSplit prepared;
            if (remote.isPresent()) {
                prepared = splitSource.prepareRemoteExchange(sources.get(0), session, fragment.singleScanPredicates(),
                        StageSplitSource.ExchangeStage.from(plan.stageId(), remote.orElseThrow()));
            } else if ("INSERT".equals(writeMode)) {
                prepared = splitSource.prepareSelectedMaterialization(sources.get(0), session);
            } else if (fileGranularity == FileGranularity.BYTE_RANGES) {
                prepared = splitSource.prepareExchange(sources.get(0), session, fragment.singleScanPredicates());
            } else {
                prepared = splitSource.prepareSelected(sources.get(0), session, fragment.singleScanPredicates());
            }
            // BYTE_RANGES denotes consumer capability. A selected Iceberg file remains one whole object
            // even when the exchange has several physical producers.
            if (remote.isPresent() || fileGranularity == FileGranularity.BYTE_RANGES) {
                if (prepared.splits().isEmpty() || prepared.splits().size() > 512) {
                    throw new SecurityException("Missing bounded Iceberg exchange roster");
                }
                var locations = new java.util.HashSet<String>();
                var first = prepared.splits().get(0).data();
                for (var entry : prepared.splits()) {
                    var split = entry.data();
                    if (!split.hasIcebergExactTableRoot() || split.getStartOffset() != 0
                            || !locations.add(split.getOpaqueLocation()) || !split.getCatalog().equals(first.getCatalog())
                            || !split.getSourceId().equals(first.getSourceId())
                            || !split.getIcebergExactTableRoot().equals(first.getIcebergExactTableRoot())
                            || split.getFileDetail().getIceberg().getSnapshotId() != first.getFileDetail().getIceberg().getSnapshotId()
                            || split.getLength() != org.pangrova.protocol.source.ExactSourceReadContract
                                    .require(split).sizeBytes()) {
                        throw new SecurityException("Selected exchange scan lost the complete Iceberg object");
                    }
                }
            }
            sourcePlan.requireCurrent();
            return new FetchedSplits(prepared.splits(), sourcePlan, false, Optional.of(prepared));
        }
        if (materialization.isPresent()) {
            if (!"INSERT".equals(writeMode)) {
                throw new IllegalStateException("Materialization scan scope belongs only to its admitted INSERT");
            }
            return new FetchedSplits(SplitFetcher.fetchAdmittedMaterializationSplits(sources, catalogRegistry,
                    fragment.queryOutputColumns(), session, fileGranularity, materialization.orElseThrow()),
                    sourcePlan, false);
        }
        if ("OVERWRITE".equals(writeMode) || "UPDATE".equals(writeMode)) {
            return new FetchedSplits(fetchWithoutConstraints(
                    sources, fragment.queryOutputColumns(), overrides, session), sourcePlan, false);
        }
        boolean matchingProbe = filter != null && sources.size() == 1
                && matchesProbe(sources.get(0), filter.plan());
        var ranges = matchingProbe ? filter.probeRanges(plan.stageId()) : null;
        if (ranges == null) {
            boolean acceptsLateFilter = matchingProbe && filter.releasedOnTimeout();
            return new FetchedSplits(
                    splitSource.fetchAndFilterSplits(fragment, sources, overrides, session, fileGranularity),
                    sourcePlan, acceptsLateFilter);
        }
        var source = sources.get(0);
        Constraint constraint = ranges.isEmpty() ? Constraint.NONE
                : withBuildRanges(source.constraint(), filter.plan(), ranges);
        var pruned = source.withConstraint(constraint);
        var splits = splitSource.fetchAndFilterSplits(fragment, List.of(pruned), overrides, session, fileGranularity);
        LOG.info("event=runtime_filter_probe_splits queryId={} stageId={} splitCount={} "
                        + "emptyBuild={} afterWaitDeadline={}",
                session.queryId(), plan.stageId(), splits.size(), ranges.isEmpty(), filter.releasedOnTimeout());
        return new FetchedSplits(splits, sourcePlan, false);
    }

    private static boolean matchesProbe(SplitSourceDescriptor source, StageRuntimeFilter filter) {
        var read = source.readBinding().orElse(null);
        var selected = filter.probeRead();
        if (read == null || !read.snapshotId().equals(selected.snapshotId())
                || !read.sourceIdentity().equals(selected.sourceIdentity())
                || !read.schemaIdentity().equals(selected.schemaIdentity())) {
            return false;
        }
        return filter.keys().stream().allMatch(key -> source.tableColumns().contains(key.column())
                && read.schemaIdentity().stream().flatMap(schema -> schema.fields().stream())
                        .anyMatch(column -> column.name().equals(key.column())
                                && column.fieldId().orElse(-1) == key.fieldId()));
    }

    private static Constraint withBuildRanges(
            Constraint original, StageRuntimeFilter filter, Map<Integer, List<BuildKeyRange>> bounds) {
        if (original == Constraint.NONE) return original;
        var domains = new LinkedHashMap<>(original.getDomains());
        for (var key : filter.keys()) {
            var ranges = bounds.get(key.buildOrdinal()).stream().map(range -> new Domain.Range(
                    range.minimum(), range.maximum(), true, true)).toList();
            domains.put(new BuildKeyColumn(key.column()),
                    ranges.size() == 1 ? ranges.get(0) : new Domain.RangeUnion(ranges));
        }
        Map<ColumnHandle, Domain> immutable = java.util.Collections.unmodifiableMap(domains);
        return () -> immutable;
    }

    private record BuildKeyColumn(String columnName) implements ColumnHandle {}

    private List<QuerySplit> fetchWithoutConstraints(List<SplitSourceDescriptor> sources,
            List<String> outputColumns, Map<String, Long> overrides, QuerySession session) {
        List<SplitSourceDescriptor> unpruned = sources.stream()
                .map(source -> source.withConstraint(Constraint.EMPTY))
                .toList();
        return SplitFetcher.fetchSplitsWithFilePaths(
                unpruned, catalogRegistry, overrides, outputColumns, session, FileGranularity.WHOLE_OBJECT);
    }

}
