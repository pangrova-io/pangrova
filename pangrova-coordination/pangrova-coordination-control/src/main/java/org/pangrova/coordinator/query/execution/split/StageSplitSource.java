package org.pangrova.coordinator.query.execution.split;

import java.util.List;
import java.util.Map;
import org.pangrova.connector.api.enums.FileGranularity;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.planner.analysis.PlanFragment;
import org.pangrova.planner.analysis.SplitSourceDescriptor;

/**
 * Enumerates authenticated live-plan splits, optionally applying safe index pruning.
 * The caller retains the query authority; implementations must validate the pinned
 * read binding and preserve every row that could match the plan. Enumeration failure
 * propagates to the query; it is never converted to an empty successful result.
 * This operation does not own publication readers, dispatch state or task resources.
 */
@FunctionalInterface
public interface StageSplitSource {
    /** The final task plan must be recorded against the owner that prepared this exact split. */
    record SelectedSplit(List<QuerySplit> splits, java.util.function.Consumer<byte[]> bindPlan,
            boolean verifiedEmpty) {
        public SelectedSplit(List<QuerySplit> splits, java.util.function.Consumer<byte[]> bindPlan) {
            this(splits,bindPlan,false);
        }
        public static SelectedSplit empty(java.util.function.Consumer<byte[]> bindPlan) {
            return new SelectedSplit(List.of(),bindPlan,true);
        }
        public SelectedSplit(QuerySplit single, java.util.function.Consumer<byte[]> bindPlan) {
            this(List.of(single), bindPlan);
        }

        public SelectedSplit {
            splits = List.copyOf(splits);
            if (splits.isEmpty()!=verifiedEmpty) throw new IllegalArgumentException("A selected input needs exact physical or empty evidence");
            java.util.Objects.requireNonNull(bindPlan);
        }
    }

    /** A selected physical relation must never fall through to a catalog lookup by name. */
    default SelectedSplit prepareSelected(SplitSourceDescriptor source, QuerySession session) {
        throw new SecurityException("No authority for selected physical reads");
    }

    /** Optional predicates come from the same final live fragment; they grant no lookup or storage right. */
    default SelectedSplit prepareSelected(SplitSourceDescriptor source, QuerySession session,
            java.util.Optional<org.pangrova.planner.analysis.ScanPredicates> predicates) {
        return prepareSelected(source, session);
    }

    /** Frozen dependency graph for a remote producer. A consumer needs every leaf in its ancestry. */
    record ExchangeStage(int producer, Map<Integer, List<Integer>> dependencies) {
        public static ExchangeStage from(int id, org.pangrova.coordinator.query.stage.StageDAG dag) {
            var dependencies = dag.stages().stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                    node -> node.stageId(), node -> dag.edges().getOrDefault(node.stageId(), List.of())));
            return new ExchangeStage(id, dependencies);
        }

        public ExchangeStage {
            dependencies = dependencies.entrySet().stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                    Map.Entry::getKey, edge -> List.copyOf(edge.getValue())));
            long roots = dependencies.values().stream().filter(List::isEmpty).count();
            if (roots < 1 || roots > 16 || producer < 0 || !List.of().equals(dependencies.get(producer))) {
                throw new SecurityException("Expected one bounded remote source per producer");
            }
        }
    }

    /** Use the real DAG, including single-partition leaves. No dynamic pruning enters the signed input. */
    default SelectedSplit prepareRemoteExchange(SplitSourceDescriptor source, QuerySession session,
            java.util.Optional<org.pangrova.planner.analysis.ScanPredicates> predicates, ExchangeStage stage) {
        throw new SecurityException("Remote exchange requires a frozen source graph");
    }

    /** Reopen all original physical members before allocating an exchange scan to producers. */
    default SelectedSplit prepareExchange(SplitSourceDescriptor source, QuerySession session,
            java.util.Optional<org.pangrova.planner.analysis.ScanPredicates> predicates) {
        return prepareSelected(source, session, predicates);
    }

    /** One complete original PK read/write owner. Ordinary reads or writers cannot borrow this selection. */
    default SelectedSplit preparePaimonDelete(SplitSourceDescriptor source, QuerySession session) {
        throw new SecurityException("No original fixed-PK DELETE source");
    }

    default SelectedSplit prepareSelectedMaterialization(SplitSourceDescriptor source, QuerySession session) {
        throw new SecurityException("No original selected materialization INSERT authority");
    }

    /** Two original, separately retained physical roles of a single private interval.
     * No ordinary INSERT/SELECT may invoke this specialization without its original proof. */
    default SelectedSplit prepareIntervalMaterialization(List<SplitSourceDescriptor> sources,QuerySession session){
        throw new SecurityException("No original Materialization interval authority");
    }

    /** A private empty source has no fabricated split. A host must prove the
     * same frozen refresh and current original no-snapshot declaration. */
    default SelectedSplit prepareEmptyMaterialization(SplitSourceDescriptor source, QuerySession session) {
        throw new SecurityException("No original empty materialization INSERT authority");
    }

    /** Accepts a proven empty source under its original query owner, without inventing a split. */
    default void requireSelectedEmpty(SplitSourceDescriptor source, QuerySession session) {
        throw new SecurityException("No authority for selected empty physical reads");
    }

    List<QuerySplit> fetchAndFilterSplits(
            PlanFragment fragment, List<SplitSourceDescriptor> sources, Map<String, Long> snapshotOverrides,
            QuerySession session, FileGranularity fileGranularity);
}
