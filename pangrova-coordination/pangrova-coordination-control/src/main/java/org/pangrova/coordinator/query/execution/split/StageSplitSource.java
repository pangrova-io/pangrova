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
    record SelectedSplit(List<QuerySplit> splits, java.util.function.Consumer<byte[]> bindPlan) {
        public SelectedSplit(QuerySplit single, java.util.function.Consumer<byte[]> bindPlan) {
            this(List.of(single), bindPlan);
        }

        public SelectedSplit {
            splits = List.copyOf(splits);
            if (splits.isEmpty()) throw new IllegalArgumentException("A positive selection needs its physical input");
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

    /** Accepts a proven empty source under its original query owner, without inventing a split. */
    default void requireSelectedEmpty(SplitSourceDescriptor source, QuerySession session) {
        throw new SecurityException("No authority for selected empty physical reads");
    }

    List<QuerySplit> fetchAndFilterSplits(
            PlanFragment fragment, List<SplitSourceDescriptor> sources, Map<String, Long> snapshotOverrides,
            QuerySession session, FileGranularity fileGranularity);
}
