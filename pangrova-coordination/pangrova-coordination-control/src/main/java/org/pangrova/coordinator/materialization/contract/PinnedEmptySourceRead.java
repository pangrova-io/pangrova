package org.pangrova.coordinator.materialization.contract;

import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.planner.analysis.PlannedQuery;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.materialization.api.exception.MaterializationException;

/** Verifies the original empty input across CTAS derivation and protected INSERT compilation. */
public final class PinnedEmptySourceRead {
    private PinnedEmptySourceRead() {}

    /**
     * Both CTAS schema derivation and the separately compiled protected INSERT must still select
     * the pinned empty state. Split enumeration consumes this immutable binding even if the first
     * commit arrives after validation. Never infer emptiness from a missing split or row count.
     */
    public static void verifyEmptySources(QuerySession session, PlannedQuery plan) {
        var expected = session.sourceSelection().emptySources();
        if (expected.isEmpty()) return;
        var observed = new java.util.HashSet<String>();
        for (var source : plan.splitSources()) {
            String key = PlanningSnapshotSelectors.tableKey(
                    source.catalogName(), source.schemaName(), source.tableName());
            String identity = expected.get(key);
            if (identity == null) continue;
            if (source.relationAuthority().relation().metadataKind().isPresent()
                    || source.readBinding().filter(binding -> binding.state() == ReadSnapshotState.EMPTY
                            && binding.sourceIdentity().equals(identity)).isEmpty()) {
                throw MaterializationException.evidenceMismatch("Empty source selection changed for " + key);
            }
            observed.add(key);
        }
        if (!observed.equals(expected.keySet())) {
            throw MaterializationException.evidenceMismatch("Compiled materialization omitted a pinned empty source");
        }
    }
}
