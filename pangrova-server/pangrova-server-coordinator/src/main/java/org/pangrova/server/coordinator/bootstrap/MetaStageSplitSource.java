package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.FileGranularity;
import org.pangrova.coordinator.query.execution.split.QuerySplit;
import org.pangrova.coordinator.query.execution.split.StageSplitSource;
import org.pangrova.planner.analysis.PlanFragment;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryStateMachine;

import java.util.List;
import java.util.Map;
import java.util.function.Function;

/** Stage selection for the dedicated Meta host. An unbound table cannot be resolved by a live name. */
record MetaStageSplitSource(MetaIcebergStageSplits iceberg, Function<String, QueryStateMachine> states)
        implements StageSplitSource {
    @Override
    public List<QuerySplit> fetchAndFilterSplits(PlanFragment fragment, List<SplitSourceDescriptor> sources,
            Map<String, Long> snapshotOverrides, QuerySession session, FileGranularity fileGranularity) {
        if (!sources.isEmpty() || !snapshotOverrides.isEmpty()) {
            throw new SecurityException("Missing authenticated physical source selection");
        }
        return List.of();
    }

    @Override
    public SelectedSplit prepareSelected(SplitSourceDescriptor source, QuerySession session) {
        var state = states.apply(session.queryId());
        var owner = session.queryAuthority().orElseThrow();
        var selected = source.relationAuthority().selected().orElseThrow();
        if (state == null || state.connectorAuthority() != owner || owner.isClosed()
                || !state.hasJournalOwnership() || !state.isOwnedBy(selected.principal())
                || !selected.tenant().equals(session.tenantId())
                || !selected.principal().equals(session.userIdentity().principal())
                || !selected.identity().equals(source.readBinding().orElseThrow()
                        .schemaIdentity().orElseThrow().tableIdentity())) {
            throw new SecurityException("Selected stage lost the original admitted query");
        }
        try (var ignored = owner.enterOperation()) {
            var revision = session.sqlSessionAdmission().map(admitted -> {
                admitted.requireQuery(session);
                return admitted.state().selection();
            });
            var prepared = iceberg.prepare(source, session);
            return new SelectedSplit(prepared.split(), bytes -> {
                if (states.apply(session.queryId()) != state || owner.isClosed() || bytes.length == 0) {
                    throw new SecurityException("Selected stage no longer belongs to this query");
                }
                state.bindSelectedReadPlan(owner, new MetaIcebergReadEvidence(selected, prepared.target(),
                        prepared.input(), Sha256Digests.sha256Hex(bytes), prepared.split().data(), revision));
            });
        }
    }
}
