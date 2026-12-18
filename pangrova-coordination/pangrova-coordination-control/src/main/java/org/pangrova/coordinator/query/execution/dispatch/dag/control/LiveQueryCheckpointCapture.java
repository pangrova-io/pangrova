package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.query.execution.split.RetainedScanEvidence;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.analysis.FragmentedPlan;
import org.pangrova.planner.analysis.PlannedQuery;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.enums.StageTerminalPurpose;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.shuffle.api.ShuffleExecutionOwner;
import org.pangrova.shuffle.api.coordinator.ShuffleLifecycleEvidence;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Writes original admission evidence before the ordinary live engine starts physical dispatch. */
public final class LiveQueryCheckpointCapture {
    private LiveQueryCheckpointCapture() { }

    /** Stores a checkpoint only if all sources and the complete protected graph can be frozen. */
    public static Optional<ShuffleLifecycleEvidence> retain(QueryStateMachine state, QuerySession session,
            PlannedQuery protectedQuery,
            FragmentedPlan fragments, SqlCompiler compiler, List<String> preOptNames,
            Map<String, PolicySnapshot> observations, CatalogRegistry catalogs,
            org.pangrova.planner.adaptivequery.AdaptiveQueryConfig optimizer) {
        var admitted = state.liveReadCheckpointPermit();
        var owner = state.journalGrant();
        if (admitted.isEmpty() || owner == null || !owner.executionId().equals(session.queryId())
                || observations.isEmpty() || catalogs == null || !canObserve(session, fragments)) {
            return Optional.empty();
        }
        var permit = admitted.orElseThrow();
        var deployments = new HashMap<String, RetainedCatalogDeployment>();
        byte[] encoded;
        OriginalQueryShuffleEvidence evidence;
        try {
            var inputs = RetainedScanEvidence.captureQueryInput(protectedQuery, compiler, scan ->
                    deployments.computeIfAbsent(scan.catalogName(),
                            name -> RetainedCatalogDeployment.open(catalogs, name, session.tenantId())).fingerprint());
            var graph = AuthorizedStageGraph.compile(
                    fragments, compiler, preOptNames, StageTerminalPurpose.QUERY_RESULT);
            var checkpoint = LiveQueryRecoveryCheckpoint.capture(permit.eventId(), inputs, graph, observations,
                    optimizer);
            var partitions = new HashMap<Integer, Integer>();
            for (var transfer : graph.transfers()) {
                if (partitions.putIfAbsent(transfer.upstreamStageId(), transfer.partitionCount()) != null) {
                    return Optional.empty();
                }
            }
            evidence = new OriginalQueryShuffleEvidence(session.queryId(), checkpoint.graphSha256(),
                    new ShuffleExecutionOwner(owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken()),
                    partitions, new OriginalQueryShuffleJournal(permit.shuffle()));
            encoded = checkpoint.encode();
            deployments.values().forEach(RetainedCatalogDeployment::verifyCurrent);
        } catch (IllegalArgumentException | IllegalStateException unsupported) {
            // Unsupported shapes are still handled by the ordinary, non-recoverable live query lifecycle.
            return Optional.empty();
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot encode exact live query checkpoint", failure);
        }
        if (!permit.freeze().test(encoded)) {
            throw new IllegalStateException("Original live query checkpoint was rejected before Worker issuance");
        }
        return Optional.of(evidence);
    }

    private static boolean canObserve(QuerySession session, FragmentedPlan fragments) {
        return !fragments.transfers().isEmpty() && fragments.runtimeFilters().isEmpty()
                && !session.internalMaterializationExecution() && session.sourceIncrementalRanges().isEmpty()
                && session.snapshotReadFence().isEmpty();
    }

}
