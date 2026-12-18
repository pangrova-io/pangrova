package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.Checkpoint;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.query.api.session.QuerySession.SnapshotReadFence;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.shuffle.api.ShuffleCommitReceipt;
import org.pangrova.shuffle.api.ShuffleExecutionOwner;
import org.pangrova.shuffle.api.coordinator.RecoverableShuffleControl;
import org.pangrova.shuffle.api.coordinator.RecoveredShuffleRoutes;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;

/** A completed read-only preparation, not a decision to release the drain barrier or dispatch tasks. */
final class LiveQueryResultRecoveryPreparation {
    private LiveQueryResultRecoveryPreparation() { }

    record VerifiedInputs(UnissuedQueryResultFrontier frontier, Map<String, RecoveredShuffleRoutes> routes) {
        VerifiedInputs {
            routes = Map.copyOf(routes);
        }
    }

    static VerifiedInputs prepare(LiveQueryRecoveryAdmission retry, Checkpoint observed,
            AuthorizedStageGraph protectedGraph, SnapshotReadFence exactCurrentInputs,
            Map<String, PolicySnapshot> authorizedPolicies, ShuffleExecutionOwner current,
            RecoverableShuffleControl provider) throws IOException {
        return prepare(retry, observed, protectedGraph, exactCurrentInputs, authorizedPolicies, current,
                provider, null);
    }

    static VerifiedInputs prepare(LiveQueryRecoveryAdmission retry, Checkpoint observed,
            AuthorizedStageGraph protectedGraph, SnapshotReadFence exactCurrentInputs,
            Map<String, PolicySnapshot> authorizedPolicies, ShuffleExecutionOwner current,
            RecoverableShuffleControl provider, ShuffleCommitReceipt sameOwnerCompute) throws IOException {
        var frozen = LiveQueryRecoveryCheckpoint.decode(observed.bytes());
        frozen.requireSameRead(observed.eventId(), exactCurrentInputs, protectedGraph, authorizedPolicies);
        var issuedStages = observed.originalIssuances().stream().map(task -> task.stageId())
                .collect(Collectors.toUnmodifiableSet());
        UnissuedQueryResultFrontier.requireAvailableTerminal(protectedGraph, issuedStages);
        var originalAllocations = new HashMap<String, UnissuedQueryResultFrontier.RegisteredInput>();
        var observations = new HashMap<String, ShuffleCommitReceipt>();
        var routes = new HashMap<String, RecoveredShuffleRoutes>();
        for (var edge : protectedGraph.transfers()) {
            if (edge.downstreamStageId() != frozen.resultStage()) continue;
            var sealed = OriginalQueryShuffleReplay.requireFromAdmission(observed, frozen, retry.queryId(), edge);
            var registration = sealed.registration();
            originalAllocations.put(edge.exchangeId(), new UnissuedQueryResultFrontier.RegisteredInput(
                    registration.publication(), registration.producerCount(), registration.producerSetSha256()));
            if (sameOwnerCompute != null) {
                if (!registration.issuingOwner().equals(current)) {
                    throw new IllegalArgumentException("Compute handoff does not belong to this recovery owner");
                }
                sealed.requireRecoveredReceipt(sameOwnerCompute);
                observations.put(edge.exchangeId(), sameOwnerCompute);
            } else {
                observations.put(edge.exchangeId(),
                        OriginalQueryShuffleReplay.observeProvider(sealed, current, provider));
            }
            routes.put(edge.exchangeId(), provider.originalReadRoutes(
                    registration.allocation(), registration.partitionCount()));
        }
        return new VerifiedInputs(UnissuedQueryResultFrontier.require(
                retry, protectedGraph, issuedStages, originalAllocations, observations), routes);
    }
}
