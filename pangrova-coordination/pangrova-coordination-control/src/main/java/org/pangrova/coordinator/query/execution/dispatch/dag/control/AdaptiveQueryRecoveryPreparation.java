package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.pangrova.coordinator.query.execution.dispatch.shuffle.AdaptiveShuffleInputs;
import org.pangrova.coordinator.query.execution.dispatch.shuffle.ExchangeSourceBuilder;
import org.pangrova.coordinator.query.stage.ShuffleInputLayout;
import org.pangrova.persistence.query.api.enums.RecoveredTaskDrainOutcome;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.Checkpoint;
import org.pangrova.planner.adaptivequery.AdaptiveQueryConfig;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.analysis.StageTransfer;
import org.pangrova.query.api.session.QuerySession.SnapshotReadFence;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.shuffle.api.ShuffleCommitReceipt;
import org.pangrova.shuffle.api.ShuffleExecutionOwner;
import org.pangrova.shuffle.api.coordinator.RecoverableShuffleControl;
import org.pangrova.shuffle.api.coordinator.RecoveredShuffleRoutes;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

/** Opens the original immutable predecessor receipts for a candidate; does not register or reserve anything. */
final class AdaptiveQueryRecoveryPreparation {
    private AdaptiveQueryRecoveryPreparation() { }

    record Input(StageTransfer edge, ShuffleCommitReceipt publication, RecoveredShuffleRoutes routes,
            String originalContentSha256, String originalWireSha256) {}

    record Observed(UUID admission, String graphSha256, String requestSha256, String queryId,
            String tenant, AdaptiveQueryConfig frozenPolicy, UnissuedAdaptiveQuerySuffix suffix, List<Input> inputs) {
        Observed {
            inputs = List.copyOf(inputs);
        }

        /** Reopens exactly the observed provider routes, not routes supplied by the stored layout. */
        List<List<org.pangrova.protocol.v2.ExchangeInputBinding>> bindInputs(AdaptiveComputeLayoutDecision decision,
                AdaptiveQueryConfig authorizedPolicy, ShuffleExecutionOwner successor) throws IOException {
            decision.requireSameObservation(this, authorizedPolicy);
            var owner = org.pangrova.protocol.v2.ExecutionOwnerIdentity.newBuilder()
                    .setOwnerId(successor.ownerId()).setOwnerIncarnation(successor.ownerIncarnation())
                    .setFencingToken(successor.fencingToken()).build();
            var layout = decision.inputLayout();
            var byExchange = inputs.stream().map(input -> {
                var edge = input.edge();
                var stageEdge = new org.pangrova.coordinator.query.stage.StageEdge(edge.upstreamStageId(),
                        edge.downstreamStageId(), edge.shuffleType(), edge.distributionKeys(), edge.exchangeId(),
                        edge.partitionCount(), edge.batchSerde(), edge.requireComplete());
                return ExchangeSourceBuilder.recoveredAdaptivePartitions(
                        input.publication(), stageEdge, owner, input.routes(), layout);
            }).toList();
            return java.util.stream.IntStream.range(0, layout.consumers().size())
                    .mapToObj(task -> byExchange.stream().map(parts -> parts.get(task)).toList()).toList();
        }

        /** Caller provides the applicable optimizer configuration; persistence must still elect this proposal. */
        ShuffleInputLayout proposeLayout(AdaptiveQueryConfig config) {
            var receipts = inputs.stream().collect(Collectors.toUnmodifiableMap(
                    input -> input.edge().exchangeId(), Input::publication));
            if (suffix.fixedTemporalInputs()) {
                // Reissue only untouched original buckets. Coalescing can increase the charged
                // ASOF per-task input past its admitted limit and skew splitting breaks group ownership.
                int count = suffix.compute().parallelism();
                if (receipts.size() != 2 || receipts.values().stream()
                        .anyMatch(receipt -> receipt.partitions().size() != count)) {
                    throw new IllegalArgumentException(
                            "Temporal recovery requires both original complete bucket receipts");
                }
                var consumers = new ArrayList<ShuffleInputLayout.Consumer>(count);
                for (int partition = 0; partition < count; partition++) {
                    long bytes = 0;
                    for (var receipt : receipts.values()) {
                        var original = receipt.partitions().get(partition);
                        if (original == null) throw new IllegalArgumentException("Missing original temporal bucket");
                        bytes = Math.addExact(bytes, original.bytes());
                    }
                    consumers.add(new ShuffleInputLayout.Consumer(
                            new org.pangrova.planner.api.adaptivequery.PartitionGroup(
                            partition, partition + 1, bytes), Map.of()));
                }
                return new ShuffleInputLayout(count, consumers);
            }
            return AdaptiveShuffleInputs.proposeFromFrozen(suffix.compute(), receipts, config);
        }
    }

    static Observed observe(LiveQueryRecoveryAdmission retry, Checkpoint observation, AuthorizedStageGraph graph,
            SnapshotReadFence exactInputs, Map<String, PolicySnapshot> policies, ShuffleExecutionOwner successor,
            RecoverableShuffleControl provider) throws IOException {
        if (observation.observedDrain() != RecoveredTaskDrainOutcome.CONFIRMED) {
            throw new IllegalStateException("Original task exits are not confirmed before adaptive recovery");
        }
        var original = LiveQueryRecoveryCheckpoint.decode(observation.bytes());
        original.requireSameRead(observation.eventId(), exactInputs, graph, policies);
        var issued = observation.originalIssuances().stream().map(task -> task.stageId())
                .collect(Collectors.toUnmodifiableSet());
        var suffix = UnissuedAdaptiveQuerySuffix.select(graph, issued);
        suffix.requireNoOutgoingAllocation(observation.shuffle().keySet());

        // Assess all immutable ledger proofs before beginning a provider read, including both sides of a join.
        var witnesses = new ArrayList<LiveQueryShuffleWitness.CommittedOriginal>(suffix.originalInputs().size());
        for (var edge : suffix.originalInputs()) {
            var producer = OriginalQueryIssuedProducers.require(
                    retry.queryId(), edge.upstreamStageId(), observation.originalIssuances());
            if (producer.owner().fencingToken() >= successor.fencingToken()) {
                throw new IllegalStateException("Adaptive recovery must follow its original Shuffle issuing fence");
            }
            witnesses.add(OriginalQueryShuffleReplay.require(observation, original, retry.queryId(),
                    producer, edge.partitionCount()));
        }

        var inputs = new ArrayList<Input>(witnesses.size());
        for (int i = 0; i < witnesses.size(); i++) {
            var witness = witnesses.get(i);
            var registration = witness.registration();
            var receipt = OriginalQueryShuffleReplay.observeProvider(witness, successor, provider);
            var routes = provider.originalReadRoutes(registration.allocation(), registration.partitionCount());
            inputs.add(new Input(suffix.originalInputs().get(i), receipt, routes,
                    witness.contentSha256(), witness.wireSha256()));
        }
        return new Observed(original.admissionEvent(), original.graphSha256(), retry.requestFingerprint(),
                retry.queryId(), retry.tenant(), original.adaptivePolicy(), suffix, inputs);
    }
}
