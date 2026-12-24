package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.Plan;
import io.substrait.proto.Rel;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.ShuffleAttempt;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.substrait.TemporalResourceAdmission;
import org.pangrova.protocol.v2.ExchangeDistribution;
import org.pangrova.protocol.v2.ExchangeInputDetail;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.analysis.StageTransfer;
import org.pangrova.planner.enums.ShuffleType;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Checks only graph eligibility; does not elect a plan or grant permission to issue a task. */
record UnissuedAdaptiveQuerySuffix(AuthorizedStageGraph.SerializedStage compute,
        AuthorizedStageGraph.SerializedStage output, List<StageTransfer> originalInputs, StageTransfer outputEdge,
        boolean fixedTemporalInputs) {
    UnissuedAdaptiveQuerySuffix {
        originalInputs = List.copyOf(originalInputs);
    }

    /** Even an untouched stage cannot replace a Shuffle allocation already registered under the original owner. */
    void requireNoOutgoingAllocation(Set<ShuffleAttempt> registered) {
        if (registered.stream().anyMatch(attempt -> attempt.stage() == compute.stageId()
                || attempt.stage() == output.stageId())) {
            throw new IllegalStateException("Adaptive recovery may not replace an original outgoing allocation");
        }
    }

    static UnissuedAdaptiveQuerySuffix select(AuthorizedStageGraph frozen, Set<Integer> issuedStages) {
        var output = UnissuedQueryResultFrontier.requireAvailableTerminal(frozen, issuedStages);
        var byId = frozen.stages().stream().map(AuthorizedStageGraph.SerializedStage::stageId)
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
        if (!byId.containsAll(issuedStages)) {
            throw new IllegalArgumentException("An issued stage is outside the original adaptive graph");
        }
        var remaining = frozen.stages().stream().filter(stage -> stage.stageId() != output.stageId()
                && !issuedStages.contains(stage.stageId())).toList();
        if (remaining.size() != 1) {
            throw new IllegalArgumentException("Adaptive recovery requires exactly one untouched compute stage");
        }
        var compute = remaining.get(0);
        var inputs = originalInputs(frozen, issuedStages, compute);
        boolean temporal = requireExactTemporalCompute(compute, inputs);
        requireAdaptiveCompute(compute, temporal);
        return new UnissuedAdaptiveQuerySuffix(compute, output, inputs,
                resultGather(frozen, compute, output), temporal);
    }

    private static void requireAdaptiveCompute(AuthorizedStageGraph.SerializedStage compute, boolean temporal) {
        if (!"COMPUTE".equals(compute.taskType()) || compute.parallelism() < 2
                || (!temporal && !compute.coalescibleHashInputs())
                || !compute.sources().isEmpty() || !compute.serializedPlan().aiInvocationHints().isEmpty()
                || !compute.serializedPlan().retrievalTopKHints().isEmpty()) {
            throw new IllegalArgumentException("Original compute stage is not source-free adaptive SQL");
        }
        if (!temporal) UnissuedQueryResultFrontier.requireSourceFreePlan(compute);
    }

    /** Never relax the generic result frontier. Only an unissued V2 temporal compute with
     * both original HASH inputs and unchanged bucket roster may borrow the same recovery owner. */
    private static boolean requireExactTemporalCompute(AuthorizedStageGraph.SerializedStage compute,
            List<StageTransfer> inputs) {
        try {
            var plan = Plan.parseFrom(compute.serializedPlan().planBytes());
            var sections = TemporalResourceAdmission.sections(plan);
            if (sections.isEmpty()) return false; // V1 remains subject to the original generic restriction.
            if (sections.size() != 1 || inputs.size() != 2 || compute.coalescibleHashInputs()
                    || !compute.splittableHashInputs().isEmpty()
                    || compute.parallelism()
                            > org.pangrova.persistence.query.api.state.QueryStateJournal.MAX_TASK_ISSUANCE_BATCH
                    || plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()) {
                throw new IllegalArgumentException(
                        "Temporal recovery requires its original bounded unsplit bucket roster");
            }
            var root = plan.getRelations(0).getRoot().getInput();
            var tree = SubstraitRelationLayout.describeTree(root);
            Rel match = null;
            int leaves = 0;
            for (var relation : tree.relations()) {
                if (relation.hasRead() || relation.hasExtensionSingle()) {
                    throw new IllegalArgumentException("Temporal recovery cannot reopen a live source or extension");
                }
                if (relation.hasExtensionMulti()) {
                    var envelope = relation.getExtensionMulti().getDetail().unpack(RelationDetailEnvelope.class);
                    if (match != null || envelope.getSchemaVersion() != 2 || !envelope.hasTemporalMatch()) {
                        throw new IllegalArgumentException("Temporal recovery cannot reopen an unrelated extension");
                    }
                    match = relation;
                }
                if (relation.hasExtensionLeaf()) {
                    exchange(relation);
                    leaves++;
                }
            }
            if (match == null || leaves != 2 || match.getExtensionMulti().getInputsCount() != 2) {
                throw new IllegalArgumentException("Temporal recovery requires both exact source-free exchanges");
            }
            var reference = exchange(match.getExtensionMulti().getInputs(0));
            var observation = exchange(match.getExtensionMulti().getInputs(1));
            if (reference.getExchangeId().equals(observation.getExchangeId())) {
                throw new IllegalArgumentException("Temporal recovery requires two distinct original exchanges");
            }
            var temporal = sections.get(0);
            requireOriginalTemporalEdge(reference, inputs, compute, temporal.getGroupKeysList().stream()
                    .map(key -> key.getReferenceOrdinal()).toList());
            requireOriginalTemporalEdge(observation, inputs, compute, temporal.getGroupKeysList().stream()
                    .map(key -> key.getObservationOrdinal()).toList());
            return true;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Cannot read original temporal compute fragment", malformed);
        }
    }

    private static ExchangeInputDetail exchange(Rel leaf) throws InvalidProtocolBufferException {
        if (!leaf.hasExtensionLeaf()) {
            throw new IllegalArgumentException("Temporal recovery requires direct original exchange leaves");
        }
        var envelope = leaf.getExtensionLeaf().getDetail().unpack(RelationDetailEnvelope.class);
        if (!envelope.hasExchangeInput()) {
            throw new IllegalArgumentException("Temporal recovery cannot reopen an unrelated extension");
        }
        return envelope.getExchangeInput();
    }

    private static void requireOriginalTemporalEdge(ExchangeInputDetail detail, List<StageTransfer> inputs,
            AuthorizedStageGraph.SerializedStage compute, List<Integer> keys) {
        var edge = inputs.stream().filter(value -> value.exchangeId().equals(detail.getExchangeId()))
                .findFirst().orElseThrow(() -> new IllegalArgumentException(
                        "Temporal recovery exchange differs from its original input"));
        if (!detail.getRequireComplete() || detail.getDistribution() != ExchangeDistribution.EXCHANGE_DISTRIBUTION_HASH
                || detail.getPartitionCount() != compute.parallelism()
                || detail.getUpstreamStageId() != edge.upstreamStageId()
                || detail.getDownstreamStageId() != edge.downstreamStageId() || !edge.distributionKeys().equals(keys)) {
            throw new IllegalArgumentException(
                    "Temporal recovery group keys differ from their original complete hash input");
        }
    }

    private static List<StageTransfer> originalInputs(AuthorizedStageGraph frozen, Set<Integer> issuedStages,
            AuthorizedStageGraph.SerializedStage compute) {
        var inputs = frozen.transfers().stream().filter(edge -> edge.downstreamStageId() == compute.stageId()).toList();
        var sourceStages = new HashSet<Integer>();
        if (inputs.isEmpty() || inputs.size() > 2 || inputs.stream().anyMatch(edge ->
                !sourceStages.add(edge.upstreamStageId()) || !issuedStages.contains(edge.upstreamStageId())
                        || !edge.requireComplete() || edge.shuffleType() != ShuffleType.HASH
                        || edge.partitionCount() != compute.parallelism())) {
            throw new IllegalArgumentException("Adaptive recovery requires all original complete hash inputs");
        }
        return inputs;
    }

    private static StageTransfer resultGather(AuthorizedStageGraph frozen,
            AuthorizedStageGraph.SerializedStage compute, AuthorizedStageGraph.SerializedStage output) {
        var terminalTransfers = frozen.transfers().stream().filter(edge ->
                edge.downstreamStageId() == output.stageId() || edge.upstreamStageId() == compute.stageId()).toList();
        if (terminalTransfers.size() != 1) {
            throw new IllegalArgumentException("Adaptive recovery requires one unchanged terminal exchange");
        }
        var edge = terminalTransfers.get(0);
        if (edge.upstreamStageId() != compute.stageId() || edge.downstreamStageId() != output.stageId()
                || !edge.requireComplete() || edge.shuffleType() != ShuffleType.SINGLETON
                || edge.partitionCount() != 1 || output.parallelism() != 1) {
            throw new IllegalArgumentException("Adaptive recovery requires one complete original result gather");
        }
        return edge;
    }
}
