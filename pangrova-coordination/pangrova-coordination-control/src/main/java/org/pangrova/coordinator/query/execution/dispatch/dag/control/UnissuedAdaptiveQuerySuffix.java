package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.ShuffleAttempt;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.analysis.StageTransfer;
import org.pangrova.planner.enums.ShuffleType;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Checks only graph eligibility; does not elect a plan or grant permission to issue a task. */
record UnissuedAdaptiveQuerySuffix(AuthorizedStageGraph.SerializedStage compute,
        AuthorizedStageGraph.SerializedStage output, List<StageTransfer> originalInputs, StageTransfer outputEdge) {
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
        requireAdaptiveCompute(compute);
        return new UnissuedAdaptiveQuerySuffix(compute, output, originalInputs(frozen, issuedStages, compute),
                resultGather(frozen, compute, output));
    }

    private static void requireAdaptiveCompute(AuthorizedStageGraph.SerializedStage compute) {
        if (!"COMPUTE".equals(compute.taskType()) || compute.parallelism() < 2 || !compute.coalescibleHashInputs()
                || !compute.sources().isEmpty() || !compute.serializedPlan().aiInvocationHints().isEmpty()
                || !compute.serializedPlan().retrievalTopKHints().isEmpty()) {
            throw new IllegalArgumentException("Original compute stage is not source-free adaptive SQL");
        }
        UnissuedQueryResultFrontier.requireSourceFreePlan(compute);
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
