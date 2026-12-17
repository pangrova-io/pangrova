package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.Plan;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.analysis.StageTransfer;
import org.pangrova.planner.enums.StageTerminalPurpose;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.shuffle.api.ShuffleCommitReceipt;
import org.pangrova.shuffle.api.ShufflePublication;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Selects a recoverable read-only terminal from original facts; selection itself grants no execution authority. */
record UnissuedQueryResultFrontier(AuthorizedStageGraph.SerializedStage terminal, List<OriginalInput> inputs) {
    UnissuedQueryResultFrontier {
        inputs = List.copyOf(inputs);
    }

    /** Exact allocation and physical writer cohort from registration, not inferred from a returned receipt. */
    record RegisteredInput(ShufflePublication publication, int physicalProducerCount, String producerSetSha256) {
        RegisteredInput {
            Objects.requireNonNull(publication, "publication");
            Sha256Digests.requireSha256(producerSetSha256, "original producer roster");
            if (physicalProducerCount < 1) throw new IllegalArgumentException("No original producers");
        }
    }

    /** Immutable descriptor which the existing Shuffle reader still has to open under its admitted lease. */
    record OriginalInput(StageTransfer edge, ShuffleCommitReceipt receipt) {}

    /**
     * The initial live recovery cohort permits only a never-issued, source-free result stage.
     * The caller must hold the query journal's execution fence while reopening original facts and issuing.
     */
    static UnissuedQueryResultFrontier require(LiveQueryRecoveryAdmission admission, AuthorizedStageGraph frozen,
            Set<Integer> issuedStageIds, Map<String, RegisteredInput> originalAllocations,
            Map<String, ShuffleCommitReceipt> finalizedInputs) {
        var terminal = requireAvailableTerminal(frozen, issuedStageIds);
        var edges = frozen.transfers().stream()
                .filter(edge -> edge.downstreamStageId() == terminal.stageId()).toList();
        if (edges.isEmpty()
                || frozen.transfers().stream().anyMatch(edge -> edge.upstreamStageId() == terminal.stageId())) {
            throw new IllegalStateException("Recovered result must consume original finalized exchanges");
        }
        var inputs = new ArrayList<OriginalInput>(edges.size());
        for (var edge : edges) {
            var registered = originalAllocations.get(edge.exchangeId());
            var actual = finalizedInputs.get(edge.exchangeId());
            requireOriginalInput(admission.queryId(), issuedStageIds, edge, registered, actual);
            inputs.add(new OriginalInput(edge, actual));
        }
        return new UnissuedQueryResultFrontier(terminal, inputs);
    }

    static AuthorizedStageGraph.SerializedStage requireAvailableTerminal(
            AuthorizedStageGraph frozen, Set<Integer> issuedStageIds) {
        if (frozen.terminalPurpose() != StageTerminalPurpose.QUERY_RESULT) {
            throw new IllegalArgumentException("Recovered output must belong to the original query result");
        }
        var outputs = frozen.stages().stream().filter(stage -> stage.taskType().equals("OUTPUT")).toList();
        if (outputs.size() != 1) throw new IllegalArgumentException("Expected one original query result stage");
        var terminal = outputs.get(0);
        if (issuedStageIds.contains(terminal.stageId()) || !terminal.sources().isEmpty()
                || !terminal.serializedPlan().aiInvocationHints().isEmpty()
                || !terminal.serializedPlan().retrievalTopKHints().isEmpty()) {
            throw new IllegalStateException("Original result was issued or requires live source authority");
        }
        requireSourceFreePlan(terminal);
        return terminal;
    }

    private static void requireOriginalInput(String queryId, Set<Integer> issuedStageIds, StageTransfer edge,
            RegisteredInput registered, ShuffleCommitReceipt actual) {
        if (!edge.requireComplete() || !issuedStageIds.contains(edge.upstreamStageId())
                || registered == null || actual == null
                || !registered.publication().equals(actual.publication())
                || !queryId.equals(actual.publication().queryId())
                || actual.publication().stageId() != edge.upstreamStageId()
                || registered.physicalProducerCount() != actual.producerCount()
                || !registered.producerSetSha256().equals(actual.producerSetSha256())
                || edge.partitionCount() != actual.partitions().size()) {
            throw new IllegalStateException("Recovered result differs from its original finalized producer");
        }
    }

    private static void requireSourceFreePlan(AuthorizedStageGraph.SerializedStage terminal) {
        try {
            var plan = Plan.parseFrom(terminal.serializedPlan().planBytes());
            if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()) {
                throw new IllegalArgumentException("Expected one canonical result root");
            }
            for (var relation : SubstraitRelationLayout.describeTree(plan.getRelations(0).getRoot().getInput())
                    .relations()) {
                if ((relation.hasRead() && !relation.getRead().hasVirtualTable())
                        || relation.hasExtensionSingle() || relation.hasExtensionMulti()
                        || (relation.hasExtensionLeaf() && !relation.getExtensionLeaf().getDetail()
                                .unpack(RelationDetailEnvelope.class).hasExchangeInput())) {
                    throw new IllegalArgumentException("Original result requires a live source or extension");
                }
            }
        } catch (InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Cannot read original query result fragment", failure);
        }
    }

}
