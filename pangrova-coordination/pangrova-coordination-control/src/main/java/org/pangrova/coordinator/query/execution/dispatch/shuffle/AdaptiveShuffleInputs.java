package org.pangrova.coordinator.query.execution.dispatch.shuffle;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.coordinator.query.stage.Stage;
import org.pangrova.coordinator.query.stage.StageDAG;
import org.pangrova.coordinator.query.stage.StageEdge;
import org.pangrova.coordinator.query.stage.ShuffleInputLayout;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.planner.adaptivequery.AdaptiveQueryConfig;
import org.pangrova.planner.adaptivequery.PartitionCoalescer;
import org.pangrova.planner.analysis.AuthorizedStageGraph.SerializedStage;
import org.pangrova.planner.analysis.PlanFragment.AlignedHashJoin;
import org.pangrova.planner.api.adaptivequery.CoalesceResult;
import org.pangrova.planner.enums.ShuffleType;
import org.pangrova.planner.enums.StagePlanMode;
import org.pangrova.coordinator.generation.template.PersistedStagePlan;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.shuffle.api.ShuffleCommitReceipt;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Selects ranges exclusively from the finalized inputs of a partition-local stage. */
@Internal
public final class AdaptiveShuffleInputs {
    private static final PartitionCoalescer COALESCER = new PartitionCoalescer();

    private final AdaptiveQueryConfig config;

    public AdaptiveShuffleInputs(AdaptiveQueryConfig config) {
        this.config = config;
    }

    public AdaptiveQueryConfig configuredPolicy() {
        return config == null ? AdaptiveQueryConfig.DISABLED : config;
    }

    /**
     * Chooses an adaptive input layout for a consuming stage using committed shuffle receipts.
     *
     * @param stage non-null consuming stage to evaluate
     * @param dag non-null stage graph containing producer stages and exchange edges
     * @return the selected layout, or the default layout when adaptation does not apply
     * @throws IllegalStateException if an eligible input has no required shuffle receipt
     */
    public ShuffleInputLayout select(Stage stage, StageDAG dag) {
        var plan = stage.plan();
        if (config == null || !config.enabled()
                || !plan.taskType().equals("COMPUTE") || plan.parallelism() < 2
                || (plan.stagePlan().mode() != StagePlanMode.LIVE_QUERY
                    && !(plan.stagePlan() instanceof PersistedStagePlan))) {
            return ShuffleInputLayout.DEFAULT;
        }
        var output = dag.findDownstreamEdge(stage.stageId());
        if (output == null || (output.shuffleType() != ShuffleType.HASH
                && output.shuffleType() != ShuffleType.ROUND_ROBIN && output.shuffleType() != ShuffleType.SINGLETON)) {
            return ShuffleInputLayout.DEFAULT;
        }
        var upstream = dag.edges().getOrDefault(stage.stageId(), List.of());
        if (upstream.size() == 1) {
            return ShuffleInputLayout.coalesced(selectSingle(stage, dag, upstream.get(0)));
        }
        return upstream.size() == 2 ? selectJoin(stage, dag, upstream) : ShuffleInputLayout.DEFAULT;
    }

    private CoalesceResult selectSingle(Stage stage, StageDAG dag, int producerId) {
        var producer = dag.findStage(producerId);
        var edge = eligibleInput(stage, dag, producer);
        if (edge == null || !isSafeSingle(stage, edge)) {
            return CoalesceResult.NO_OP;
        }
        return coalesceSingle(producer.requireShuffleReceipt(), edge.partitionCount(), config);
    }

    private ShuffleInputLayout selectJoin(Stage stage, StageDAG dag, List<Integer> upstream) {
        var exchanges = new HashMap<String, List<Integer>>();
        var receipts = new HashMap<String, ShuffleCommitReceipt>();
        for (int producerId : upstream) {
            var producer = dag.findStage(producerId);
            var edge = eligibleInput(stage, dag, producer);
            if (edge == null || exchanges.put(edge.exchangeId(), edge.distributionKeys()) != null) {
                return ShuffleInputLayout.DEFAULT;
            }
            receipts.put(edge.exchangeId(), producer.requireShuffleReceipt());
        }
        int partitions = stage.plan().parallelism();
        if (receipts.values().stream().anyMatch(receipt -> receipt.partitions().size() != partitions)) {
            return ShuffleInputLayout.DEFAULT;
        }
        var stagePlan = stage.plan().stagePlan();
        var proof = stagePlan instanceof PersistedStagePlan persisted
                ? frozenJoinProof(persisted.stage().coalescibleHashInputs(),
                        persisted.stage().splittableHashInputs(), receipts)
                : stagePlan.requireLiveFragment().alignedHashJoin(exchanges, partitions).orElse(null);
        return alignedLayout(proof, receipts, partitions, config, Integer.MAX_VALUE);
    }

    /** Proposes only a physical layout from previously verified immutable inputs; cannot issue or reserve tasks. */
    public static ShuffleInputLayout proposeFromFrozen(SerializedStage compute,
            Map<String, ShuffleCommitReceipt> originalInputs, AdaptiveQueryConfig config) {
        int partitions = compute.parallelism();
        if (config == null || !config.enabled() || partitions < 2 || !"COMPUTE".equals(compute.taskType())
                || !compute.coalescibleHashInputs() || originalInputs.isEmpty() || originalInputs.size() > 2
                || originalInputs.values().stream().anyMatch(receipt -> receipt.partitions().size() != partitions)) {
            return ShuffleInputLayout.DEFAULT;
        }
        if (originalInputs.size() == 1) {
            var coalesced = ShuffleInputLayout.coalesced(
                    coalesceSingle(originalInputs.values().iterator().next(), partitions, config));
            return coalesced.consumers().size() <= QueryStateJournal.MAX_TASK_ISSUANCE_BATCH
                    ? coalesced : ShuffleInputLayout.DEFAULT;
        }
        return alignedLayout(frozenJoinProof(true, compute.splittableHashInputs(), originalInputs),
                originalInputs, partitions, config, QueryStateJournal.MAX_TASK_ISSUANCE_BATCH);
    }

    private static AlignedHashJoin frozenJoinProof(boolean coalescible, List<String> split,
            Map<String, ShuffleCommitReceipt> receipts) {
        if (!coalescible) return null;
        var ordered = receipts.keySet().stream().sorted().toList();
        return new AlignedHashJoin(
                ordered.get(0), ordered.get(1), split.contains(ordered.get(0)), split.contains(ordered.get(1)));
    }

    private static CoalesceResult coalesceSingle(
            ShuffleCommitReceipt receipt, int partitions, AdaptiveQueryConfig config) {
        return COALESCER.evaluate(receipt, partitions, config, CanonicalTaskRequests.MAX_EXTERNAL_PARTITIONS_PER_INPUT);
    }

    private static ShuffleInputLayout alignedLayout(AlignedHashJoin proof, Map<String, ShuffleCommitReceipt> inputs,
            int partitions, AdaptiveQueryConfig config, int maxConsumers) {
        if (proof == null) return ShuffleInputLayout.DEFAULT;
        var left = inputs.get(proof.leftExchangeId());
        var right = inputs.get(proof.rightExchangeId());
        if (left == null || right == null) return ShuffleInputLayout.DEFAULT;
        var coalesced = COALESCER.evaluateAligned(List.of(left, right), partitions, config,
                CanonicalTaskRequests.MAX_EXTERNAL_PARTITIONS_PER_INPUT);
        return SkewedHashJoinInputs.select(proof, left, right, coalesced, config, maxConsumers);
    }

    private static boolean isSafeSingle(Stage stage, StageEdge edge) {
        var plan = stage.plan().stagePlan();
        return plan instanceof PersistedStagePlan persisted ? persisted.stage().coalescibleHashInputs()
                : plan.requireLiveFragment().supportsCoalescedHashInput(edge.exchangeId(), edge.distributionKeys());
    }

    private static StageEdge eligibleInput(Stage consumer, StageDAG dag, Stage producer) {
        if (producer == null || producer.shuffleHandle() == null || !producer.exchangeReadyForConsumers()) {
            return null;
        }
        var edge = dag.findDownstreamEdge(producer.stageId());
        return edge != null && edge.downstreamStageId() == consumer.stageId() && edge.isHashShuffle()
                && edge.requireComplete() && edge.partitionCount() == consumer.plan().parallelism() ? edge : null;
    }
}
