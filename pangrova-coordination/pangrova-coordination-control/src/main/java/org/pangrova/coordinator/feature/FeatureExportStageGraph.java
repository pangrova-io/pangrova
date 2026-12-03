package org.pangrova.coordinator.feature;

import org.pangrova.generation.api.enums.GenerationExchangeDistribution;

import org.pangrova.planner.enums.StageTerminalPurpose;
import org.pangrova.generation.api.enums.GenerationGraphPurpose;
import org.pangrova.generation.execution.template.GenerationStageTemplateCodec;
import org.pangrova.coordinator.query.execution.dispatch.dag.binding.StageSplitPartitions;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.api.graph.GenerationStageGraph;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.generation.TabularExportPlanBuilder;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.OperatorBinding;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/** Persists the authorized ordinary graph and exact source allocations, adding only its terminal export sink. */
final class FeatureExportStageGraph {
    private FeatureExportStageGraph() {}

    record Prepared(GenerationStageGraph graph, List<GenerationPage> pages) {}

    static Prepared prepare(AuthorizedStageGraph graph, String jobId, String sourceId,
            List<GenerationSplit> splits, OperatorBinding sink, int maxAttempts,
            java.util.Optional<TrainingExportPartitionPlanner.Allocation> independentAllocation) {
        requireAdmitted(graph, sourceId);
        if (splits.stream().map(GenerationSplit::canonicalSplitBase64).distinct().count() != splits.size()) {
            throw new IllegalArgumentException("Feature export repeats a canonical source split");
        }
        independentAllocation.ifPresent(allocation -> {
            if (graph.stages().size() != 1 || !graph.transfers().isEmpty()) {
                throw new IllegalArgumentException(
                        "Independent Training Dataset partitions cannot change a shuffle topology");
            }
            var allocated = allocation.pages().stream().flatMap(List::stream).toList();
            if (allocated.size() != splits.size() || !new java.util.HashSet<>(allocated)
                    .equals(new java.util.HashSet<>(splits))) {
                throw new IllegalArgumentException("Independent Training Dataset allocation changes source coverage");
            }
        });
        var stages = new ArrayList<GenerationStageGraph.StagePlan>();
        var pages = new ArrayList<GenerationPage>();
        var consumers = graph.transfers().stream().map(transfer -> transfer.downstreamStageId())
                .collect(java.util.stream.Collectors.toSet());
        for (var stage : topologicalStages(graph)) {
            boolean terminal = "OUTPUT".equals(stage.taskType());
            if (terminal && sink.getOutputArtifact().hasTabularOutputSchema()) {
                requireTrainingSchema(stage, sink);
            }
            var plan = terminal ? TabularExportPlanBuilder.build(stage.serializedPlan().planBytes()).planBytes()
                    : stage.serializedPlan().planBytes();
            try {
                var root = org.pangrova.protocol.substrait.SubstraitPlanCodec
                        .parse(plan).getRelations(0).getRoot();
                SubstraitRelationLayout.rootSchema(root);
            } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
                throw new IllegalArgumentException("Feature export stage " + stage.stageId()
                        + " has an invalid Substrait plan", failure);
            } catch (IllegalArgumentException failure) {
                throw new IllegalArgumentException("Feature export stage " + stage.stageId()
                        + " has an invalid canonical schema: " + failure.getMessage(), failure);
            }
            var bound = new BoundExecutionPlan(plan, terminal ? List.of(sink) : List.of());
            var kind = terminal ? GenerationPageKind.RELATIONAL_PARTITION : GenerationPageKind.RELATIONAL_COMPUTE;
            int parallelism = independentAllocation.map(value -> value.pages().size()).orElse(stage.parallelism());
            stages.add(GenerationStageGraph.StagePlan.of(stage.stageId(), parallelism, kind, plan,
                    GenerationStageTemplateCodec.freeze(bound, List.of()),
                    stage.sources().stream().map(source -> source.qualifiedName()).toList(),
                    stage.outputNames(), terminal, stage.coalescibleHashInputs(), stage.splittableHashInputs()));
            var allocations = independentAllocation.map(TrainingExportPartitionPlanner.Allocation::pages)
                    .orElseGet(() -> allocate(stage.parallelism(),
                            consumers.contains(stage.stageId()) ? List.of() : splits));
            pages.addAll(pages(stage.stageId(), jobId, allocations, kind, maxAttempts, pages.size()));
        }
        var edges = graph.transfers().stream().map(edge -> new GenerationStageGraph.Exchange(edge.exchangeId(),
                edge.upstreamStageId(), edge.downstreamStageId(),
                GenerationExchangeDistribution.valueOf(edge.shuffleType().name()), edge.distributionKeys(),
                edge.partitionCount(), edge.batchSerde().name(), edge.requireComplete())).toList();
        return new Prepared(new GenerationStageGraph(GenerationStageGraph.FORMAT_VERSION,
                GenerationGraphPurpose.RELATIONAL_EXPORT, stages, edges, List.of()), List.copyOf(pages));
    }

    private static void requireTrainingSchema(AuthorizedStageGraph.SerializedStage stage, OperatorBinding sink) {
        try {
            var plan = org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(stage.serializedPlan().planBytes());
            if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()
                    || !SubstraitRelationLayout.rootSchema(plan.getRelations(0).getRoot())
                            .equals(sink.getOutputArtifact().getTabularOutputSchema())) {
                throw new IllegalArgumentException(
                        "Training terminal fragment differs from its frozen physical schema");
            }
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Training terminal fragment schema is invalid", failure);
        }
    }

    private static List<AuthorizedStageGraph.SerializedStage> topologicalStages(AuthorizedStageGraph graph) {
        var stages = graph.stages().stream().collect(java.util.stream.Collectors.toMap(
                AuthorizedStageGraph.SerializedStage::stageId, java.util.function.Function.identity()));
        var inDegree = new java.util.HashMap<Integer, Integer>();
        var downstream = new java.util.HashMap<Integer, List<Integer>>();
        stages.keySet().forEach(id -> inDegree.put(id, 0));
        for (var transfer : graph.transfers()) {
            inDegree.compute(transfer.downstreamStageId(), (id, count) -> count + 1);
            downstream.computeIfAbsent(transfer.upstreamStageId(), id -> new ArrayList<>())
                    .add(transfer.downstreamStageId());
        }
        var ready = new java.util.TreeSet<Integer>();
        inDegree.forEach((id, count) -> { if (count == 0) ready.add(id); });
        var ordered = new ArrayList<AuthorizedStageGraph.SerializedStage>();
        while (!ready.isEmpty()) {
            int id = ready.pollFirst();
            ordered.add(stages.get(id));
            for (int target : downstream.getOrDefault(id, List.of())) {
                if (inDegree.compute(target, (key, count) -> count - 1) == 0) ready.add(target);
            }
        }
        if (ordered.size() != stages.size()) throw new IllegalArgumentException("Feature stage graph contains a cycle");
        return List.copyOf(ordered);
    }

    private static List<List<GenerationSplit>> allocate(int parallelism, List<GenerationSplit> splits) {
        return splits.isEmpty()
                ? java.util.Collections.nCopies(parallelism, List.<GenerationSplit>of())
                : StageSplitPartitions.partitionSplits(splits, parallelism, ignored -> 1L);
    }

    private static List<GenerationPage> pages(int stageId, String job, List<List<GenerationSplit>> allocations,
            GenerationPageKind kind, int maxAttempts, int ordinalBase) {
        var result = new ArrayList<GenerationPage>(allocations.size());
        for (int partition = 0; partition < allocations.size(); partition++) {
            result.add(new GenerationPage(job, pageId(job, stageId, partition),
                    stageId, partition, Math.addExact(ordinalBase, partition), kind,
                    allocations.get(partition), List.of(), maxAttempts));
        }
        return List.copyOf(result);
    }

    private static String pageId(String job, int stage, int partition) {
        return job + ":stage:" + stage + ":partition:" + partition;
    }

    static void requireAdmitted(AuthorizedStageGraph graph, String sourceId) {
        requireAdmitted(graph, Set.of(sourceId));
    }

    static void requireAdmitted(AuthorizedStageGraph graph, Set<String> sourceIds) {
        if (graph.terminalPurpose() != StageTerminalPurpose.RELATIONAL_EXPORT) {
            throw new IllegalArgumentException(
                    "Feature materialization requires the protected export-purpose stage graph");
        }
        var observed = new java.util.HashSet<String>();
        for (var stage : graph.stages()) {
            if (!stage.serializedPlan().aiInvocationHints().isEmpty()
                    || !stage.serializedPlan().retrievalTopKHints().isEmpty()
                    || !stage.resultColumnModels().isEmpty()) {
                throw new IllegalArgumentException(
                        "Feature model/retrieval stages require actual frozen current model bindings");
            }
            if (stage.sources().stream().anyMatch(source -> !sourceIds.contains(source.qualifiedName()))) {
                throw new IllegalArgumentException(
                        "Feature stage source differs from its exact authenticated snapshot");
            }
            stage.sources().forEach(source -> observed.add(source.qualifiedName()));
        }
        if (sourceIds.size() > 1 && !observed.equals(sourceIds)) {
            throw new IllegalArgumentException("Protected Dataset stage graph omits an enrolled source");
        }
    }
}
