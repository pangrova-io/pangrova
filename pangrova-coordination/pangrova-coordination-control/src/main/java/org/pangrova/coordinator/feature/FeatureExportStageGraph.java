package org.pangrova.coordinator.feature;

import org.pangrova.protocol.substrait.IndependentUnionInputs;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.query.execution.split.SplitPlacementWeight;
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
import org.pangrova.protocol.v2.DataSplit;

import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.List;
import java.util.Set;

/** Persists the authorized ordinary graph and exact source allocations, adding only its terminal export sink. */
final class FeatureExportStageGraph {
    private FeatureExportStageGraph() {}

    record Prepared(GenerationStageGraph graph, List<GenerationPage> pages) {}

    /** Frozen stage allocations preserve the compiler's partition counts and exact scan coverage. */
    static final class FixedAllocation {
        private final String graphSha256;
        private final Map<Integer, List<List<GenerationSplit>>> byStage;
        private final String sha256;

        private FixedAllocation(String graphSha256, Map<Integer, List<List<GenerationSplit>>> byStage) {
            this.graphSha256 = graphSha256;
            this.byStage = Map.copyOf(byStage);
            this.sha256 = allocationDigest(graphSha256, byStage);
        }

        String sha256() { return sha256; }

        List<List<GenerationSplit>> pages(int stageId) { return byStage.get(stageId); }

        private void requireFor(AuthorizedStageGraph graph, Map<String, List<GenerationSplit>> sources) {
            if (!Sha256Digests.equalSha256(graphSha256, graph.sha256())) {
                throw new IllegalArgumentException("Feature allocation differs from its authorized stage graph");
            }
            for (var stage : graph.stages()) {
                var allocated = pages(stage.stageId());
                var observed = allocated.stream().flatMap(List::stream).toList();
                var expected = stageSplits(stage, sources);
                if (allocated.size() != stage.parallelism() || observed.size() != expected.size()
                        || !new java.util.HashSet<>(observed).equals(new java.util.HashSet<>(expected))) {
                    throw new IllegalArgumentException("Feature allocation changes stage topology or source coverage");
                }
            }
        }
    }

    private record WeightedSplit(GenerationSplit split, long work) {}

    static FixedAllocation fixedAllocation(AuthorizedStageGraph graph, String sourceId, List<GenerationSplit> splits) {
        return fixedAllocation(graph, Map.of(sourceId, splits));
    }

    /** Retain exact local scan ownership, including a stage that also consumes an exchange. */
    static FixedAllocation fixedAllocation(AuthorizedStageGraph graph, Map<String, List<GenerationSplit>> sources) {
        requireSourceAllocations(graph, sources);
        var stages = new TreeMap<Integer, List<List<GenerationSplit>>>();
        for (var stage : graph.stages()) {
            var weighted = stageSplits(stage, sources).stream()
                    .sorted(Comparator.comparing(GenerationSplit::dataObjectId)
                            .thenComparing(GenerationSplit::splitSha256))
                    .map(split -> new WeightedSplit(split, scanWork(split))).toList();
            var allocated = StageSplitPartitions.partitionSplits(weighted, stage.parallelism(), WeightedSplit::work);
            stages.put(stage.stageId(), allocated.stream()
                    .map(page -> page.stream().map(WeightedSplit::split).toList()).toList());
        }
        return new FixedAllocation(graph.sha256(), stages);
    }

    private static List<GenerationSplit> stageSplits(AuthorizedStageGraph.SerializedStage stage,
            Map<String, List<GenerationSplit>> sources) {
        var ids = stage.sources().stream().map(source -> source.qualifiedName()).distinct().toList();
        // Simultaneous multiple local inputs require their compiled partitioning proof.
        // This fixed allocator must not independently scatter both sides of an unproven join.
        if (ids.size() > 1 && stage.parallelism() != 1) {
            var branches = IndependentUnionInputs.proveAllocation(stage.serializedPlan().planBytes(), Set.copyOf(ids));
            if (branches.isEmpty()) {
                throw new IllegalArgumentException("Several local export inputs require one proven partition");
            }
            // A split belongs to exactly one original branch. Every stage task still evaluates the
            // same protected UNION ALL, with its allocated subset of source-native split descriptors.
            ids = branches.orElseThrow().stream().map(IndependentUnionInputs.Branch::sourceId).toList();
        }
        return ids.stream().flatMap(id -> sources.get(id).stream()).toList();
    }

    private static void requireSourceAllocations(AuthorizedStageGraph graph,
            Map<String, List<GenerationSplit>> sources) {
        if (sources.isEmpty()) throw new IllegalArgumentException("Export source allocation is empty");
        requireAdmitted(graph, sources.keySet());
        var observed = new java.util.HashSet<String>();
        sources.forEach((id, splits) -> {
            for (var split : splits) {
                try {
                    var data = DataSplit.parseFrom(split.canonicalSplitBytes());
                    if (!id.equals(data.getSourceId())) {
                        throw new IllegalArgumentException("Export split differs from its declared source");
                    }
                } catch (InvalidProtocolBufferException failure) {
                    throw new IllegalArgumentException("Export split lacks canonical scan bytes", failure);
                }
                if (!observed.add(split.canonicalSplitBase64())) {
                    throw new IllegalArgumentException("Feature export repeats a canonical source split");
                }
            }
        });
    }

    private static long scanWork(GenerationSplit split) {
        try {
            var data = DataSplit.parseFrom(split.canonicalSplitBytes());
            if (data.getLength() < 0) {
                throw new IllegalArgumentException("Feature source split size is outside the signed byte budget");
            }
            return SplitPlacementWeight.forBoundSplit(data);
        } catch (InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Feature source split lacks canonical scan bytes", invalid);
        }
    }

    private static String allocationDigest(String graphSha256, Map<Integer, List<List<GenerationSplit>>> byStage) {
        MessageDigest digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "feature-export-fixed-allocation-v1");
        Sha256Digests.updateUtf8Frame(digest, graphSha256);
        Sha256Digests.updateUtf8Frame(digest, Integer.toString(byStage.size()));
        new TreeMap<>(byStage).forEach((stageId, pages) -> {
            Sha256Digests.updateUtf8Frame(digest, Integer.toString(stageId));
            Sha256Digests.updateUtf8Frame(digest, Integer.toString(pages.size()));
            for (var page : pages) {
                Sha256Digests.updateUtf8Frame(digest, Integer.toString(page.size()));
                for (var split : page) {
                    Sha256Digests.updateUtf8Frame(digest, split.dataObjectId());
                    Sha256Digests.updateUtf8Frame(digest, split.splitSha256());
                }
            }
        });
        return HexFormat.of().formatHex(digest.digest());
    }

    static Prepared prepare(AuthorizedStageGraph graph, String jobId, String sourceId,
            List<GenerationSplit> splits, OperatorBinding sink, int maxAttempts,
            Optional<TrainingExportPartitionPlanner.Allocation> independentAllocation) {
        return prepare(graph, jobId, sourceId, splits, sink, maxAttempts, independentAllocation, Optional.empty());
    }

    static Prepared prepare(AuthorizedStageGraph graph, String jobId, String sourceId,
            List<GenerationSplit> splits, OperatorBinding sink, int maxAttempts,
            Optional<TrainingExportPartitionPlanner.Allocation> independentAllocation,
            Optional<FixedAllocation> fixedAllocation) {
        return prepare(graph, jobId, Map.of(sourceId, splits), sink, maxAttempts,
                independentAllocation, fixedAllocation);
    }

    static Prepared prepare(AuthorizedStageGraph graph, String jobId, Map<String, List<GenerationSplit>> sources,
            OperatorBinding sink, int maxAttempts,
            Optional<TrainingExportPartitionPlanner.Allocation> independentAllocation,
            Optional<FixedAllocation> fixedAllocation) {
        return prepare(graph, jobId, sources, sink, maxAttempts, independentAllocation, fixedAllocation, 0);
    }

    static Prepared prepare(AuthorizedStageGraph graph, String jobId, Map<String, List<GenerationSplit>> sources,
            OperatorBinding sink, int maxAttempts,
            Optional<TrainingExportPartitionPlanner.Allocation> independentAllocation,
            Optional<FixedAllocation> fixedAllocation, long retainedComputeSourceReadBytesPerTask) {
        requirePhysicalGeneratedInputs(graph);
        requireSourceAllocations(graph, sources);
        if (retainedComputeSourceReadBytesPerTask < 0) {
            throw new IllegalArgumentException("Negative source read budget");
        }
        if (independentAllocation.isPresent() && fixedAllocation.isPresent()) {
            throw new IllegalArgumentException("An export cannot use two partition allocation contracts");
        }
        fixedAllocation.ifPresent(allocation -> allocation.requireFor(graph, sources));
        independentAllocation.ifPresent(allocation -> {
            if (sources.size() != 1 || graph.stages().size() != 1 || !graph.transfers().isEmpty()) {
                throw new IllegalArgumentException(
                        "Independent Training Dataset partitions cannot change a shuffle topology");
            }
            var allocated = allocation.pages().stream().flatMap(List::stream).toList();
            var splits = stageSplits(graph.stages().get(0), sources);
            if (allocated.size() != splits.size() || !new java.util.HashSet<>(allocated)
                    .equals(new java.util.HashSet<>(splits))) {
                throw new IllegalArgumentException("Independent Training Dataset allocation changes source coverage");
            }
        });
        var stages = new ArrayList<GenerationStageGraph.StagePlan>();
        var pages = new ArrayList<GenerationPage>();
        var frozen = independentAllocation.isPresent() ? null
                : fixedAllocation.orElseGet(() -> fixedAllocation(graph, sources));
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
            var frozenStage = GenerationStageGraph.StagePlan.of(stage.stageId(), parallelism, kind, plan,
                    GenerationStageTemplateCodec.freeze(bound, List.of()),
                    stage.sources().stream().map(source -> source.qualifiedName()).toList(),
                    stage.outputNames(), terminal, stage.coalescibleHashInputs(), stage.splittableHashInputs());
            if (!terminal && !stage.sources().isEmpty()) {
                frozenStage = frozenStage.withExactSourceReadBytesPerTask(retainedComputeSourceReadBytesPerTask);
            }
            stages.add(frozenStage);
            var allocations = independentAllocation.map(TrainingExportPartitionPlanner.Allocation::pages)
                    .orElseGet(() -> frozen.pages(stage.stageId()));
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

    /**
     * Until the durable export owns an actual retained generated-publication input, an ASYNC
     * virtual column must not be exported as the underlying physical placeholder.
     */
    private static void requirePhysicalGeneratedInputs(AuthorizedStageGraph graph) {
        for (var stage : graph.stages()) {
            var deferred = new java.util.HashMap<List<String>, Set<String>>();
            for (var source : stage.sources()) {
                if (source.readBinding().isEmpty()) continue;
                var declaration = source.readBinding().orElseThrow().declaration().requireExactDeclaration();
                var definitions = org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec.decode(
                        declaration.properties());
                var columns = definitions.getDefinitionsList().stream().filter(definition ->
                        definition.getExecutionMode() == org.pangrova.protocol.v2.ExecutionMode.EXECUTION_MODE_ASYNC)
                        .map(org.pangrova.protocol.v2.GeneratedColumnDefinition::getTargetColumn)
                        .collect(java.util.stream.Collectors.toUnmodifiableSet());
                var table = List.of(source.catalogName(), source.schemaName(), source.tableName());
                var existing = deferred.putIfAbsent(table, columns);
                if (existing != null && !existing.equals(columns)) {
                    throw new IllegalArgumentException("Durable export has conflicting generated declarations");
                }
            }
            if (deferred.values().stream().allMatch(Set::isEmpty)) continue;
            try {
                var plan = org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(stage.serializedPlan().planBytes());
                org.pangrova.protocol.generation.GeneratedValuesOverlayPlanBinder.resolve(plan, reads -> {
                    for (var site : reads) {
                        var columns = deferred.get(site.read().getNamedTable().getNamesList());
                        if (columns != null && columns.stream().anyMatch(site::usesColumn)) {
                            throw new IllegalArgumentException(
                                    "Durable export requires its retained generated-value publication for ASYNC input");
                        }
                    }
                    return List.of();
                });
            } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                throw new IllegalArgumentException("Durable export has invalid generated-column scan plan", malformed);
            }
        }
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
        requirePhysicalGeneratedInputs(graph);
        if (!observed.equals(sourceIds)) {
            throw new IllegalArgumentException("Protected Dataset stage graph omits an enrolled source");
        }
    }
}
