package org.pangrova.coordinator.feature;

import org.pangrova.protocol.substrait.IndependentUnionInputs;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.query.execution.split.SplitPlacementWeight;
import org.pangrova.generation.api.enums.GenerationExchangeDistribution;

import org.pangrova.planner.enums.StageTerminalPurpose;
import org.pangrova.generation.api.enums.GenerationGraphPurpose;
import org.pangrova.generation.execution.template.GenerationStageTemplateCodec;
import org.pangrova.coordinator.query.execution.dispatch.dag.binding.DAGStagePlanBinder;
import org.pangrova.coordinator.query.execution.dispatch.dag.binding.StageSplitPartitions;
import org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver;
import org.pangrova.planner.api.enums.AiInvocationOperation;
import org.pangrova.planner.api.enums.RetrievalKind;
import org.pangrova.planner.api.retrieval.RetrievalTopKPlanHint;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers;
import org.pangrova.protocol.capability.CapabilityIdentities;
import org.pangrova.protocol.v2.CapabilityRef;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.ScoreDirection;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.protocol.substrait.GeneratedValuesOverlayPlanBinder;
import org.pangrova.protocol.substrait.GeneratedValuesOverlayPlanBinder.ReadOverlay;
import org.pangrova.protocol.v2.ExecutionMode;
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
import java.util.Objects;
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
        return fixedAllocation(graph, sources, false);
    }

    static FixedAllocation fixedAllocation(AuthorizedStageGraph graph, Map<String, List<GenerationSplit>> sources,
            boolean deferGenerated) {
        return fixedAllocation(graph, sources, deferGenerated, Map.of(), List.of());
    }

    /** Freezes the compiler's exact scan allocation under the same owner-verified stage bindings. */
    static FixedAllocation fixedAllocation(AuthorizedStageGraph graph,
            Map<String, List<GenerationSplit>> sources, boolean deferGenerated,
            Map<Integer, BoundExecutionPlan> resolvedStages, List<ModelSnapshot> modelSnapshots) {
        requireSourceAllocations(graph, sources, deferGenerated, resolvedStages, modelSnapshots);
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
            Map<String, List<GenerationSplit>> sources, boolean deferGenerated,
            Map<Integer, BoundExecutionPlan> resolvedStages, List<ModelSnapshot> modelSnapshots) {
        if (sources.isEmpty()) throw new IllegalArgumentException("Export source allocation is empty");
        requireAdmitted(graph, sources.keySet(), deferGenerated, resolvedStages, modelSnapshots);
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

    private static boolean exactSource(GenerationSplit split) {
        try {
            var data = DataSplit.parseFrom(split.canonicalSplitBytes());
            return org.pangrova.protocol.source.ExactSourceReadContract.requiresExactFileReader(data)
                    || org.pangrova.protocol.source.ExactSourceReadContract.requiresRetainedPartitionReader(data);
        } catch (InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Typed source allocation lacks exact canonical split bytes", failure);
        }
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
        return prepare(graph, jobId, sources, sink, maxAttempts, independentAllocation, fixedAllocation,
                retainedComputeSourceReadBytesPerTask, Optional.empty());
    }

    static Prepared prepare(AuthorizedStageGraph graph, String jobId, Map<String, List<GenerationSplit>> sources,
            OperatorBinding sink, int maxAttempts,
            Optional<TrainingExportPartitionPlanner.Allocation> independentAllocation,
            Optional<FixedAllocation> fixedAllocation, long retainedComputeSourceReadBytesPerTask,
            Optional<BoundExecutionPlan> generatedRelational) {
        return prepare(graph, jobId, sources, sink, maxAttempts, independentAllocation, fixedAllocation,
                retainedComputeSourceReadBytesPerTask, generatedRelational, Map.of(), List.of());
    }

    /**
     * Prepares the original graph using only resolved stage bindings already verified by their
     * model/retrieval owner. Callers without exact frozen bindings leave the map empty and the
     * model/retrieval admission gate remains fail-closed.
     */
    static Prepared prepare(AuthorizedStageGraph graph, String jobId, Map<String, List<GenerationSplit>> sources,
            OperatorBinding sink, int maxAttempts,
            Optional<TrainingExportPartitionPlanner.Allocation> independentAllocation,
            Optional<FixedAllocation> fixedAllocation, long retainedComputeSourceReadBytesPerTask,
            Optional<BoundExecutionPlan> generatedRelational, Map<Integer, BoundExecutionPlan> resolvedStages,
            List<ModelSnapshot> modelSnapshots) {
        Objects.requireNonNull(resolvedStages, "resolvedStages");
        Objects.requireNonNull(modelSnapshots, "modelSnapshots");
        if (generatedRelational.isEmpty()) requirePhysicalGeneratedInputs(graph);
        else if (sources.size() != 1 || graph.stages().size() != 1 || !graph.transfers().isEmpty()) {
            throw new IllegalArgumentException("Generated export requires one complete independent source stage");
        }
        requireSourceAllocations(graph, sources, generatedRelational.isPresent(), resolvedStages, modelSnapshots);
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
                : fixedAllocation.orElseGet(() -> fixedAllocation(graph, sources, generatedRelational.isPresent(),
                        resolvedStages, modelSnapshots));
        for (var stage : topologicalStages(graph)) {
            boolean terminal = "OUTPUT".equals(stage.taskType());
            var resolved = resolvedStages.get(stage.stageId());
            var bound = exportStagePlan(stage, sink, resolved != null ? resolved
                    : generatedRelational.orElseGet(() ->
                    new BoundExecutionPlan(stage.serializedPlan().planBytes(), List.of())));
            var plan = bound.planBytes();
            var kind = terminal ? GenerationPageKind.RELATIONAL_PARTITION : GenerationPageKind.RELATIONAL_COMPUTE;
            int parallelism = independentAllocation.map(value -> value.pages().size()).orElse(stage.parallelism());
            var frozenStage = GenerationStageGraph.StagePlan.of(stage.stageId(), parallelism, kind, plan,
                    GenerationStageTemplateCodec.freeze(bound, modelSnapshots),
                    stage.sources().stream().map(source -> source.qualifiedName()).toList(),
                    stage.outputNames(), terminal, stage.coalescibleHashInputs(), stage.splittableHashInputs());
            if (!terminal && !stage.sources().isEmpty()) {
                frozenStage = frozenStage.withExactSourceReadBytesPerTask(retainedComputeSourceReadBytesPerTask);
            } else if (terminal && !stage.sources().isEmpty()
                    && sink.getOutputArtifact().getTabularOutputLogicalTypesCount() != 0
                    && stageSplits(stage, sources).stream().anyMatch(FeatureExportStageGraph::exactSource)) {
                // The original terminal read allowance is also the maximum independently reserved
                // physical-source bytes. It cannot be borrowed from generated overlays or sink verification.
                long sourceBudget = sink.getResources().getObjectStoreReadBytes();
                if (sourceBudget <= 0) {
                    throw new IllegalArgumentException("Typed terminal requires its explicit source read allowance");
                }
                frozenStage = frozenStage.withExactSourceReadBytesPerTask(sourceBudget);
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
                GenerationGraphPurpose.RELATIONAL_EXPORT, stages, edges, modelSnapshots), List.copyOf(pages));
    }

    /**
     * Prepares an unsigned generated-value stage using only actual frozen source declarations and the
     * original publication resolver. This is not admission: the durable execution owner must still
     * retain the exact publication before issuing any Worker task.
     */
    static BoundExecutionPlan prepareUnsignedGeneratedStage(AuthorizedStageGraph.SerializedStage stage,
            OperatorBinding sink, String tenant, Map<String, List<DataSplit>> sourceSplits,
            org.pangrova.coordinator.generation.read.DurableGeneratedReads resolver) {
        return exportStagePlan(stage, sink, prepareQualifiedGeneratedRelational(stage, tenant, sourceSplits, resolver));
    }

    static BoundExecutionPlan prepareQualifiedGeneratedRelational(AuthorizedStageGraph.SerializedStage stage,
            String tenant, Map<String, List<DataSplit>> sourceSplits,
            org.pangrova.coordinator.generation.read.DurableGeneratedReads resolver) {
        return prepareQualifiedGeneratedRelational(stage, tenant, sourceSplits, resolver,
                artifact -> (source, bytes) -> {});
    }

    static BoundExecutionPlan prepareQualifiedGeneratedRelational(AuthorizedStageGraph.SerializedStage stage,
            String tenant, Map<String, List<DataSplit>> sourceSplits, org.pangrova.coordinator.generation.read.DurableGeneratedReads resolver,
            java.util.function.Function<org.pangrova.protocol.v2.ArtifactBinding,
                    java.util.function.BiConsumer<String, Long>> budget) {
        var sources = selectedGeneratedSources(stage);
        try {
            var original = org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(stage.serializedPlan().planBytes());
            var relational = GeneratedValuesOverlayPlanBinder.resolve(original, reads ->
                    selectGeneratedStageOverlays(stage.stageId(), tenant, sourceSplits, resolver,
                            sources, reads, budget));
            if (!SubstraitRelationLayout.rootSchema(original.getRelations(0).getRoot()).equals(
                    SubstraitRelationLayout.rootSchema(org.pangrova.protocol.substrait.SubstraitPlanCodec
                            .parse(relational.planBytes()).getRelations(0).getRoot()))) {
                throw new IllegalStateException("Generated overlay changes the original export projection or type");
            }
            return relational;
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Durable generated export has an invalid source plan", failure);
        }
    }

    private static Map<List<String>, org.pangrova.planner.analysis.SplitSourceDescriptor> selectedGeneratedSources(
            AuthorizedStageGraph.SerializedStage stage) {
        var sources = new java.util.HashMap<List<String>, org.pangrova.planner.analysis.SplitSourceDescriptor>();
        for (var source : stage.sources()) {
            var name = List.of(source.catalogName(), source.schemaName(), source.tableName());
            var prior = sources.putIfAbsent(name, source);
            if (prior != null && !prior.readBinding().equals(source.readBinding())) {
                throw new IllegalArgumentException("Durable generated export has conflicting source declarations");
            }
        }
        return Map.copyOf(sources);
    }

    private static List<ReadOverlay> selectGeneratedStageOverlays(int stageId, String tenant,
            Map<String, List<DataSplit>> sourceSplits, org.pangrova.coordinator.generation.read.DurableGeneratedReads resolver,
            Map<List<String>, org.pangrova.planner.analysis.SplitSourceDescriptor> sources,
            List<GeneratedValuesOverlayPlanBinder.ReadSite> reads,
            java.util.function.Function<org.pangrova.protocol.v2.ArtifactBinding,
                    java.util.function.BiConsumer<String, Long>> budget) {
        var overlays = new ArrayList<ReadOverlay>();
        var publications = new java.util.HashMap<GeneratedStageInput,
                GeneratedValueGenerationBindingResolver.ResolvedRead>();
        for (int ordinal = 0; ordinal < reads.size(); ordinal++) {
            var site = reads.get(ordinal);
            var source = sources.get(site.read().getNamedTable().getNamesList());
            if (source == null) {
                throw new IllegalArgumentException("Durable generated stage read lacks its exact selected source");
            }
            var selected = source.readBinding().orElseThrow(() ->
                    new IllegalArgumentException("Durable generated export lacks its selected declaration"));
            var definitions = GeneratedColumnMetadataCodec.decode(
                    selected.declaration().requireExactDeclaration().properties());
            for (var definition : definitions.getDefinitionsList()) {
                if (definition.getExecutionMode() != ExecutionMode.EXECUTION_MODE_ASYNC
                        || !site.usesColumn(definition.getTargetColumn())) continue;
                var input = new GeneratedStageInput(source.qualifiedName(), definition.getTargetColumn());
                var prepared = publications.computeIfAbsent(input, key -> resolveGeneratedStageInput(
                        tenant, key, source, sourceSplits, resolver, budget));
                String node = "generated-export:" + stageId + ":" + ordinal + ":" + input.column();
                var binding = prepared.bind(node).toBuilder().setCapability(
                        org.pangrova.protocol.capability.BuiltInCapabilityCatalog
                                .generatedValuesBackgroundOverlayPlanRef()).build();
                overlays.add(new ReadOverlay(ordinal, site.read().getNamedTable().getNamesList(),
                        input.column(), binding));
            }
        }
        return List.copyOf(overlays);
    }

    private record GeneratedStageInput(String source, String column) {}

    private static GeneratedValueGenerationBindingResolver.ResolvedRead resolveGeneratedStageInput(
            String tenant, GeneratedStageInput key, org.pangrova.planner.analysis.SplitSourceDescriptor source,
            Map<String, List<DataSplit>> sourceSplits, org.pangrova.coordinator.generation.read.DurableGeneratedReads resolver,
            java.util.function.Function<org.pangrova.protocol.v2.ArtifactBinding,
                    java.util.function.BiConsumer<String, Long>> budget) {
        var splits = sourceSplits.get(key.source());
        if (splits == null || splits.isEmpty()) {
            throw new IllegalArgumentException("Durable generated export requires exact source splits");
        }
        String snapshot = splits.get(0).getSourceSnapshot();
        if (splits.stream().anyMatch(split -> !key.source().equals(split.getSourceId())
                || !snapshot.equals(split.getSourceSnapshot()))) {
            throw new IllegalArgumentException("Durable generated export source snapshots differ");
        }
        var prepared = resolver.prepareDurableTemplate(tenant, key.source(), key.column(), snapshot, splits,
                source.readBinding().orElseThrow()).orElseThrow(() ->
                        new IllegalStateException("Durable generated export has no retained publication"));
        resolver.requireDurableOutput(tenant, prepared, splits, budget.apply(prepared.artifact()));
        return prepared;
    }

    private static BoundExecutionPlan exportStagePlan(AuthorizedStageGraph.SerializedStage stage,
            OperatorBinding sink, BoundExecutionPlan relational) {
        boolean terminal = "OUTPUT".equals(stage.taskType());
        if (terminal && sink.getOutputArtifact().hasTabularOutputSchema()) requireTrainingSchema(stage, sink);
        var typed = terminal ? sink.getOutputArtifact().getTabularOutputLogicalTypesList()
                : List.<org.pangrova.protocol.v2.ResultColumnLogicalType>of();
        if (terminal) {
            org.pangrova.protocol.type.TabularVectorSchemaContract.requireSinkRole(sink);
            if (!typed.isEmpty() && !typed.equals(stage.resultColumnTypes())) {
                throw new IllegalArgumentException("Typed export terminal differs from its original compiled columns");
            }
        }
        var plan = terminal ? TabularExportPlanBuilder.build(relational.planBytes(), typed).planBytes()
                : relational.planBytes();
        try {
            var root = org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(plan).getRelations(0).getRoot();
            SubstraitRelationLayout.rootSchema(root);
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Feature export stage " + stage.stageId()
                    + " has an invalid Substrait plan", failure);
        } catch (IllegalArgumentException failure) {
            throw new IllegalArgumentException("Feature export stage " + stage.stageId()
                    + " has an invalid canonical schema: " + failure.getMessage(), failure);
        }
        var bindings = new ArrayList<>(relational.operatorBindings());
        if (terminal) bindings.add(sink);
        // An artifact terminal returns a work report, not the projected source rows.
        // Its typed row contract is carried by the frozen sink binding itself.
        return new BoundExecutionPlan(plan, bindings, typed.isEmpty() ? relational.resultColumnTypes() : List.of());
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

    static List<AuthorizedStageGraph.SerializedStage> topologicalStages(AuthorizedStageGraph graph) {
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
        if (consumesGeneratedInputs(graph)) {
            throw new IllegalArgumentException(
                    "Durable export requires its retained generated-value publication for ASYNC input");
        }
    }

    static boolean consumesGeneratedInputs(AuthorizedStageGraph graph) {
        return !consumedGeneratedColumns(graph).isEmpty();
    }

    /** Only a generated column actually consumed by the original compiled relation may receive a Dataset pin. */
    static Map<List<String>, Set<String>> consumedGeneratedColumns(AuthorizedStageGraph graph) {
        var result = new java.util.HashMap<List<String>, Set<String>>();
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
                org.pangrova.protocol.substrait.GeneratedValuesOverlayPlanBinder.resolve(plan, reads -> {
                    for (var site : reads) {
                        var name=List.copyOf(site.read().getNamedTable().getNamesList());
                        var columns=deferred.get(name);
                        if (columns != null) for (var column : columns) {
                            if (site.usesColumn(column)) result.computeIfAbsent(name,ignored->new java.util.TreeSet<>()).add(column);
                        }
                    }
                    return List.of();
                });
            } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                throw new IllegalArgumentException("Durable export has invalid generated-column scan plan", malformed);
            }
        }
        result.replaceAll((name,columns)->Set.copyOf(columns));
        return Map.copyOf(result);
    }

    static void requireAdmitted(AuthorizedStageGraph graph, String sourceId) {
        requireAdmitted(graph, Set.of(sourceId));
    }

    static void requireAdmitted(AuthorizedStageGraph graph, Set<String> sourceIds) {
        requireAdmitted(graph, sourceIds, false);
    }

    static void requireAdmitted(AuthorizedStageGraph graph, Set<String> sourceIds, boolean deferGenerated) {
        requireAdmitted(graph, sourceIds, deferGenerated, Map.of(), List.of());
    }

    /**
     * Accepts model/retrieval/result-column stages only with exact bindings already resolved and
     * verified by their owner. Absent or mismatched bindings remain fail-closed.
     */
    static void requireAdmitted(AuthorizedStageGraph graph, Set<String> sourceIds, boolean deferGenerated,
            Map<Integer, BoundExecutionPlan> resolvedStages, List<ModelSnapshot> modelSnapshots) {
        Objects.requireNonNull(resolvedStages, "resolvedStages");
        Objects.requireNonNull(modelSnapshots, "modelSnapshots");
        if (graph.terminalPurpose() != StageTerminalPurpose.RELATIONAL_EXPORT) {
            throw new IllegalArgumentException(
                    "Feature materialization requires the protected export-purpose stage graph");
        }
        var observed = new java.util.HashSet<String>();
        for (var stage : graph.stages()) {
            boolean hasModelStage = !stage.serializedPlan().aiInvocationHints().isEmpty()
                    || !stage.resultColumnModels().isEmpty();
            boolean hasRetrievalStage = !stage.serializedPlan().retrievalTopKHints().isEmpty();
            if (hasModelStage || hasRetrievalStage) {
                var resolved = resolvedStages.get(stage.stageId());
                if (resolved == null) {
                    throw new IllegalArgumentException(
                            "Feature model/retrieval stages require actual frozen current model bindings");
                }
                requireResolvedStage(stage, resolved, modelSnapshots);
            }
            if (stage.sources().stream().anyMatch(source -> !sourceIds.contains(source.qualifiedName()))) {
                throw new IllegalArgumentException(
                        "Feature stage source differs from its exact authenticated snapshot");
            }
            stage.sources().forEach(source -> observed.add(source.qualifiedName()));
        }
        if (!deferGenerated) requirePhysicalGeneratedInputs(graph);
        if (!observed.equals(sourceIds)) {
            throw new IllegalArgumentException("Protected Dataset stage graph omits an enrolled source");
        }
    }

    private static void requireResolvedStage(AuthorizedStageGraph.SerializedStage stage,
            BoundExecutionPlan resolved, List<ModelSnapshot> modelSnapshots) {
        var hints = stage.serializedPlan().aiInvocationHints();
        var retrievalHints = stage.serializedPlan().retrievalTopKHints();
        if (resolved.planBytes().length == 0) {
            throw new IllegalArgumentException("Resolved export stage bindings are empty");
        }
        if (retrievalHints.isEmpty()
                && !java.util.Arrays.equals(resolved.planBytes(), stage.serializedPlan().planBytes())) {
            throw new IllegalArgumentException(
                    "Resolved export stage bindings change the original plan without retrieval");
        }
        try {
            // The existing generation template owner verifies exact model snapshots, output
            // logical types, unbound attempts and canonical binding bytes.
            GenerationStageTemplateCodec.freeze(resolved, modelSnapshots);
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException(
                    "Resolved export stage bindings are not the frozen current owner contract: "
                            + invalid.getMessage(), invalid);
        }
        var bindings = resolved.operatorBindings();
        var byNode = new java.util.HashMap<String, OperatorBinding>();
        for (var binding : bindings) {
            if (binding.getPlanNodeId().isBlank() || byNode.put(binding.getPlanNodeId(), binding) != null) {
                throw new IllegalArgumentException("Resolved export stage bindings repeat a plan node");
            }
        }
        var modelOutputTypes = new java.util.HashMap<String, org.pangrova.protocol.v2.LogicalType>();
        var modelNodes = new java.util.HashSet<String>();
        for (var hint : hints) {
            var binding = byNode.get(hint.invocationId());
            if (binding == null || !modelNodes.add(hint.invocationId()) || !binding.hasModel()
                    || binding.hasOutputArtifact() || binding.getArtifactsCount() != 0
                    || !CapabilityIdentities.matches(binding.getCapability(), capability(hint.operation()))
                    || !binding.getModel().getModel().getId().equals(hint.modelName())) {
                throw new IllegalArgumentException(
                        "Resolved export stage lacks its exact frozen model binding: " + hint.invocationId());
            }
            if (hint.operation() == AiInvocationOperation.EMBEDDING) {
                modelOutputTypes.put(hint.modelName(), binding.getModel().getOutputType());
            }
        }
        for (var binding : bindings) {
            if (binding.hasModel() && !modelNodes.contains(binding.getPlanNodeId())
                    && !retrievalModelBinding(resolved, binding, retrievalHints)) {
                throw new IllegalArgumentException(
                        "Resolved export stage contains a model binding outside its frozen invocations");
            }
        }
        if (!stage.resultColumnModels().isEmpty() || !resolved.resultColumnTypes().isEmpty()) {
            try {
                var expected = DAGStagePlanBinder.bindResultColumnTypes(stage, modelOutputTypes);
                if (!expected.equals(resolved.resultColumnTypes())) {
                    throw new IllegalArgumentException(
                            "Resolved export result column bindings differ from their frozen model outputs");
                }
            } catch (RuntimeException invalid) {
                if (invalid instanceof IllegalArgumentException
                        && invalid.getMessage() != null
                        && invalid.getMessage().startsWith("Resolved export result column")) {
                    throw invalid;
                }
                throw new IllegalArgumentException(
                        "Resolved export result column bindings differ from their frozen model outputs", invalid);
            }
        }
        if (!retrievalHints.isEmpty()) {
            requireResolvedRetrievalStage(stage, resolved, retrievalHints, byNode);
        }
    }

    private static boolean retrievalModelBinding(BoundExecutionPlan resolved, OperatorBinding binding,
            List<RetrievalTopKPlanHint> hints) {
        if (hints.isEmpty()) return false;
        try {
            return retrievalDetails(resolved.planBytes()).stream().anyMatch(detail ->
                    detail.mergeOrRerank() && detail.planNodeId().equals(binding.getPlanNodeId())
                            && CapabilityIdentities.matches(binding.getCapability(), detail.capability()));
        } catch (InvalidProtocolBufferException malformed) {
            return false;
        }
    }

    private static void requireResolvedRetrievalStage(AuthorizedStageGraph.SerializedStage stage,
            BoundExecutionPlan resolved, List<RetrievalTopKPlanHint> hints,
            Map<String, OperatorBinding> byNode) {
        List<RetrievalDetail> details;
        try {
            details = retrievalDetails(resolved.planBytes());
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Resolved retrieval export plan is malformed", malformed);
        }
        var detailsByNode = new java.util.HashMap<String, RetrievalDetail>();
        for (var detail : details) {
            if (detailsByNode.put(detail.planNodeId(), detail) != null) {
                throw new IllegalArgumentException("Resolved retrieval export repeats a plan node detail");
            }
        }
        for (var binding : resolved.operatorBindings()) {
            if (binding.hasModel() || detailsByNode.containsKey(binding.getPlanNodeId())) continue;
            throw new IllegalArgumentException(
                    "Resolved retrieval operator binding differs from its frozen plan detail");
        }
        var used = new java.util.HashSet<String>();
        for (var hint : hints) {
            RetrievalDetail matched = null;
            for (var detail : details) {
                if (detail.matches(hint, stage)) {
                    matched = detail;
                    break;
                }
            }
            if (matched == null) {
                // Exact Top-K may remain the original ordinary Sort/Fetch without an operator binding.
                if (hint.kind() == RetrievalKind.EXACT && details.isEmpty()
                        && java.util.Arrays.equals(resolved.planBytes(),
                                stage.serializedPlan().planBytes())) {
                    continue;
                }
                throw new IllegalArgumentException("Resolved retrieval stage lacks its exact frozen hint binding");
            }
            var binding = byNode.get(matched.planNodeId());
            if (!used.add(matched.planNodeId()) || binding == null || binding.hasModel()
                    || binding.hasOutputArtifact()
                    || (matched.approximate() && binding.getArtifactsCount() == 0)) {
                throw new IllegalArgumentException("Resolved retrieval hint binding is missing or duplicated");
            }
        }
        for (var detail : details) {
            var binding = byNode.get(detail.planNodeId());
            if (binding == null
                    || !CapabilityIdentities.matches(binding.getCapability(), detail.capability())
                    || binding.hasOutputArtifact()
                    || (detail.approximate() && binding.getArtifactsCount() == 0)
                    || (binding.hasModel() && !detail.mergeOrRerank())) {
                throw new IllegalArgumentException(
                        "Resolved retrieval operator binding differs from its frozen plan detail");
            }
            if (!used.contains(detail.planNodeId()) && !detail.mergeOrRerank()) {
                throw new IllegalArgumentException("Resolved retrieval export has an unrelated frozen detail");
            }
        }
    }

    private record RetrievalDetail(String planNodeId, CapabilityRef capability, long outputLimit,
            String sourceId, io.substrait.proto.NamedStruct schema, ScoreDirection scoreDirection,
            boolean approximate, boolean mergeOrRerank) {
        private boolean matches(RetrievalTopKPlanHint hint,
                AuthorizedStageGraph.SerializedStage stage) {
            if (outputLimit != hint.candidateLimit()
                    || !schema.getStruct().equals(parseSchema(hint.candidateSchema()).getStruct())
                    || scoreDirection != expectedDirection(hint.scoreDirection())) {
                return false;
            }
            if (hint.kind() == RetrievalKind.EXACT) {
                return capability.getCapabilityId().equals(
                        BuiltInCapabilityIdentifiers.EXACT_TOP_K_ID);
            }
            if (sourceId.isBlank() || stage.sources().stream().noneMatch(source ->
                    source.qualifiedName().equals(sourceId)
                            || source.relationAuthority().base().toString().equals(sourceId))) {
                return false;
            }
            if (hint.kind() == RetrievalKind.FULL_TEXT) {
                return capability.getCapabilityId().equals(BuiltInCapabilityIdentifiers.BM25_RETRIEVAL_ID);
            }
            return capability.getCapabilityId().equals(BuiltInCapabilityIdentifiers.DISKANN_RETRIEVAL_ID)
                    || capability.getCapabilityId().equals(BuiltInCapabilityIdentifiers.FILTERED_DISKANN_RETRIEVAL_ID)
                    || capability.getCapabilityId().equals(BuiltInCapabilityIdentifiers.HNSW_RETRIEVAL_ID)
                    || capability.getCapabilityId().equals(BuiltInCapabilityIdentifiers.IVF_PQ_RETRIEVAL_ID);
        }

        private static io.substrait.proto.NamedStruct parseSchema(byte[] bytes) {
            try {
                return io.substrait.proto.NamedStruct.parseFrom(bytes);
            } catch (InvalidProtocolBufferException malformed) {
                throw new IllegalArgumentException("Retrieval hint candidate schema is malformed", malformed);
            }
        }

        private static ScoreDirection expectedDirection(
                org.pangrova.planner.api.enums.RetrievalScoreDirection direction) {
            return direction == org.pangrova.planner.api.enums.RetrievalScoreDirection.LOWER_IS_BETTER
                    ? ScoreDirection.SCORE_DIRECTION_LOWER_IS_BETTER
                    : ScoreDirection.SCORE_DIRECTION_HIGHER_IS_BETTER;
        }
    }

    private static List<RetrievalDetail> retrievalDetails(byte[] planBytes)
            throws InvalidProtocolBufferException {
        var plan = org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(planBytes);
        var details = new ArrayList<RetrievalDetail>();
        for (var relation : plan.getRelationsList()) {
            if (relation.hasRoot()) {
                collectRetrievalDetails(relation.getRoot().getInput(), details);
            }
        }
        return List.copyOf(details);
    }

    private static void collectRetrievalDetails(io.substrait.proto.Rel rel, List<RetrievalDetail> details)
            throws InvalidProtocolBufferException {
        if (rel.hasExtensionSingle()) {
            var extension = rel.getExtensionSingle();
            var any = extension.getDetail();
            if (any.is(RelationDetailEnvelope.class)) {
                var envelope = any.unpack(RelationDetailEnvelope.class);
                if (envelope.hasRetrievalSource()) {
                    var source = envelope.getRetrievalSource();
                    var contract = source.getOutputContract();
                    details.add(new RetrievalDetail(source.getPlanNodeId(),
                            source.getInvocation().getCapability(), source.getOutputLimit(),
                            source.getSourceId(), contract.getSchema(), contract.getScoreDirection(),
                            !source.getInvocation().getCapability().getCapabilityId().equals(
                                    BuiltInCapabilityIdentifiers.EXACT_TOP_K_ID), false));
                } else if (envelope.hasRetrievalMerge()) {
                    var merge = envelope.getRetrievalMerge();
                    var contract = merge.getOutputContract();
                    details.add(new RetrievalDetail(merge.getPlanNodeId(),
                            merge.getInvocation().getCapability(), merge.getOutputLimit(), "",
                            contract.getSchema(), contract.getScoreDirection(), true, true));
                } else if (envelope.hasRerank()) {
                    var rerank = envelope.getRerank();
                    var contract = rerank.getOutputContract();
                    details.add(new RetrievalDetail(rerank.getPlanNodeId(),
                            rerank.getInvocation().getCapability(), rerank.getOutputLimit(), "",
                            contract.getSchema(), contract.getScoreDirection(), true, true));
                }
            }
            collectRetrievalDetails(extension.getInput(), details);
            return;
        }
        if (rel.hasExtensionLeaf()) return;
        for (var field : rel.getDescriptorForType().getFields()) {
            if (field.getJavaType() != com.google.protobuf.Descriptors.FieldDescriptor.JavaType.MESSAGE
                    || !field.getMessageType().getFullName().equals("substrait.Rel")) {
                continue;
            }
            if (field.isRepeated()) {
                for (int i = 0; i < rel.getRepeatedFieldCount(field); i++) {
                    collectRetrievalDetails((io.substrait.proto.Rel) rel.getRepeatedField(field, i), details);
                }
            } else if (rel.hasField(field)) {
                collectRetrievalDetails((io.substrait.proto.Rel) rel.getField(field), details);
            }
        }
    }

    private static org.pangrova.protocol.v2.CapabilityRef capability(AiInvocationOperation operation) {
        return switch (operation) {
            case TEXT_GENERATION -> BuiltInCapabilityCatalog.aiTextGenerationPlanRef();
            case MULTIMODAL_GENERATION -> BuiltInCapabilityCatalog.aiMultimodalGenerationPlanRef();
            case EMBEDDING -> BuiltInCapabilityCatalog.aiEmbeddingPlanRef();
        };
    }
}
