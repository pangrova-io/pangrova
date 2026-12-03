package org.pangrova.planner.analysis;

import org.pangrova.planner.enums.ShuffleType;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.planner.api.enums.RetrievalKind;
import org.pangrova.planner.api.retrieval.RetrievalTopKPlanHint;
import org.pangrova.protocol.retrieval.RetrievalCandidateIdentity;
import org.pangrova.protocol.retrieval.RetrievalFanOutPlanBinder;
import org.pangrova.protocol.v2.CandidateIdentityKind;
import org.pangrova.planner.api.result.ResultColumnModel;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.v2.BatchSerde;
import org.pangrova.protocol.v2.ExchangeInputDetail;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.ResultColumnLogicalType;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Freezes exchange schemas from actual canonical producer outputs, never presentation labels. */
final class AuthorizedStageExchangeBinder {
    private AuthorizedStageExchangeBinder() {}

    static CompiledStagePlan bindLive(int stageId, CompiledStagePlan consumer,
            List<StageTransfer> incoming, Map<Integer, List<ByteString>> producerPlans) {
        Fragment target = fragment(stageId, consumer.plan());
        var edges = incoming.stream().collect(Collectors.toMap(StageTransfer::exchangeId, Function.identity()));
        requireInputs(target, edges);
        if (edges.isEmpty()) return consumer;
        Map<Rel, Rel> replacements = new IdentityHashMap<>();
        for (Rel relation : target.layout().relations()) {
            var input = input(relation);
            if (input == null) continue;
            var edge = edges.get(input.getExchangeId());
            validateInput(input, edge);
            NamedStruct schema = requireProducerSchema(edge, producerPlans);
            if (!schema.getStruct().equals(input.getOutputSchema().getStruct())) {
                throw new IllegalArgumentException("Live exchange input type differs from producer: "
                        + edge.exchangeId() + " consumer="
                        + input.getOutputSchema().getStruct().getTypesList()
                        + " producer=" + schema.getStruct().getTypesList());
            }
            if (schema.equals(input.getOutputSchema())) continue;
            var envelope = envelope(relation).toBuilder().setExchangeInput(
                    input.toBuilder().setOutputSchema(schema)).build();
            replacements.put(relation, relation.toBuilder().setExtensionLeaf(
                    relation.getExtensionLeaf().toBuilder().setDetail(Any.pack(envelope))).build());
        }
        if (replacements.isEmpty()) return consumer;
        Rel root = SubstraitRelationLayout.replaceRelations(target.root().getInput(), replacements);
        var plan = target.plan().toBuilder().setRelations(0, target.plan().getRelations(0).toBuilder()
                .setRoot(target.root().toBuilder().setInput(root))).build();
        return consumer.withPlan(plan);
    }

    /**
     * The live hybrid reducer is compiled with the logical pre-tag schema.
     * Validate the actual complete singleton producer's one canonical tag, then
     * retain only its visible prefix for the existing merge binder to augment.
     */
    static CompiledStagePlan bindLiveHybrid(int stageId, CompiledStagePlan consumer,
            List<StageTransfer> incoming, Map<Integer, List<ByteString>> producerPlans) {
        if (incoming.size() != 1 || consumer.requiresFullTextResolution()
                || consumer.retrievalTopKHints().size() != 1
                || consumer.retrievalTopKHints().get(0).kind() != RetrievalKind.EXACT) {
            throw new IllegalArgumentException("Hybrid reducer requires one logical exact Top-K and incoming exchange");
        }
        StageTransfer edge = incoming.get(0);
        if (edge.downstreamStageId() != stageId || edge.shuffleType() != ShuffleType.SINGLETON
                || edge.partitionCount() != 1 || !edge.requireComplete()) {
            throw new IllegalArgumentException("Hybrid reducer requires a complete singleton exchange");
        }
        Fragment target = fragment(stageId, consumer.plan());
        requireInputs(target, Map.of(edge.exchangeId(), edge));
        Rel relation = target.layout().relations().stream().filter(value -> input(value) != null)
                .findFirst().orElseThrow();
        ExchangeInputDetail input = input(relation);
        validateInput(input, edge);
        NamedStruct actual = requireProducerSchema(edge, producerPlans);
        NamedStruct logical = input.getOutputSchema();
        int visibleCount = logical.getStruct().getTypesCount();
        if (actual.getStruct().getTypesCount() != visibleCount + 1) {
            throw new IllegalArgumentException("Hybrid producer does not have exactly one canonical source tag");
        }
        NamedStruct visible = SubstraitRelationLayout.projectSchema(actual,
                java.util.stream.IntStream.range(0, visibleCount).boxed().toList());
        if (!visible.getStruct().equals(logical.getStruct())
                || !actual.equals(RetrievalFanOutPlanBinder.candidateSchema(visible))) {
            throw new IllegalArgumentException("Hybrid producer has a different candidate or source tag schema");
        }
        var hint = consumer.retrievalTopKHints().get(0);
        requireHybridCandidateHint(hint, visible);
        var envelope = envelope(relation).toBuilder().setExchangeInput(input.toBuilder().setOutputSchema(visible));
        Rel replacement = relation.toBuilder().setExtensionLeaf(
                relation.getExtensionLeaf().toBuilder().setDetail(Any.pack(envelope.build()))).build();
        Rel root = SubstraitRelationLayout.replaceRelations(target.root().getInput(), Map.of(relation, replacement));
        var plan = target.plan().toBuilder().setRelations(0, target.plan().getRelations(0).toBuilder()
                .setRoot(target.root().toBuilder().setInput(root))).build();
        var canonicalHint = new RetrievalTopKPlanHint(hint.kind(), hint.sourceKey(), hint.scoreFieldIndex(),
                hint.candidateLimit(), hint.scoreDirection(), hint.stableKeyFieldIndexes(), visible.toByteArray());
        return new CompiledStagePlan(plan, List.of(canonicalHint), consumer.aiInvocationHints());
    }

    private static void requireHybridCandidateHint(RetrievalTopKPlanHint hint, NamedStruct visible) {
        try {
            NamedStruct declared = NamedStruct.parseFrom(hint.candidateSchema());
            if (!declared.getStruct().equals(visible.getStruct())
                    || RetrievalCandidateIdentity.kind(visible, hint.stableKeyFieldIndexes())
                    != CandidateIdentityKind.CANDIDATE_IDENTITY_KIND_PHYSICAL_SOURCE_ROW) {
                throw new IllegalArgumentException("Hybrid reducer candidate identity differs from its producer");
            }
        } catch (InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Invalid hybrid reducer candidate schema", failure);
        }
    }

    static NamedStruct requireProducerSchema(StageTransfer edge, Map<Integer, List<ByteString>> producerPlans) {
        var plans = producerPlans.get(edge.upstreamStageId());
        if (plans == null || plans.isEmpty()) {
            throw new IllegalArgumentException("Live exchange has no dispatched producer plan: "
                    + edge.exchangeId());
        }
        var first = plans.get(0);
        var reference = fragment(edge.upstreamStageId(), first);
        validateProducer(reference, edge);
        NamedStruct schema = reference.schema();
        var distinct = new HashSet<ByteString>();
        for (int index = 1; index < plans.size(); index++) {
            var bytes = plans.get(index);
            if (first.equals(bytes) || !distinct.add(bytes)) {
                continue;
            }
            var source = fragment(edge.upstreamStageId(), bytes);
            validateProducer(source, edge);
            if (!schema.equals(source.schema())) {
                throw new IllegalArgumentException("Live exchange producer partitions have different schemas: "
                        + edge.exchangeId());
            }
        }
        return schema;
    }

    static void validate(List<AuthorizedStageGraph.SerializedStage> stages, List<StageTransfer> transfers) {
        validate(stages.stream().collect(Collectors.toMap(AuthorizedStageGraph.SerializedStage::stageId,
                AuthorizedStageGraph.SerializedStage::serializedPlan)), transfers,
                stages.stream().filter(stage -> !stage.splittableHashInputs().isEmpty()).collect(Collectors.toMap(
                        AuthorizedStageGraph.SerializedStage::stageId,
                        AuthorizedStageGraph.SerializedStage::splittableHashInputs)));
    }

    static void validate(Map<Integer, SerializedPlanFragment> plans, List<StageTransfer> transfers) {
        validate(plans, transfers, Map.of());
    }

    static void validate(Map<Integer, SerializedPlanFragment> plans, List<StageTransfer> transfers,
            Map<Integer, List<String>> splittableHashInputs) {
        Map<Integer, Fragment> fragments = new HashMap<>();
        plans.forEach((id, plan) -> fragments.put(id, fragment(id, plan)));
        for (var edge : transfers) {
            if (!fragments.containsKey(edge.upstreamStageId()) || !fragments.containsKey(edge.downstreamStageId())) {
                throw new IllegalArgumentException("Exchange requires both frozen stage plans: " + edge.exchangeId());
            }
        }
        var incoming = incoming(transfers);
        if (!fragments.keySet().containsAll(splittableHashInputs.keySet())) {
            throw new IllegalArgumentException("Skew eligibility requires a frozen stage plan");
        }
        for (var stage : fragments.entrySet()) {
            var fragment = stage.getValue();
            var expected = incoming.getOrDefault(stage.getKey(), Map.of());
            requireInputs(fragment, expected);
            for (var edge : expected.values()) {
                var source = fragments.get(edge.upstreamStageId());
                validateProducer(source, edge);
                var input = fragment.inputs().get(edge.exchangeId());
                validateInput(input, edge);
                if (!source.schema().equals(input.getOutputSchema())) {
                    throw new IllegalArgumentException(
                            "Exchange input differs from frozen producer schema: " + edge.exchangeId());
                }
            }
            validateSkewInputs(fragment, expected, splittableHashInputs.getOrDefault(stage.getKey(), List.of()));
        }
    }

    private static void validateSkewInputs(Fragment fragment, Map<String, StageTransfer> incoming,
            List<String> declared) {
        if (declared.isEmpty()) return;
        if (incoming.size() != 2 || incoming.values().stream().anyMatch(edge -> edge.shuffleType() != ShuffleType.HASH)
                || declared.size() != new HashSet<>(declared).size()
                || !wireSplittableInputs(fragment.root().getInput()).equals(Set.copyOf(declared))) {
            throw new IllegalArgumentException("Skew eligibility differs from the frozen join and its HASH inputs");
        }
    }

    private static Set<String> wireSplittableInputs(Rel root) {
        Rel input = root.hasExchange() ? root.getExchange().getInput() : root;
        while (input.hasProject() || input.hasFilter()) {
            input = input.hasProject() ? input.getProject().getInput() : input.getFilter().getInput();
        }
        return switch (input.getRelTypeCase()) {
            case HASH_JOIN -> splittableSides(input.getHashJoin().getType().name(),
                    input.getHashJoin().getLeft(), input.getHashJoin().getRight());
            case JOIN -> splittableSides(input.getJoin().getType().name(),
                    input.getJoin().getLeft(), input.getJoin().getRight());
            case MERGE_JOIN -> splittableSides(input.getMergeJoin().getType().name(),
                    input.getMergeJoin().getLeft(), input.getMergeJoin().getRight());
            default -> Set.of();
        };
    }

    private static Set<String> splittableSides(String joinType, Rel left, Rel right) {
        var l = input(left);
        var r = input(right);
        if (l == null || r == null || l.getExchangeId().equals(r.getExchangeId())) return Set.of();
        return switch (joinType) {
            case "JOIN_TYPE_INNER" -> Set.of(l.getExchangeId(), r.getExchangeId());
            case "JOIN_TYPE_LEFT", "JOIN_TYPE_LEFT_SEMI" -> Set.of(l.getExchangeId());
            case "JOIN_TYPE_RIGHT" -> Set.of(r.getExchangeId());
            default -> Set.of();
        };
    }

    static List<AuthorizedStageGraph.SerializedStage> bind(
            FragmentedPlan graph, SqlCompiler compiler, List<String> outputNames) {
        var pending = graph.stages().stream().collect(Collectors.toMap(PlanStage::stageId, stage -> {
            var source = stage.fragment();
            var names = "OUTPUT".equals(stage.taskType()) ? List.copyOf(outputNames) : source.fieldNames();
            return new CompiledStage(stage, source.compileStagePlan(compiler, names), names,
                    List.copyOf(source.splitSources()), source.resultColumnModels(), source.resultColumnTypes());
        }));
        Map<Integer, Fragment> frozen = new HashMap<>();
        List<AuthorizedStageGraph.SerializedStage> bound = new ArrayList<>();
        var incoming = incoming(graph.transfers());
        Map<Integer, Integer> degrees = new HashMap<>();
        pending.keySet().forEach(id -> degrees.put(id, incoming.getOrDefault(id, Map.of()).size()));
        var downstream = graph.transfers().stream().collect(Collectors.groupingBy(StageTransfer::upstreamStageId,
                Collectors.mapping(StageTransfer::downstreamStageId, Collectors.toList())));
        var ready = new TreeSet<Integer>();
        degrees.forEach((id, degree) -> { if (degree == 0) ready.add(id); });
        while (!ready.isEmpty()) {
            Integer id = ready.pollFirst();
            var stage = pending.remove(id);
            var fragment = fragment(id, stage.compiled().plan());
            var inputs = incoming.getOrDefault(id, Map.of());
            var binding = bindStage(id, fragment, inputs, frozen);
            frozen.put(id, binding);
            bound.add(stage.serialize(binding.plan(), inputs));
            for (int target : downstream.getOrDefault(id, List.of())) {
                if (degrees.compute(target, (key, degree) -> degree - 1) == 0) ready.add(target);
            }
        }
        if (!pending.isEmpty()) throw new IllegalArgumentException("Cannot freeze cyclic or incomplete exchange graph");
        return List.copyOf(bound);
    }

    private static Fragment bindStage(int stageId, Fragment fragment, Map<String, StageTransfer> incoming,
            Map<Integer, Fragment> sources) {
        requireInputs(fragment, incoming);
        if (incoming.isEmpty()) return fragment;

        Map<Rel, Rel> replacements = new IdentityHashMap<>();
        for (Rel relation : fragment.layout().relations()) {
            var input = input(relation);
            if (input == null) continue;
            var edge = incoming.get(input.getExchangeId());
            Fragment source = sources.get(edge.upstreamStageId());
            validateProducer(source, edge);
            validateInput(input, edge);
            if (!source.schema().getStruct().equals(input.getOutputSchema().getStruct())) {
                throw new IllegalArgumentException("Exchange input type differs from producer: " + edge.exchangeId());
            }
            if (source.schema().equals(input.getOutputSchema())) continue;
            var envelope = envelope(relation).toBuilder().setExchangeInput(
                    input.toBuilder().setOutputSchema(source.schema())).build();
            replacements.put(relation, relation.toBuilder().setExtensionLeaf(
                    relation.getExtensionLeaf().toBuilder().setDetail(Any.pack(envelope))).build());
        }
        if (replacements.isEmpty()) return fragment;
        Rel root = SubstraitRelationLayout.replaceRelations(fragment.root().getInput(), replacements);
        var plan = fragment.plan().toBuilder().setRelations(0, fragment.plan().getRelations(0).toBuilder()
                .setRoot(fragment.root().toBuilder().setInput(root))).build();
        return fragment(stageId, plan);
    }

    private static Map<Integer, Map<String, StageTransfer>> incoming(List<StageTransfer> transfers) {
        return transfers.stream().collect(Collectors.groupingBy(StageTransfer::downstreamStageId,
                Collectors.toMap(StageTransfer::exchangeId, Function.identity())));
    }

    private static Fragment fragment(int stageId, SerializedPlanFragment serialized) {
        try {
            return fragment(stageId, SubstraitPlanCodec.parse(serialized.planBytes()));
        } catch (InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Stage requires canonical serialized plan: " + stageId, failure);
        }
    }

    private static Fragment fragment(int stageId, ByteString bytes) {
        try {
            return fragment(stageId, SubstraitPlanCodec.parse(bytes));
        } catch (InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Stage requires canonical serialized plan: " + stageId, failure);
        }
    }

    private static Fragment fragment(int stageId, Plan plan) {
        if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()) {
            throw new IllegalArgumentException("Stage requires one canonical root: " + stageId);
        }
        RelRoot root = plan.getRelations(0).getRoot();
        SubstraitRelationLayout.rootSchema(root);
        var layout = SubstraitRelationLayout.describeTree(root.getInput());
        Map<String, ExchangeInputDetail> inputs = new HashMap<>();
        for (Rel relation : layout.relations()) {
            var input = input(relation);
            if (input != null && inputs.putIfAbsent(input.getExchangeId(), input) != null) {
                throw new IllegalArgumentException("Duplicate exchange input: " + input.getExchangeId());
            }
        }
        return new Fragment(plan, root, layout, layout.layout(root.getInput()).outputSchema(), Map.copyOf(inputs));
    }

    private static void requireInputs(Fragment fragment, Map<String, StageTransfer> expected) {
        if (!fragment.inputs().keySet().equals(expected.keySet())) {
            throw new IllegalArgumentException("Stage exchange inputs do not match its frozen graph edges");
        }
    }

    private static ExchangeInputDetail input(Rel relation) {
        if (!relation.hasExtensionLeaf()) return null;
        var envelope = envelope(relation);
        return envelope.hasExchangeInput() ? envelope.getExchangeInput() : null;
    }

    private static RelationDetailEnvelope envelope(Rel relation) {
        try {
            return relation.getExtensionLeaf().getDetail().unpack(RelationDetailEnvelope.class);
        } catch (InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Exchange requires its canonical typed envelope", failure);
        }
    }

    private static void validateInput(ExchangeInputDetail input, StageTransfer edge) {
        if (input.getPlanNodeId().isBlank() || input.getUpstreamStageId() != edge.upstreamStageId()
                || input.getDownstreamStageId() != edge.downstreamStageId()
                || input.getPartitionCount() != edge.partitionCount()
                || input.getBatchSerde() != BatchSerde.BATCH_SERDE_ARROW_BATCH
                || !input.getRequireComplete() || !edge.requireComplete()
                || !input.getDistribution().name().equals("EXCHANGE_DISTRIBUTION_" + edge.shuffleType().name())) {
            throw new IllegalArgumentException("Exchange input identity differs from graph edge: " + edge.exchangeId());
        }
    }

    private static void validateProducer(Fragment source, StageTransfer edge) {
        if (source == null) throw new IllegalArgumentException(
                "Exchange requires a frozen producer: " + edge.exchangeId());
        Rel relation = source.root().getInput();
        if (!relation.hasExchange() || relation.getExchange().getPartitionCount() != edge.partitionCount()) {
            throw new IllegalArgumentException("Producer requires its bound terminal exchange: " + edge.exchangeId());
        }
        var exchange = relation.getExchange();
        boolean matches = switch (edge.shuffleType()) {
            case SINGLETON -> exchange.hasRoundRobin() && exchange.getRoundRobin().getExact()
                    && edge.partitionCount() == 1 && edge.distributionKeys().isEmpty();
            case ROUND_ROBIN -> exchange.hasRoundRobin() && !exchange.getRoundRobin().getExact()
                    && edge.distributionKeys().isEmpty();
            case BROADCAST -> exchange.hasBroadcast() && edge.distributionKeys().isEmpty();
            case HASH -> exchange.hasScatterByFields() && hashKeys(exchange).equals(edge.distributionKeys())
                    && !edge.distributionKeys().isEmpty();
            case RANGE, ANY -> false;
        };
        if (!matches) throw new IllegalArgumentException(
                "Producer distribution differs from graph edge: " + edge.exchangeId());
    }

    private static List<Integer> hashKeys(io.substrait.proto.ExchangeRel exchange) {
        return exchange.getScatterByFields().getFieldsList().stream().map(field -> {
            if (!field.hasRootReference() || !field.hasDirectReference()
                    || !field.getDirectReference().hasStructField()
                    || field.getDirectReference().getStructField().hasChild()) {
                throw new IllegalArgumentException("Frozen hash distribution requires exact top-level root fields");
            }
            return field.getDirectReference().getStructField().getField();
        }).toList();
    }

    private record Fragment(Plan plan, RelRoot root, SubstraitRelationLayout.LayoutTree layout,
                            NamedStruct schema, Map<String, ExchangeInputDetail> inputs) {}

    private record CompiledStage(PlanStage stage, CompiledStagePlan compiled, List<String> names,
            List<SplitSourceDescriptor> sources, List<ResultColumnModel> resultModels,
            List<ResultColumnLogicalType> resultTypes) {
        private AuthorizedStageGraph.SerializedStage serialize(Plan boundPlan, Map<String, StageTransfer> inputs) {
            var source = stage.fragment();
            boolean coalescible = false;
            List<String> splittable = List.of();
            if (adaptiveInputs(inputs)) {
                if (inputs.size() == 1) {
                    var edge = inputs.values().iterator().next();
                    coalescible = source.supportsCoalescedHashInput(edge.exchangeId(), edge.distributionKeys());
                } else {
                    var keys = inputs.values().stream()
                            .collect(Collectors.toMap(StageTransfer::exchangeId, StageTransfer::distributionKeys));
                    var join = source.alignedHashJoin(keys, stage.parallelism());
                    coalescible = join.isPresent();
                    splittable = join.map(PlanFragment.AlignedHashJoin::splittableExchanges)
                            .filter(exchanges -> !exchanges.isEmpty() && Set.copyOf(exchanges).equals(
                                    wireSplittableInputs(boundPlan.getRelations(0).getRoot().getInput())))
                            .orElseGet(List::of);
                }
            }
            return new AuthorizedStageGraph.SerializedStage(stage.stageId(), stage.parallelism(), stage.taskType(),
                    compiled.withPlan(boundPlan).serialize(), sources, names, resultModels, resultTypes,
                    source.estimatedShuffleBytes(), source.estimatedShuffleRows(), coalescible, splittable);
        }

        private boolean adaptiveInputs(Map<String, StageTransfer> inputs) {
            return stage.taskType().equals("COMPUTE") && stage.parallelism() >= 2 && sources.isEmpty()
                    && !inputs.isEmpty() && inputs.size() <= 2 && inputs.values().stream().allMatch(edge ->
                        edge.shuffleType() == ShuffleType.HASH && edge.requireComplete()
                                && edge.partitionCount() == stage.parallelism());
        }
    }
}
