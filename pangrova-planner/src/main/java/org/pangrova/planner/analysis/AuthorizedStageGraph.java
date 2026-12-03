package org.pangrova.planner.analysis;

import com.google.protobuf.ByteString;
import org.pangrova.planner.enums.StagePlanMode;
import org.pangrova.planner.enums.StageTerminalPurpose;
import org.pangrova.planner.api.fragment.StageCoordinates;

import org.pangrova.planner.api.fragment.SerializedPlanFragment;

import org.pangrova.planner.api.result.ResultColumnModel;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.ResultColumnLogicalType;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Immutable serialized execution graph produced from an already authorized relational plan. */
@Internal
public record AuthorizedStageGraph(StageTerminalPurpose terminalPurpose,
        List<SerializedStage> stages, List<StageTransfer> transfers) {

    /** Requires one complete acyclic graph, with no unbound exchange or duplicate stage. */
    public AuthorizedStageGraph {
        Objects.requireNonNull(terminalPurpose, "terminalPurpose");
        stages = List.copyOf(stages.stream().sorted(Comparator.comparingInt(SerializedStage::stageId)).toList());
        transfers = List.copyOf(transfers.stream().sorted(Comparator.comparingInt(StageTransfer::upstreamStageId)
                .thenComparingInt(StageTransfer::downstreamStageId).thenComparing(StageTransfer::exchangeId)).toList());
        validate(stages, transfers);
        AuthorizedStageExchangeBinder.validate(stages, transfers);
    }

    /** Stage payload has no planner framework node and can be durably replayed without SQL recompilation. */
    @Internal
    public record SerializedStage(int stageId, int parallelism, String taskType,
            SerializedPlanFragment serializedPlan, List<SplitSourceDescriptor> sources,
            List<String> outputNames, List<ResultColumnModel> resultColumnModels,
            List<ResultColumnLogicalType> resultColumnTypes,
            long estimatedShuffleBytes, long estimatedShuffleRows, boolean coalescibleHashInputs,
            List<String> splittableHashInputs)
            implements StagePlanAccess {
        public SerializedStage(int stageId, int parallelism, String taskType, SerializedPlanFragment serializedPlan,
                List<SplitSourceDescriptor> sources, List<String> outputNames,
                List<ResultColumnModel> resultColumnModels,
                List<ResultColumnLogicalType> resultColumnTypes,
                long estimatedShuffleBytes, long estimatedShuffleRows) {
            this(stageId, parallelism, taskType, serializedPlan, sources, outputNames, resultColumnModels,
                    resultColumnTypes, estimatedShuffleBytes, estimatedShuffleRows, false, List.of());
        }

        /** Copies metadata and requires explicit stage role, field names and canonical non-empty plan bytes. */
        public SerializedStage {
            Objects.requireNonNull(serializedPlan, "serializedPlan");
            sources = List.copyOf(sources);
            outputNames = List.copyOf(outputNames);
            splittableHashInputs = List.copyOf(splittableHashInputs.stream().sorted().toList());
            resultColumnModels = List.copyOf(resultColumnModels);
            resultColumnTypes = List.copyOf(resultColumnTypes.stream()
                    .sorted(Comparator.comparingInt(ResultColumnLogicalType::getColumnIndex)).toList());
            Set<Integer> typedColumns = new HashSet<>();
            for (var column : resultColumnTypes) {
                VectorLogicalType.requireStorageDimension(column.getLogicalType());
                if (column.getColumnIndex() < 0 || column.getColumnIndex() >= outputNames.size()
                        || !typedColumns.add(column.getColumnIndex())
                        || !column.getUnknownFields().asMap().isEmpty()
                        || resultColumnModels.stream().anyMatch(
                                model -> model.columnIndex() == column.getColumnIndex())) {
                    throw new IllegalArgumentException("Invalid or conflicting declared result column identity");
                }
            }
            if (stageId < 0 || parallelism <= 0 || serializedPlan.planBytes().length == 0
                    || !("OUTPUT".equals(taskType) || "COMPUTE".equals(taskType))
                    || outputNames.stream().anyMatch(String::isBlank)
                    || new HashSet<>(outputNames).size() != outputNames.size()) {
                throw new IllegalArgumentException("Invalid authorized stage payload");
            }
        }

        @Override
        public List<ResultColumnLogicalType> resultColumnTypes() {
            return List.copyOf(resultColumnTypes);
        }

        @Override
        public java.util.Optional<org.pangrova.planner.api.fragment.StageCoordinates> frozenCoordinates() {
            return java.util.Optional.of(new StageCoordinates(stageId, parallelism, taskType));
        }

        @Override
        public StagePlanMode mode() {
            return StagePlanMode.DURABLE_REPLAY;
        }

        @Override
        public List<SplitSourceDescriptor> splitSources() {
            return sources;
        }

        @Override
        public List<String> queryOutputColumns() {
            return outputNames;
        }

        @Override
        public List<String> fieldNames() {
            return outputNames;
        }

        @Override
        public SerializedPlanFragment toSerializedPlan(SqlCompiler compiler, List<String> columnNames) {
            if (!outputNames.equals(columnNames)) {
                throw new IllegalArgumentException("Durable stage output identity cannot be rebound");
            }
            return serializedPlan;
        }

        @Override
        public PlanFragment requireLiveFragment() {
            throw new IllegalStateException("Durable stage has no live planner capability");
        }

        /** Identity binds pinned allocations to this exact authorized stage, not merely its numeric id. */
        public String sha256() {
            try {
                var bytes = new ByteArrayOutputStream();
                try (var output = new DataOutputStream(bytes)) {
                    writeStage(output, this);
                }
                return Sha256Digests.sha256Hex(bytes.toByteArray());
            } catch (IOException failure) {
                throw new IllegalStateException("Cannot encode authorized stage identity", failure);
            }
        }
    }

    /** Strictly serializes each protected fragment, retaining exactly the existing exchange graph. */
    public static AuthorizedStageGraph compile(FragmentedPlan graph, SqlCompiler compiler,
            List<String> outputNames, StageTerminalPurpose terminalPurpose) {
        Objects.requireNonNull(graph, "graph");
        Objects.requireNonNull(compiler, "compiler");
        return new AuthorizedStageGraph(terminalPurpose,
                AuthorizedStageExchangeBinder.bind(graph, compiler, outputNames), graph.transfers());
    }

    /**
     * Verifies actual frozen wire schemas during replay; never repairs or recompiles persisted plans.
     * @param plans exact serialized canonical plan per stage
     * @param transfers frozen exchange edges
     * @throws IllegalArgumentException for missing plans or inconsistent canonical wire contracts
     */
    public static void validateExchangeContracts(Map<Integer, SerializedPlanFragment> plans,
            List<StageTransfer> transfers) {
        AuthorizedStageExchangeBinder.validate(Map.copyOf(plans), List.copyOf(transfers));
    }

    /** Rechecks persisted skew eligibility in the same pass that verifies the canonical exchange contracts. */
    public static void validateExchangeContracts(Map<Integer, SerializedPlanFragment> plans,
            List<StageTransfer> transfers, Map<Integer, List<String>> splittableHashInputs) {
        AuthorizedStageExchangeBinder.validate(
                Map.copyOf(plans), List.copyOf(transfers), Map.copyOf(splittableHashInputs));
    }

    /** Binds a live consumer to the canonical schemas of its dispatched producer plans. */
    public static CompiledStagePlan bindLiveExchangeInputs(int stageId, CompiledStagePlan consumer,
            List<StageTransfer> incoming, Map<Integer, List<ByteString>> producerPlans) {
        return AuthorizedStageExchangeBinder.bindLive(stageId, consumer, incoming, producerPlans);
    }

    /** Verifies the live hybrid reducer's exact tagged producer schema before merge binding. */
    public static CompiledStagePlan bindLiveHybridRetrievalInput(int stageId, CompiledStagePlan consumer,
            List<StageTransfer> incoming, Map<Integer, List<ByteString>> producerPlans) {
        return AuthorizedStageExchangeBinder.bindLiveHybrid(stageId, consumer, incoming, producerPlans);
    }

    /** Returns a stable digest covering stage payloads, scheduling coordinates, exact sources and exchanges. */
    public String sha256() {
        try {
            var buffer = new ByteArrayOutputStream();
            try (var output = new DataOutputStream(buffer)) {
                writeText(output, terminalPurpose.name());
                output.writeInt(stages.size());
                for (var stage : stages) writeStage(output, stage);
                output.writeInt(transfers.size());
                for (var transfer : transfers) writeTransfer(output, transfer);
            }
            return Sha256Digests.sha256Hex(buffer.toByteArray());
        } catch (IOException failure) {
            throw new IllegalStateException("Cannot encode authorized graph identity", failure);
        }
    }

    private static void writeStage(DataOutputStream output, SerializedStage stage) throws IOException {
        output.writeInt(stage.stageId());
        output.writeInt(stage.parallelism());
        writeText(output, stage.taskType());
        output.writeBoolean(stage.coalescibleHashInputs());
        output.writeInt(stage.splittableHashInputs().size());
        for (String exchange : stage.splittableHashInputs()) writeText(output, exchange);
        byte[] plan = stage.serializedPlan().planBytes();
        output.writeInt(plan.length);
        output.write(plan);
        output.writeInt(stage.sources().size());
        for (var source : stage.sources()) {
            writeText(output, source.qualifiedName());
            output.writeInt(source.tableColumns().size());
            for (String column : source.tableColumns()) writeText(output, column);
        }
        output.writeInt(stage.outputNames().size());
        for (String name : stage.outputNames()) writeText(output, name);
        output.writeInt(stage.resultColumnModels().size());
        for (var model : stage.resultColumnModels()) {
            output.writeInt(model.columnIndex());
            writeText(output, model.modelName());
        }
        output.writeInt(stage.resultColumnTypes().size());
        for (var type : stage.resultColumnTypes()) {
            byte[] bytes = type.toByteArray();
            output.writeInt(bytes.length);
            output.write(bytes);
        }
        output.writeInt(stage.serializedPlan().retrievalTopKHints().size());
        for (var hint : stage.serializedPlan().retrievalTopKHints()) {
            writeText(output, hint.kind().name());
            writeText(output, hint.sourceKey());
            output.writeInt(hint.scoreFieldIndex());
            output.writeInt(hint.candidateLimit());
            writeText(output, hint.scoreDirection().name());
            output.writeInt(hint.stableKeyFieldIndexes().size());
            for (int key : hint.stableKeyFieldIndexes()) output.writeInt(key);
            byte[] schema = hint.candidateSchema();
            output.writeInt(schema.length);
            output.write(schema);
        }
        output.writeInt(stage.serializedPlan().aiInvocationHints().size());
        for (var hint : stage.serializedPlan().aiInvocationHints()) {
            writeText(output, hint.invocationId());
            writeText(output, hint.functionName());
            writeText(output, hint.modelName());
            writeText(output, hint.operation().name());
            output.writeBoolean(hint.mediaInput());
        }
    }

    private static void writeTransfer(DataOutputStream output, StageTransfer edge) throws IOException {
        output.writeInt(edge.upstreamStageId());
        output.writeInt(edge.downstreamStageId());
        writeText(output, edge.exchangeId());
        writeText(output, edge.shuffleType().name());
        output.writeInt(edge.partitionCount());
        output.writeInt(edge.batchSerde().getNumber());
        output.writeBoolean(edge.requireComplete());
        output.writeInt(edge.distributionKeys().size());
        for (int key : edge.distributionKeys()) output.writeInt(key);
    }

    private static void writeText(DataOutputStream output, String text) throws IOException {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        output.writeInt(bytes.length);
        output.write(bytes);
    }

    private static void validate(List<SerializedStage> stages, List<StageTransfer> edges) {
        Map<Integer, SerializedStage> byId = new HashMap<>();
        for (var stage : stages) {
            if (byId.put(stage.stageId(), stage) != null) throw new IllegalArgumentException("Duplicate stage id");
        }
        if (stages.isEmpty() || stages.stream().filter(stage -> "OUTPUT".equals(stage.taskType())).count() != 1) {
            throw new IllegalArgumentException("Authorized graph requires one terminal output stage");
        }
        Set<String> exchanges = new HashSet<>();
        Map<Integer, List<Integer>> downstream = new HashMap<>();
        Map<Integer, Integer> inDegree = new HashMap<>();
        byId.keySet().forEach(id -> inDegree.put(id, 0));
        for (var edge : edges) {
            var producer = byId.get(edge.upstreamStageId());
            var consumer = byId.get(edge.downstreamStageId());
            if (producer == null || consumer == null || !exchanges.add(edge.exchangeId())
                    || producer.stageId() == consumer.stageId() || !edge.requireComplete()
                    || edge.partitionCount() != consumer.parallelism() || "OUTPUT".equals(producer.taskType())) {
                throw new IllegalArgumentException("Authorized graph contains an invalid exchange edge");
            }
            downstream.computeIfAbsent(producer.stageId(), ignored -> new ArrayList<>()).add(consumer.stageId());
            inDegree.compute(consumer.stageId(), (ignored, count) -> count + 1);
        }
        for (var stage : stages) {
            if (!"OUTPUT".equals(stage.taskType()) && !downstream.containsKey(stage.stageId())) {
                throw new IllegalArgumentException("Authorized graph contains a detached compute stage");
            }
        }
        var ready = new ArrayDeque<Integer>();
        inDegree.forEach((id, count) -> { if (count == 0) ready.add(id); });
        int visited = 0;
        while (!ready.isEmpty()) {
            int id = ready.remove();
            visited++;
            for (int target : downstream.getOrDefault(id, List.of())) {
                if (inDegree.compute(target, (ignored, count) -> count - 1) == 0) ready.add(target);
            }
        }
        if (visited != stages.size()) throw new IllegalArgumentException("Authorized graph contains a cycle");
    }
}
