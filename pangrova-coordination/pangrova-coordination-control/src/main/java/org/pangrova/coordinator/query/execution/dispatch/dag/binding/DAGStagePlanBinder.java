package org.pangrova.coordinator.query.execution.dispatch.dag.binding;

import org.pangrova.coordinator.query.execution.split.QuerySplit;
import org.pangrova.coordinator.indexing.read.OfficialRankedReadPlan;

import org.pangrova.planner.api.result.ResultColumnModel;

import org.pangrova.coordinator.generation.read.GeneratedValueReadResolver;
import org.pangrova.coordinator.query.execution.dispatch.dag.retrieval.ResolvedRetrievalGeneration;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.execution.authority.StageExecutionContext;
import org.pangrova.execution.stage.QueryExecutionScope;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.coordinator.query.execution.dispatch.dag.retrieval.RetrievalGenerationResolver;
import org.pangrova.coordinator.query.execution.dispatch.dag.retrieval.RetrievalPlanBinder;
import org.pangrova.coordinator.query.execution.dispatch.dag.retrieval.RetrievalPlanBinder.DistributedRetrieval;
import org.pangrova.coordinator.query.stage.StageNode;
import org.pangrova.planner.analysis.CompiledStagePlan;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.LogicalType;
import org.pangrova.protocol.v2.ResultColumnLogicalType;
import org.pangrova.common.api.annotation.Internal;

import java.util.List;
import java.util.Map;

/** Live binding phase of the one stage engine; durable replay consumes immutable bound templates. */
@Internal
public final class DAGStagePlanBinder {
    private final RetrievalGenerationResolver retrievalArtifactResolver;
    private final GeneratedValueReadResolver generatedValueReadResolver;

    /** Shares the query's canonical published artifact and generated-value resolvers. */
    public DAGStagePlanBinder(RetrievalGenerationResolver retrievalArtifactResolver,
            GeneratedValueReadResolver generatedValueReadResolver) {
        this.retrievalArtifactResolver = java.util.Objects.requireNonNull(retrievalArtifactResolver);
        this.generatedValueReadResolver = generatedValueReadResolver;
    }

    /** Authenticated live compilation metadata for one exact stage. */
    public record Input(CompiledStagePlan compiled, StageNode plan,
            StageSplitFetcher.FetchedSplits fetched, QueryExecutionScope queryContext,
            QuerySession session, WorkerSelector workerSelector, boolean outputStage) {
        public Input {
            java.util.Objects.requireNonNull(fetched, "Live stage binding requires its acquired split sources");
            java.util.Objects.requireNonNull(session, "Live stage binding requires a query session");
        }
    }

    /** Resolves live protected-stage bindings through the canonical model/artifact ports. */
    public BoundExecutionPlan bind(Input input) {
        var compiled = input.compiled();
        var plan = input.plan();
        var splits = input.fetched().splits();
        var queryContext = input.queryContext();
        if (plan.stagePlan() instanceof OfficialRankedReadPlan.LiveStage ranked) {
            if (!input.outputStage() || queryContext == null || queryContext.writeConfig() != null
                    || !queryContext.retrievalArtifacts().isEmpty() || queryContext.retrievalMerge().isPresent()
                    || queryContext.rerank().isPresent()) {
                throw new IllegalStateException("Private ranked read cannot use replacement artifact bindings");
            }
            return ranked.bound(input.session(), compiled);
        }
        BoundExecutionPlan generated;
        if (generatedValueReadResolver == null || splits.isEmpty()) {
            generated = new BoundExecutionPlan(compiled.plan().toByteArray(), List.of());
        } else {
            var sources = input.fetched().sources();
            sources.requireCurrent();
            generated = generatedValueReadResolver.bindReadOverlays(compiled.plan(), input.session(),
                    splits.stream().map(QuerySplit::data).toList(), sources.descriptors());
        }
        boolean outputStage = input.outputStage();
        // A raw Blob is not an input capability of a protected scalar SELECT. Use
        // the existing relational liveness pass before the original dispatch,
        // journal/template, plan hash and Worker admission seal are produced.
        if (input.fetched().selected().isPresent() && !splits.isEmpty()) {
            var first = splits.get(0).data().getFileDetail().getScanPartition().getProtectedLanceSqlPin();
            if (!first.isEmpty() && org.pangrova.protocol.catalog.ProtectedLanceTaskContract.Pin.decode(first).mode() == 2) {
                if (!outputStage || plan.stageId() != 0 || queryContext == null || queryContext.writeConfig() != null
                        || !generated.operatorBindings().isEmpty() || !compiled.retrievalTopKHints().isEmpty()
                        || !compiled.aiInvocationHints().isEmpty() || !queryContext.retrievalArtifacts().isEmpty()
                        || queryContext.retrievalMerge().isPresent() || queryContext.rerank().isPresent()
                        || splits.stream().anyMatch(s -> !s.data().getFileDetail().getScanPartition().getProtectedLanceSqlPin().equals(first))) {
                    throw new SecurityException("Protected scalar input requires its single original logical output stage");
                }
                input.fetched().sources().requireCurrent();
                generated = ProtectedScalarStageProjection.narrow(generated);
            }
        }
        if (compiled.retrievalTopKHints().isEmpty() && compiled.aiInvocationHints().isEmpty()) {
            List<ResultColumnLogicalType> resultTypes = outputStage
                    ? bindResultColumnTypes(plan.stagePlan(), Map.of())
                    : List.of();
            return resultTypes.isEmpty()
                    ? generated
                    : new BoundExecutionPlan(generated.planBytes(), generated.operatorBindings(), resultTypes);
        }
        SerializedPlanFragment readable = new SerializedPlanFragment(generated.planBytes(),
                compiled.retrievalTopKHints(), compiled.aiInvocationHints());
        Map<String, ResolvedRetrievalGeneration> artifacts =
                queryContext == null ? Map.of() : retrievalArtifactResolver.resolve(readable,
                        queryContext.retrievalArtifacts(), queryContext.retrievalMerge(), splits,
                        queryContext.execution() instanceof StageExecutionContext.Live live
                                ? live.queryAnchor().map(anchor ->
                                        new org.pangrova.generation.publication.read.PublishedGenerationBindingResolver
                                                .LiveRead(anchor, live.principal()))
                                : java.util.Optional.empty());
        BoundExecutionPlan retrievalPlan = bindRetrieval(
                readable, input.session().queryId(), plan.stageId(), outputStage,
                splits.isEmpty(), queryContext, artifacts);
        compiled.requireResolvedFullText(retrievalPlan);
        List<org.pangrova.protocol.v2.OperatorBinding> operators =
                new java.util.ArrayList<>(generated.operatorBindings());
        operators.addAll(retrievalPlan.operatorBindings());
        Map<String, LogicalType> modelOutputTypes = new java.util.HashMap<>();
        compiled.aiInvocationHints().forEach(hint -> {
            var binding = AiInvocationOperatorBinder.bindQuery(
                    hint, input.workerSelector(), input.session().userIdentity());
            operators.add(binding);
            if (hint.operation() == org.pangrova.planner.api.enums.AiInvocationOperation.EMBEDDING) {
                modelOutputTypes.put(hint.modelName(), binding.getModel().getOutputType());
            }
        });
        List<ResultColumnLogicalType> resultTypes = outputStage
                ? bindResultColumnTypes(plan.stagePlan(), modelOutputTypes)
                : List.of();
        return new BoundExecutionPlan(
                retrievalPlan.planBytes(), operators, resultTypes);
    }

    /** Retains declared storage vectors and binds only exact-model vector output intents. */
    public static List<ResultColumnLogicalType> bindResultColumnTypes(
            org.pangrova.planner.analysis.StagePlanAccess fragment,
            Map<String, LogicalType> modelOutputTypes) {
        Map<Integer, ResultColumnLogicalType> columns = new java.util.TreeMap<>();
        for (var column : fragment.resultColumnTypes()) {
            VectorLogicalType.requireStorageDimension(column.getLogicalType());
            addResultColumn(columns, column, fragment.fieldNames().size());
        }
        for (var column : fragment.resultColumnModels()) {
            addResultColumn(columns, resultColumnType(column, modelOutputTypes), fragment.fieldNames().size());
        }
        return List.copyOf(columns.values());
    }

    private static void addResultColumn(Map<Integer, ResultColumnLogicalType> columns,
            ResultColumnLogicalType column, int width) {
        if (column.getColumnIndex() < 0 || column.getColumnIndex() >= width
                || columns.putIfAbsent(column.getColumnIndex(), column) != null) {
            throw new IllegalArgumentException("Result logical types have an invalid or duplicate output ordinal");
        }
    }

    private static ResultColumnLogicalType resultColumnType(
            ResultColumnModel column,
            Map<String, LogicalType> modelOutputTypes) {
        LogicalType type = modelOutputTypes.get(column.modelName());
        if (type == null) {
            throw new IllegalStateException(
                    "VECTOR result column has no bound model: " + column.modelName());
        }
        VectorLogicalType.requireDimension(type);
        return ResultColumnLogicalType.newBuilder()
                .setColumnIndex(column.columnIndex())
                .setLogicalType(type)
                .build();
    }

    private static BoundExecutionPlan bindRetrieval(
            SerializedPlanFragment serialized,
            String queryId,
            int stageId,
            boolean outputStage,
            boolean hasNoSplits,
            QueryExecutionScope context,
            Map<String, ResolvedRetrievalGeneration> artifacts) {
        boolean hasPipeline = context != null
                && (context.retrievalMerge().isPresent()
                        || context.rerank().isPresent());
        if (hasPipeline && RetrievalPlanBinder.shouldBindDistributed(
                serialized, outputStage, hasNoSplits)) {
            return RetrievalPlanBinder.bindDistributed(new DistributedRetrieval(
                    serialized, queryId, stageId, outputStage, hasNoSplits,
                    context.retrievalMerge(), context.rerank(), artifacts));
        }
        return RetrievalPlanBinder.bindTypedCapabilities(
                serialized, queryId, stageId, artifacts);
    }
}
