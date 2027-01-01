package org.pangrova.coordinator.feature;

import org.pangrova.ai.api.model.AiModelKind;
import org.pangrova.coordinator.query.execution.dispatch.dag.binding.AiInvocationOperatorBinder;
import org.pangrova.coordinator.query.execution.dispatch.dag.binding.DAGStagePlanBinder;
import org.pangrova.coordinator.query.execution.dispatch.dag.retrieval.RetrievalPlanBinder;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.api.enums.AiInvocationOperation;
import org.pangrova.planner.api.enums.RetrievalKind;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.v2.LogicalType;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Resolves the exact model, retrieval and result-column bindings of one governed export stage
 * graph. Model usage and deployment identity come from the existing query placement authority, the
 * immutable model incarnation comes from the model registry owner, retrieval comes from the
 * existing retrieval plan binder and result columns from the existing DAG stage binder. Nothing
 * here infers a model version, a permission or a measurement.
 */
public final class FeatureExportBindingResolver {

    /** Original authenticated subject of the export request; never re-derived from the source query. */
    public record Scope(String tenantId, UserIdentity user, Instant deadline) {
        public Scope {
            if (tenantId == null || tenantId.isBlank()) {
                throw new IllegalArgumentException("Export binding scope requires its authenticated tenant");
            }
            Objects.requireNonNull(user, "user");
            Objects.requireNonNull(deadline, "deadline");
        }
    }

    private final WorkerSelector workers;
    private final FeatureExportModelIdentity identities;

    public FeatureExportBindingResolver(WorkerSelector workers, FeatureExportModelIdentity identities) {
        this.workers = Objects.requireNonNull(workers, "workers");
        this.identities = Objects.requireNonNull(identities, "identities");
    }

    /**
     * Resolves every protected stage of the graph that invokes a model or retrieval operator.
     *
     * @param graph exact authorized stage graph of the compiled export source
     * @param scope original export request identity and deadline
     * @param stagePrefix stable prefix for canonical retrieval operator identities
     * @throws IllegalArgumentException when a model is not exactly current or a retrieval operator
     *         has no frozen immutable generation to bind
     */
    public FeatureExportBindings resolve(AuthorizedStageGraph graph, Scope scope, String stagePrefix) {
        Objects.requireNonNull(graph, "graph");
        Objects.requireNonNull(scope, "scope");
        if (stagePrefix == null || stagePrefix.isBlank()) {
            throw new IllegalArgumentException("Export binding requires a stable stage identity prefix");
        }
        var stages = new TreeMap<Integer, BoundExecutionPlan>();
        var models = new TreeMap<String, ModelSnapshot>();
        for (var stage : graph.stages()) {
            var hints = stage.serializedPlan().aiInvocationHints();
            var retrieval = stage.serializedPlan().retrievalTopKHints();
            if (hints.isEmpty() && retrieval.isEmpty()) {
                continue;
            }
            var operators = new ArrayList<OperatorBinding>();
            var modelOutputTypes = new HashMap<String, LogicalType>();
            for (var hint : hints) {
                var binding = AiInvocationOperatorBinder.bindTemplate(hint, workers, scope.user());
                var snapshot = identities.require(scope.tenantId(), scope.user(),
                        modelKind(hint.operation()), hint.modelName(), scope.deadline());
                requireCurrentModel(hint.modelName(), binding, snapshot);
                var prior = models.putIfAbsent(hint.modelName(), snapshot);
                if (prior != null && !prior.equals(snapshot)) {
                    throw new IllegalArgumentException(
                            "Export model identity changed between stages: " + hint.modelName());
                }
                operators.add(binding);
                if (hint.operation() == AiInvocationOperation.EMBEDDING) {
                    modelOutputTypes.put(hint.modelName(), binding.getModel().getOutputType());
                }
            }
            byte[] plan = stage.serializedPlan().planBytes();
            if (!retrieval.isEmpty()) {
                // An approximate or full-text source must bind its exact published generation for the
                // original snapshot. A durable export carries no such intent, so it stays fail-closed
                // instead of silently degrading to a different index or corpus.
                if (retrieval.stream().anyMatch(hint -> hint.kind() != RetrievalKind.EXACT)) {
                    throw new IllegalArgumentException(
                            "Export retrieval requires its exact published generation intent: stage "
                                    + stage.stageId());
                }
                var bound = RetrievalPlanBinder.bindTypedCapabilities(stage.serializedPlan(), stagePrefix,
                        stage.stageId(), java.util.Map.of());
                plan = bound.planBytes();
                operators.addAll(bound.operatorBindings());
            }
            stages.put(stage.stageId(), new BoundExecutionPlan(plan, List.copyOf(operators),
                    DAGStagePlanBinder.bindResultColumnTypes(stage, java.util.Map.copyOf(modelOutputTypes))));
        }
        return stages.isEmpty() ? FeatureExportBindings.NONE
                : new FeatureExportBindings(stages, List.copyOf(models.values()));
    }

    private static AiModelKind modelKind(AiInvocationOperation operation) {
        return switch (operation) {
            case EMBEDDING -> AiModelKind.EMBEDDING;
            case TEXT_GENERATION -> AiModelKind.AI_COMPLETE;
            case MULTIMODAL_GENERATION -> AiModelKind.MULTIMODAL;
        };
    }

    private static void requireCurrentModel(String modelName, OperatorBinding binding, ModelSnapshot snapshot) {
        var ref = binding.getModel().getModel();
        if (!snapshot.logicalName().equals(modelName)
                || !snapshot.deploymentVersion().equals(ref.getVersion())
                || !snapshot.signature().equals(
                        HexFormat.of().formatHex(ref.getSignatureSha256().toByteArray()))) {
            throw new IllegalArgumentException(
                    "Export model registry identity differs from its bound deployment: " + modelName);
        }
    }
}
