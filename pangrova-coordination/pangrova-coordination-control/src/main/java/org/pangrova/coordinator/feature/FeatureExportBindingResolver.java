package org.pangrova.coordinator.feature;

import org.pangrova.ai.api.model.AiModelKind;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.query.execution.dispatch.dag.binding.AiInvocationOperatorBinder;
import org.pangrova.coordinator.query.execution.dispatch.dag.binding.DAGStagePlanBinder;
import org.pangrova.coordinator.query.execution.dispatch.dag.retrieval.ResolvedRetrievalGeneration;
import org.pangrova.coordinator.query.execution.dispatch.dag.retrieval.RetrievalPlanBinder;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.execution.stage.intent.RetrievalGenerationIntent;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.api.enums.AiInvocationOperation;
import org.pangrova.planner.api.enums.RetrievalKind;
import org.pangrova.planner.api.retrieval.RetrievalTopKPlanHint;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers;
import org.pangrova.protocol.capability.CapabilityIdentities;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.v2.CapabilityRef;
import org.pangrova.protocol.v2.ExecutionMode;
import org.pangrova.protocol.v2.LogicalType;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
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
    private final FeatureExportRetrievalGenerations retrievals;

    public FeatureExportBindingResolver(WorkerSelector workers, FeatureExportModelIdentity identities) {
        this(workers, identities, null);
    }

    /** Enables exact published retrieval binding only when the retrieval generation owner is installed. */
    public FeatureExportBindingResolver(WorkerSelector workers, FeatureExportModelIdentity identities,
            FeatureExportRetrievalGenerations retrievals) {
        this.workers = Objects.requireNonNull(workers, "workers");
        this.identities = Objects.requireNonNull(identities, "identities");
        this.retrievals = retrievals;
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
        return resolve(graph, scope, stagePrefix, List.of());
    }

    /**
     * Resolves protected stages using exact frozen retrieval generation intents issued by the
     * planner/execution owner for this same compiled export source. A non-exact retrieval stage
     * without its exact, current published generation intent stays fail-closed.
     */
    public FeatureExportBindings resolve(AuthorizedStageGraph graph, Scope scope, String stagePrefix,
            List<RetrievalGenerationIntent> frozenRetrievals) {
        Objects.requireNonNull(graph, "graph");
        Objects.requireNonNull(scope, "scope");
        Objects.requireNonNull(frozenRetrievals, "frozenRetrievals");
        if (stagePrefix == null || stagePrefix.isBlank()) {
            throw new IllegalArgumentException("Export binding requires a stable stage identity prefix");
        }
        var frozen = indexFrozenRetrievals(frozenRetrievals);
        var consumed = new HashSet<String>();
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
                var artifacts = resolvedRetrievals(stage, retrieval, scope, frozen, consumed);
                var bound = RetrievalPlanBinder.bindTypedCapabilities(stage.serializedPlan(), stagePrefix,
                        stage.stageId(), artifacts);
                plan = bound.planBytes();
                operators.addAll(bound.operatorBindings());
            }
            stages.put(stage.stageId(), new BoundExecutionPlan(plan, List.copyOf(operators),
                    DAGStagePlanBinder.bindResultColumnTypes(stage, java.util.Map.copyOf(modelOutputTypes))));
        }
        if (!consumed.equals(frozen.keySet())) {
            var foreign = frozen.keySet().stream().filter(key -> !consumed.contains(key)).toList();
            throw new IllegalArgumentException(
                    "Frozen retrieval intent is foreign to this export graph: " + foreign);
        }
        return stages.isEmpty() ? FeatureExportBindings.NONE
                : new FeatureExportBindings(stages, List.copyOf(models.values()));
    }

    private static Map<String, RetrievalGenerationIntent> indexFrozenRetrievals(
            List<RetrievalGenerationIntent> frozenRetrievals) {
        var result = new LinkedHashMap<String, RetrievalGenerationIntent>();
        for (var intent : frozenRetrievals) {
            Objects.requireNonNull(intent, "frozen retrieval intent");
            if (result.putIfAbsent(intent.planSourceKey(), intent) != null) {
                throw new IllegalArgumentException(
                        "Duplicate frozen retrieval intent: " + intent.planSourceKey());
            }
        }
        return Map.copyOf(result);
    }

    private Map<String, ResolvedRetrievalGeneration> resolvedRetrievals(
            AuthorizedStageGraph.SerializedStage stage, List<RetrievalTopKPlanHint> retrieval,
            Scope scope, Map<String, RetrievalGenerationIntent> frozen, Set<String> consumed) {
        if (retrieval.stream().noneMatch(hint -> hint.kind() != RetrievalKind.EXACT)) {
            // Exact Top-K stays the ordinary Sort/Fetch binding and never consumes a generation.
            for (var hint : retrieval) {
                if (frozen.containsKey(hint.sourceKey())) {
                    throw new IllegalArgumentException(
                            "Exact retrieval cannot consume a frozen generation intent: " + hint.sourceKey());
                }
            }
            return Map.of();
        }
        var resolved = new LinkedHashMap<String, ResolvedRetrievalGeneration>();
        for (var hint : retrieval) {
            if (hint.kind() == RetrievalKind.EXACT) {
                if (frozen.containsKey(hint.sourceKey())) {
                    throw new IllegalArgumentException(
                            "Exact retrieval cannot consume a frozen generation intent: " + hint.sourceKey());
                }
                continue;
            }
            var intent = frozen.get(hint.sourceKey());
            if (intent == null) {
                throw new IllegalArgumentException(
                        "Export retrieval requires its exact published generation intent frozen by its planner: stage "
                                + stage.stageId() + " source " + hint.sourceKey());
            }
            if (!consumed.add(intent.planSourceKey())) {
                throw new IllegalArgumentException(
                        "Frozen retrieval intent is ambiguous across export stages: " + intent.planSourceKey());
            }
            validateFrozenIntent(intent, hint, stage, scope);
            if (retrievals == null) {
                throw new IllegalArgumentException(
                        "Export retrieval requires its exact published generation owner: stage "
                                + stage.stageId());
            }
            var generation = retrievals.resolve(intent).orElseThrow(() ->
                    new IllegalArgumentException(
                            "Export retrieval published generation is missing, stale or foreign: stage "
                                    + stage.stageId() + " artifact " + intent.artifactId()));
            validateResolvedGeneration(generation, intent, stage);
            resolved.put(intent.planSourceKey(), generation);
        }
        return Map.copyOf(resolved);
    }

    private static void validateFrozenIntent(RetrievalGenerationIntent intent, RetrievalTopKPlanHint hint,
            AuthorizedStageGraph.SerializedStage stage, Scope scope) {
        if (!intent.tenantId().equals(scope.tenantId())) {
            throw mismatch("tenant", hint);
        }
        if (!intent.planSourceKey().equals(hint.sourceKey())) {
            throw mismatch("source key", hint);
        }
        if (intent.candidateLimit() < hint.candidateLimit()) {
            throw mismatch("candidate limit", hint);
        }
        String artifactType = switch (hint.kind()) {
            case VECTOR -> GenerationOutputTypeIds.VECTOR_INDEX;
            case FULL_TEXT -> GenerationOutputTypeIds.TEXT_INDEX;
            default -> throw mismatch("kind", hint);
        };
        if (!artifactType.equals(intent.artifactType())) {
            throw mismatch("artifact type", hint);
        }
        requireCanonicalCapability(intent.capability(), hint.kind(), hint);
        var sources = stage.sources().stream()
                .filter(source -> source.relationAuthority().relation().metadataKind().isEmpty()
                        && source.relationAuthority().base().toString().equals(intent.sourceId()))
                .toList();
        if (sources.size() != 1) {
            throw mismatch("source identity", hint);
        }
        var source = sources.get(0);
        var base = source.relationAuthority().base();
        var selected = source.readBinding().orElseThrow(() -> mismatch("selected read", hint));
        requireSourceProof(selected, base, intent, hint);
        String column = sourceColumn(hint);
        boolean generated = intent.generatedVectorColumn().isPresent();
        if (generated && (hint.kind() != RetrievalKind.VECTOR
                || !intent.generatedVectorColumn().orElseThrow().equals(column))) {
            throw mismatch("generated column", hint);
        }
        boolean supported = generated ? generatedAnnColumn(selected, column)
                : org.pangrova.coordinator.indexing.PhysicalIndexColumnAuthority.supports(
                        selected, List.of(column));
        if (!supported) {
            throw mismatch("indexed column authority", hint);
        }
    }

    private static void requireSourceProof(ConnectorReadSelection selected,
            org.pangrova.connector.api.metadata.table.QualifiedTableName base,
            RetrievalGenerationIntent intent, RetrievalTopKPlanHint hint) {
        if (selected.state() != ReadSnapshotState.SNAPSHOT
                || selected.snapshotId().isEmpty()
                || !Long.toString(selected.snapshotId().getAsLong()).equals(intent.sourceSnapshot())
                || selected.declaration().declarationEvidence() != TableDeclarationEvidence.EXACT
                || !selected.declaration().metadata().table().equals(
                        new SchemaTableName(base.schema(), base.table()))
                || selected.schemaIdentity().isEmpty()
                || selected.handle().incrementalRange().isPresent()) {
            throw mismatch("selected snapshot", hint);
        }
        var proof = selected.physicalOwner()
                .map(owner -> new NativeSourceIdentity(selected.sourceIdentity(), owner.identity()))
                .orElseThrow(() -> mismatch("physical source owner", hint));
        if (!proof.equals(intent.sourceProof())) {
            throw mismatch("source proof", hint);
        }
    }

    private static String sourceColumn(RetrievalTopKPlanHint hint) {
        String prefix = switch (hint.kind()) {
            case VECTOR -> "VECTOR:";
            case FULL_TEXT -> "FULL_TEXT:";
            default -> "";
        };
        if (prefix.isEmpty() || !hint.sourceKey().startsWith(prefix)) {
            throw mismatch("source key", hint);
        }
        String column = hint.sourceKey().substring(prefix.length());
        if (column.isBlank()) {
            throw mismatch("source column", hint);
        }
        return column;
    }

    private static boolean generatedAnnColumn(ConnectorReadSelection selected, String column) {
        return GeneratedColumnMetadataCodec
                .decode(selected.declaration().requireExactDeclaration().properties())
                .getDefinitionsList().stream()
                .anyMatch(definition -> column.equals(definition.getTargetColumn())
                        && definition.getExecutionMode() == ExecutionMode.EXECUTION_MODE_ASYNC
                        && CapabilityIdentities.matches(definition.getCapability(),
                                BuiltInCapabilityCatalog.aiEmbeddingPlanRef()));
    }

    private static void requireCanonicalCapability(CapabilityRef capability, RetrievalKind kind,
            RetrievalTopKPlanHint hint) {
        String id = capability.getCapabilityId();
        if (kind == RetrievalKind.FULL_TEXT) {
            if (!BuiltInCapabilityIdentifiers.BM25_RETRIEVAL_ID.equals(id)
                    || !CapabilityIdentities.matches(capability,
                            BuiltInCapabilityCatalog.bm25RetrievalPlanRef())) {
                throw mismatch("capability version/signature", hint);
            }
            return;
        }
        CapabilityRef canonical = switch (id) {
            case BuiltInCapabilityIdentifiers.HNSW_RETRIEVAL_ID ->
                    BuiltInCapabilityCatalog.hnswRetrievalPlanRef();
            case BuiltInCapabilityIdentifiers.IVF_PQ_RETRIEVAL_ID ->
                    BuiltInCapabilityCatalog.ivfPqRetrievalPlanRef();
            case BuiltInCapabilityIdentifiers.DISKANN_RETRIEVAL_ID ->
                    BuiltInCapabilityCatalog.diskAnnRetrievalPlanRef();
            case BuiltInCapabilityIdentifiers.FILTERED_DISKANN_RETRIEVAL_ID ->
                    BuiltInCapabilityCatalog.filteredDiskAnnRetrievalPlanRef();
            default -> null;
        };
        if (canonical == null || !CapabilityIdentities.matches(capability, canonical)) {
            throw mismatch("capability version/signature", hint);
        }
    }

    private static void validateResolvedGeneration(ResolvedRetrievalGeneration generation,
            RetrievalGenerationIntent intent, AuthorizedStageGraph.SerializedStage stage) {
        if (!generation.intent().equals(intent)) {
            throw new IllegalArgumentException(
                    "Resolved retrieval generation differs from its frozen intent: stage " + stage.stageId());
        }
        var binding = generation.bindingTemplate();
        if (!binding.getArtifactId().equals(intent.artifactId())
                || !binding.getArtifactType().equals(intent.artifactType())
                || !binding.getGeneration().equals(intent.generation())
                || !binding.getSourceId().equals(intent.sourceId())
                || !binding.getSourceSnapshot().equals(intent.sourceSnapshot())) {
            throw new IllegalArgumentException(
                    "Resolved retrieval binding differs from its frozen published identity: stage "
                            + stage.stageId() + " artifact " + intent.artifactId());
        }
    }

    private static IllegalArgumentException mismatch(String field, RetrievalTopKPlanHint hint) {
        return new IllegalArgumentException(
                "Frozen retrieval intent differs from its exact " + field + ": " + hint.sourceKey());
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
