package org.pangrova.coordinator.query.execution.dispatch.dag.retrieval;

import org.pangrova.planner.api.enums.RetrievalKind;
import org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers;
import org.pangrova.execution.stage.enums.RetrievalSourceKind;
import org.pangrova.execution.stage.intent.RerankIntent;
import org.pangrova.execution.stage.intent.RetrievalMergeIntent;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.NamedStruct;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.planner.api.retrieval.RetrievalTopKPlanHint;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.retrieval.RerankSpec;
import org.pangrova.protocol.retrieval.RerankPlanBinder;
import org.pangrova.protocol.retrieval.RetrievalFanOutSpec;
import org.pangrova.protocol.retrieval.RetrievalFanOutPlanBinder;
import org.pangrova.protocol.retrieval.RetrievalMergeSpec;
import org.pangrova.protocol.retrieval.RetrievalMergePlanBinder;
import org.pangrova.protocol.retrieval.RetrievalTopKSpec;
import org.pangrova.protocol.retrieval.RetrievalTopKPlanBinder;
import org.pangrova.protocol.v2.ScoreDirection;

/** Binds planner retrieval intents to canonical protocol operator bindings. */
public final class RetrievalPlanBinder {
    private static final double GRAPH_RECALL = 0.95;
    private static final double QUANTIZED_RECALL = 0.90;

    private RetrievalPlanBinder() {}

    /** Binds stage-local retrieval operators. */
    public static BoundExecutionPlan bindTypedCapabilities(
            SerializedPlanFragment fragment, String queryId, int stageId,
            Map<String, ResolvedRetrievalGeneration> retrievalArtifacts) {
        List<RetrievalTopKSpec> bindings = fragment.retrievalTopKHints().stream()
                .map(hint -> toStageTopKSpec(hint, retrievalArtifacts))
                .toList();
        return RetrievalTopKPlanBinder.bindExecution(
                fragment.planBytes(), bindings, stagePrefix(queryId, stageId));
    }

    /** Binds a distributed fan-out, merge, and optional rerank stage. */
    public static BoundExecutionPlan bindDistributed(
            DistributedRetrieval request) {
        requireOperations(request);
        RetrievalTopKPlanHint hint = requireSingleHint(request);
        if (!request.outputStage() && request.mergeIntent().isEmpty()) {
            return bindTypedCapabilities(
                    request.fragment(), request.queryId(), request.stageId(),
                    request.artifacts());
        }
        requireValidOutputStage(request);
        if (request.outputStage() && request.mergeIntent().isEmpty()) {
            return bindRerankOnly(request, hint);
        }
        return bindMerge(request, hint, request.mergeIntent().orElseThrow());
    }

    /** Returns whether this stage needs the distributed retrieval contract. */
    public static boolean shouldBindDistributed(
            SerializedPlanFragment fragment,
            boolean outputStage,
            boolean hasNoSplits) {
        if (fragment.retrievalTopKHints().isEmpty()) {
            return false;
        }
        if (outputStage) {
            if (!hasNoSplits) {
                throw validationFailure(
                        "Distributed retrieval output must be a split-free "
                                + "singleton Native stage");
            }
            return true;
        }
        return fragment.retrievalTopKHints().stream().anyMatch(
                hint -> hint.kind() != RetrievalKind.EXACT);
    }

    private static BoundExecutionPlan bindMerge(
            DistributedRetrieval request,
            RetrievalTopKPlanHint hint,
            RetrievalMergeIntent merge) {
        RetrievalMergeSpec mergeBinding = toMergeSpec(hint, merge);
        if (request.outputStage() && request.hasNoSplits()) {
            return bindFinalMerge(request, hint, merge, mergeBinding);
        }
        List<RetrievalFanOutSpec.Source> sources = merge.sources().stream()
                .map(source -> new RetrievalFanOutSpec.Source(
                        source.sourceId(),
                        toSourceTopKSpec(hint, source, request.artifacts())))
                .toList();
        return RetrievalFanOutPlanBinder.bindExecution(
                request.fragment().planBytes(),
                new RetrievalFanOutSpec(sources),
                request.idPrefix());
    }

    private static BoundExecutionPlan bindFinalMerge(
            DistributedRetrieval request,
            RetrievalTopKPlanHint hint,
            RetrievalMergeIntent merge,
            RetrievalMergeSpec mergeBinding) {
        int finalLimit = request.rerankIntent().map(RerankIntent::outputLimit)
                .orElse(merge.outputLimit());
        BoundExecutionPlan merged = RetrievalMergePlanBinder.bindFinalTopKExecution(
                request.fragment().planBytes(), mergeBinding, finalLimit,
                request.idPrefix() + "-merge");
        if (request.rerankIntent().isEmpty()) {
            return merged;
        }
        BoundExecutionPlan reranked = RerankPlanBinder.bindExecution(
                merged.planBytes(),
                toRerankSpec(hint, request.rerankIntent().orElseThrow()),
                request.idPrefix() + "-rerank");
        List<org.pangrova.protocol.v2.OperatorBinding> operators =
                new ArrayList<>(merged.operatorBindings());
        operators.addAll(reranked.operatorBindings());
        return new BoundExecutionPlan(reranked.planBytes(), operators);
    }

    private static BoundExecutionPlan bindRerankOnly(
            DistributedRetrieval request, RetrievalTopKPlanHint hint) {
        RerankSpec rerank = toRerankSpec(
                hint, request.rerankIntent().orElseThrow());
        return RerankPlanBinder.bindFinalTopKExecution(
                request.fragment().planBytes(), rerank,
                request.idPrefix() + "-rerank");
    }

    private static RetrievalMergeSpec toMergeSpec(
            RetrievalTopKPlanHint hint, RetrievalMergeIntent merge) {
        RetrievalTopKSpec representative = toTopKSpec(
                hint, toScoreDirection(hint), Optional.empty(),
                hint.candidateLimit(), hint.candidateLimit());
        NamedStruct candidateSchema =
                RetrievalFanOutPlanBinder.candidateSchema(representative);
        int sourceIdField = candidateSchema.getStruct().getTypesCount() - 1;
        return new RetrievalMergeSpec(
                merge.strategy(),
                hint.scoreFieldIndex(), sourceIdField,
                hint.stableKeyFieldIndexes(), merge.outputLimit(),
                merge.sources().size(), merge.rrfK(),
                merge.sources().stream().map(source ->
                        new RetrievalMergeSpec.Source(
                                source.sourceId(), source.scoreDirection(),
                                source.weight(), source.candidateLimit())).toList(),
                candidateSchema.toByteArray());
    }

    private static RetrievalTopKPlanHint requireSingleHint(
            DistributedRetrieval request) {
        List<RetrievalTopKPlanHint> hints = request.outputStage()
                && request.hasNoSplits()
                ? request.fragment().retrievalTopKHints()
                : request.fragment().retrievalTopKHints().stream()
                        .filter(hint -> hint.kind()
                                != RetrievalKind.EXACT)
                        .toList();
        if (hints.size() != 1) {
            throw validationFailure(
                    "Distributed retrieval requires one canonical Top-K shape per stage");
        }
        return hints.get(0);
    }

    private static void requireOperations(DistributedRetrieval request) {
        if (request.mergeIntent().isEmpty() && request.rerankIntent().isEmpty()) {
            throw new IllegalArgumentException(
                    "distributed retrieval pipeline has no operations");
        }
    }

    private static void requireValidOutputStage(DistributedRetrieval request) {
        if (request.outputStage() && !request.hasNoSplits()) {
            throw validationFailure(
                    "Distributed retrieval requires a separate complete singleton "
                            + "Native output stage");
        }
    }

    private static RetrievalTopKSpec toStageTopKSpec(
            RetrievalTopKPlanHint hint,
            Map<String, ResolvedRetrievalGeneration> artifacts) {
        ResolvedRetrievalGeneration artifact = artifacts.get(hint.sourceKey());
        int candidateLimit = artifact == null
                ? hint.candidateLimit() : artifact.intent().candidateLimit();
        return toTopKSpec(
                hint, toScoreDirection(hint), Optional.ofNullable(artifact),
                candidateLimit, hint.candidateLimit());
    }

    private static RetrievalTopKSpec toSourceTopKSpec(
            RetrievalTopKPlanHint hint,
            RetrievalMergeIntent.Source source,
            Map<String, ResolvedRetrievalGeneration> artifacts) {
        ResolvedRetrievalGeneration artifact = artifacts.get(source.sourceId());
        requireFullTextArtifact(source, artifact);
        requireCapabilityKind(source, artifact);
        return toTopKSpec(
                hint, source.scoreDirection(), Optional.ofNullable(artifact),
                source.candidateLimit(), source.candidateLimit());
    }

    private static void requireFullTextArtifact(
            RetrievalMergeIntent.Source source,
            ResolvedRetrievalGeneration artifact) {
        if (artifact == null
                && source.kind() == RetrievalSourceKind.FULL_TEXT) {
            throw new PangrovaException(
                    PangrovaErrorCode.RUNTIME_TASK_FAILED,
                    "BM25 retrieval has no immutable artifact binding: "
                            + source.sourceId());
        }
    }

    private static void requireCapabilityKind(
            RetrievalMergeIntent.Source source,
            ResolvedRetrievalGeneration artifact) {
        if (artifact == null) {
            return;
        }
        String capabilityId = artifact.intent().capability().getCapabilityId();
        boolean matches = switch (source.kind()) {
            case VECTOR -> isVectorRetrievalCapability(capabilityId);
            case FULL_TEXT -> BuiltInCapabilityIdentifiers.BM25_RETRIEVAL_ID.equals(
                    capabilityId);
        };
        if (!matches) {
            throw validationFailure(
                    "Retrieval artifact capability does not match source: "
                            + source.sourceId());
        }
    }

    private static RetrievalTopKSpec toTopKSpec(
            RetrievalTopKPlanHint hint,
            ScoreDirection direction,
            Optional<ResolvedRetrievalGeneration> retrievalArtifact,
            int candidateLimit, int outputLimit) {
        if (outputLimit > RetrievalTopKSpec.MAX_CANDIDATE_ROWS) {
            throw validationFailure("Retrieval output exceeds the bounded Native Top-K contract");
        }
        if (candidateLimit < outputLimit) {
            throw validationFailure(
                    "Retrieval source candidate limit cannot be below output Top-K");
        }
        if (retrievalArtifact.isEmpty()) {
            return RetrievalTopKSpec.exact(
                    hint.scoreFieldIndex(), outputLimit, direction,
                    hint.stableKeyFieldIndexes(), hint.candidateSchema());
        }
        ResolvedRetrievalGeneration artifact = retrievalArtifact.orElseThrow();
        boolean filtered = artifact.intent().capability().getCapabilityId().equals(
                BuiltInCapabilityIdentifiers.FILTERED_DISKANN_RETRIEVAL_ID);
        if (filtered) {
            // One task-wide expansion/rescore ceiling, not K multiplied once per file.
            candidateLimit = RetrievalWorkBudget.filteredCandidates(
                    artifact.intent(), artifact.sourceObjectCount(), Math.max(outputLimit, candidateLimit))
                    .orElseThrow(() -> validationFailure("Filtered retrieval work exceeds the bounded task contract"));
        } else if (candidateLimit > RetrievalTopKSpec.MAX_CANDIDATE_ROWS
                || !RetrievalWorkBudget.eligible(artifact.intent(), artifact.sourceObjectCount())) {
            throw validationFailure("Retrieval artifact work exceeds the bounded Native Top-K contract");
        }
        RetrievalProfile profile = retrievalProfile(
                artifact.intent().capability().getCapabilityId(), candidateLimit);
        return RetrievalTopKSpec.artifact(
                hint.scoreFieldIndex(), outputLimit, candidateLimit, direction,
                hint.stableKeyFieldIndexes(), hint.candidateSchema(),
                new RetrievalTopKSpec.PublishedGenerationInput(
                        artifact.intent().sourceId(), artifact.intent().capability(),
                        artifact.intent().invocationOptions(),
                        artifact.bindingTemplate(), profile.profileId(),
                        profile.exactRescoreLimit(), profile.requiredRecallAtK(),
                        outputLimit));
    }

    private static RerankSpec toRerankSpec(
            RetrievalTopKPlanHint hint, RerankIntent intent) {
        NamedStruct schema = parseCandidateSchema(hint);
        List<Integer> documentFields = java.util.stream.IntStream
                .range(0, schema.getNamesCount())
                .filter(index -> schema.getNames(index).equalsIgnoreCase(
                        intent.documentField()))
                .boxed()
                .toList();
        if (documentFields.size() != 1) {
            throw validationFailure(
                    "Cross-Encoder document column '" + intent.documentField()
                            + "' must occur exactly once in the bounded candidate schema");
        }
        return new RerankSpec(
                hint.scoreFieldIndex(), documentFields.get(0),
                hint.stableKeyFieldIndexes(), intent.inputLimit(),
                intent.outputLimit(), intent.modelId(), intent.modelVersion(),
                intent.modelSignature(), intent.modelBindingContract(),
                intent.modelOutputType(),
                intent.modelLimits(), intent.query(),
                hint.candidateSchema());
    }

    private static NamedStruct parseCandidateSchema(RetrievalTopKPlanHint hint) {
        try {
            return NamedStruct.parseFrom(hint.candidateSchema());
        } catch (InvalidProtocolBufferException failure) {
            throw new PangrovaException(
                    PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    "Rerank candidate schema is malformed", failure);
        }
    }

    private static ScoreDirection toScoreDirection(RetrievalTopKPlanHint hint) {
        return switch (hint.scoreDirection()) {
            case LOWER_IS_BETTER ->
                ScoreDirection.SCORE_DIRECTION_LOWER_IS_BETTER;
            case HIGHER_IS_BETTER ->
                ScoreDirection.SCORE_DIRECTION_HIGHER_IS_BETTER;
        };
    }

    private static RetrievalProfile retrievalProfile(
            String capabilityId, int candidateLimit) {
        if (BuiltInCapabilityIdentifiers.DISKANN_RETRIEVAL_ID.equals(capabilityId)) {
            return new RetrievalProfile(
                    "diskann-l2-exact-rescore", candidateLimit,
                    GRAPH_RECALL, candidateLimit);
        }
        if (BuiltInCapabilityIdentifiers.FILTERED_DISKANN_RETRIEVAL_ID.equals(capabilityId)) {
            return new RetrievalProfile("diskann-filtered-l2-exact-rescore", candidateLimit,
                    GRAPH_RECALL, candidateLimit);
        }
        if (BuiltInCapabilityIdentifiers.HNSW_RETRIEVAL_ID.equals(capabilityId)) {
            return new RetrievalProfile(
                    "hnsw-metric-exact-rescore", candidateLimit,
                    GRAPH_RECALL, candidateLimit);
        }
        if (BuiltInCapabilityIdentifiers.IVF_PQ_RETRIEVAL_ID.equals(capabilityId)) {
            return new RetrievalProfile(
                    "ivfpq-metric-exact-rescore", candidateLimit,
                    QUANTIZED_RECALL, candidateLimit);
        }
        if (BuiltInCapabilityIdentifiers.BM25_RETRIEVAL_ID.equals(capabilityId)) {
            return new RetrievalProfile(
                    "bm25-shard-exact", candidateLimit, 1.0, candidateLimit);
        }
        throw new PangrovaException(
                PangrovaErrorCode.RUNTIME_TASK_FAILED,
                "No retrieval execution profile for capability=" + capabilityId);
    }

    private static boolean isVectorRetrievalCapability(String capabilityId) {
        return BuiltInCapabilityIdentifiers.DISKANN_RETRIEVAL_ID.equals(capabilityId)
                || BuiltInCapabilityIdentifiers.FILTERED_DISKANN_RETRIEVAL_ID.equals(capabilityId)
                || BuiltInCapabilityIdentifiers.HNSW_RETRIEVAL_ID.equals(capabilityId)
                || BuiltInCapabilityIdentifiers.IVF_PQ_RETRIEVAL_ID.equals(capabilityId);
    }

    private static String stagePrefix(String queryId, int stageId) {
        return queryId + "-stage-" + stageId;
    }

    private static PangrovaException validationFailure(String message) {
        return new PangrovaException(
                PangrovaErrorCode.PLANNER_VALIDATION_FAILURE, message);
    }

    /** Immutable distributed retrieval binding request. */
    public record DistributedRetrieval(
            SerializedPlanFragment fragment,
            String queryId,
            int stageId,
            boolean outputStage,
            boolean hasNoSplits,
            Optional<RetrievalMergeIntent> mergeIntent,
            Optional<RerankIntent> rerankIntent,
            Map<String, ResolvedRetrievalGeneration> artifacts) {

        public DistributedRetrieval {
            artifacts = Map.copyOf(artifacts);
        }

        String idPrefix() {
            return stagePrefix(queryId, stageId);
        }
    }

    private record RetrievalProfile(
            String profileId,
            int exactRescoreLimit,
            double requiredRecallAtK,
            int recallK) {}
}
