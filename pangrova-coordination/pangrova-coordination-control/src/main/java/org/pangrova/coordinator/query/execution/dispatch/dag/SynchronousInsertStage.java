package org.pangrova.coordinator.query.execution.dispatch.dag;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.query.stage.StageDAG;
import org.pangrova.coordinator.query.execution.SynchronousInsertObservation;
import org.pangrova.execution.stage.QueryExecutionScope;
import org.pangrova.planner.analysis.CompiledStagePlan;
import org.pangrova.planner.analysis.GeneratedSynchronousInsertProof;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.capability.CapabilityIdentities;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.CoveragePolicy;
import org.pangrova.protocol.v2.FallbackPolicy;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.RetryClass;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;

import java.util.List;

/** Query-local observation of the exact Native synchronous INSERT input; not a commit or permission receipt. */
final class SynchronousInsertStage {
    private final GeneratedSynchronousInsertProof proof;
    private final String queryId;
    private final List<OperatorBinding> bindings;

    private SynchronousInsertStage(GeneratedSynchronousInsertProof proof, String queryId,
            List<OperatorBinding> bindings) {
        this.proof = proof;
        this.queryId = queryId;
        this.bindings = List.copyOf(bindings);
    }

    /** One terminal writer is the only presently observed layout. */
    static void requireTopology(SynchronousInsertObservation observation, StageDAG dag, QueryExecutionScope scope) {
        var proof = observation.proof();
        var write = scope == null ? null : scope.writeConfig();
        if (write == null || !"INSERT".equals(write.writeMode())
                || !proof.declaration().table().toString().equals(write.targetTable())
                || scope.materializationScan().isPresent() || dag.stages().size() != 1
                || dag.stages().get(0).stageId() != 0 || dag.stages().get(0).parallelism() != 1
                || !dag.stageEdges().isEmpty()) {
            throw invalid("Synchronous generated INSERT requires its original single Native write stage");
        }
    }

    /** Joins the original protected bytes to the model binding resolved by the ordinary stage binder. */
    static SynchronousInsertStage capture(SynchronousInsertObservation observation, String queryId,
            CompiledStagePlan compiled, BoundExecutionPlan bound) {
        var proof = observation.proof();
        if (queryId == null || queryId.isBlank()
                || !proof.planSha256().equals(Sha256Digests.sha256Hex(compiled.plan().toByteArray()))
                || !proof.planSha256().equals(Sha256Digests.sha256Hex(bound.planBytes()))) {
            throw invalid("Synchronous generated INSERT stage differs from its original protected write input");
        }
        for (var target : proof.targets()) {
            var matches = bound.operatorBindings().stream()
                    .filter(binding -> binding.getPlanNodeId().equals(target.invocationId())).toList();
            if (matches.size() != 1) {
                throw invalid("Synchronous generated INSERT requires its exact governed model binding");
            }
            var model = observation.definition().models().stream()
                    .filter(value -> value.logicalName().equals(target.logicalModelName())).findFirst().orElseThrow();
            requireModel(target, model, matches.get(0));
        }
        return new SynchronousInsertStage(proof, queryId, bound.operatorBindings());
    }

    private static void requireModel(GeneratedSynchronousInsertProof.Target target,
            ModelSnapshot original, OperatorBinding binding) {
        var model = binding.getModel();
        var policy = binding.getExecutionPolicy();
        if (!binding.hasModel() || !CapabilityIdentities.matches(binding.getCapability(),
                BuiltInCapabilityCatalog.aiEmbeddingPlanRef())
                || !model.getModel().getId().equals(target.logicalModelName())
                || !model.getModel().getVersion().equals(original.deploymentVersion())
                || !java.util.HexFormat.of().formatHex(model.getModel().getSignatureSha256().toByteArray())
                        .equals(original.signature()) || model.getBindingContractSha256().size() != 32
                || VectorLogicalType.requireDimension(model.getOutputType()) != target.vectorDimension()
                || policy.getCoveragePolicy() != CoveragePolicy.COVERAGE_POLICY_REQUIRE_COMPLETE
                || policy.getFallbackPolicy() != FallbackPolicy.FALLBACK_POLICY_FORBID
                || policy.getRetryClass() != RetryClass.RETRY_CLASS_PROVIDER_IDEMPOTENCY_KEY
                || !policy.getIdempotencyKey().equals(target.invocationId())) {
            throw invalid("Synchronous generated INSERT model differs from its exact declared output");
        }
    }

    /** Observes the actual write task before the normal issuance path; never establishes successful execution. */
    void requireTask(TaskRequest task) {
        requireTaskInput(task);
        if (task.getDeadlineEpochMs() <= 0 || task.getOperatorBindingsCount() != bindings.size()) {
            throw invalid("Synchronous generated INSERT task requires its original execution bindings");
        }
        for (int index = 0; index < bindings.size(); index++) {
            var original = bindings.get(index);
            var policy = original.getExecutionPolicy().toBuilder().setDeadlineEpochMs(task.getDeadlineEpochMs());
            if (policy.getRetryClass() == RetryClass.RETRY_CLASS_PROVIDER_IDEMPOTENCY_KEY) {
                policy.setIdempotencyKey(queryId + ":0:0:" + original.getPlanNodeId());
            }
            if (!task.getOperatorBindings(index).equals(original.toBuilder().setExecutionPolicy(policy).build())) {
                throw invalid("Synchronous generated INSERT task lost the resolved model or execution limits");
            }
        }
    }

    private void requireTaskInput(TaskRequest task) {
        var attempt = task.getAttempt();
        var write = task.getExecutionOptions().getWrite();
        var checksum = ProtocolChecksums.sha256(task.getSubstraitPlan());
        if (task.getTaskKind() != TaskKind.TASK_KIND_WRITE || !attempt.getQueryOrJobId().equals(queryId)
                || attempt.getStageId() != 0 || attempt.getPartitionId() != 0 || attempt.getTaskId().isBlank()
                || !task.getExecutionOptions().hasWrite() || !"INSERT".equals(write.getWriteMode())
                || !write.getTargetTable().equals(proof.declaration().table().toString())
                || !proof.planSha256().equals(java.util.HexFormat.of().formatHex(checksum.getDigest().toByteArray()))
                || !task.getSubstraitPlanChecksum().equals(checksum)) {
            throw invalid("Synchronous generated INSERT task differs from its observed write stage");
        }
    }

    private static IllegalArgumentException invalid(String message) { return new IllegalArgumentException(message); }
}
