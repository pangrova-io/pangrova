package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.Expression;
import io.substrait.proto.FunctionArgument;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ProjectRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelCommon;
import io.substrait.proto.RelRoot;
import io.substrait.proto.SimpleExtensionDeclaration;
import io.substrait.proto.SimpleExtensionURN;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.CoveragePolicy;
import org.pangrova.protocol.v2.ExecutionPolicy;
import org.pangrova.protocol.v2.FallbackPolicy;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.ResultColumnLogicalType;
import org.pangrova.protocol.v2.RetryClass;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.ByteBuffer;
import java.util.List;

/** One foreground, scalar AI_EMBED invocation with exactly one literal input and one vector output. */
@Internal
public final class EmbeddingTaskContract {
    private static final String NODE = "ai-invoke-0";
    private static final String POLICY = "pangrova.policy_context_hash";
    private static final int MAX_BYTES = 2048;

    private EmbeddingTaskContract() {}

    /** This prefix, the model identity and the entire revision digest are signed together with the seal. */
    public static ByteString selection(String model, ByteString digest) {
        if (!model.matches("[A-Za-z_][A-Za-z_0-9]{0,127}") || digest.size() != 32
                || digest.equals(ByteString.copyFrom(new byte[32]))) throw denied();
        var name = ByteString.copyFromUtf8(model);
        return SubmitTaskRequest.EMBEDDING_PREFIX
                .concat(ByteString.copyFrom(ByteBuffer.allocate(4).putInt(name.size()).array()))
                .concat(name).concat(digest);
    }

    /** Worker checks the actual wire plan and model before obtaining an authenticated Meta observation. */
    public static TaskAdmissionSealRequest require(TaskRequest task, ByteString approval) {
        if (task.getSubstraitPlan().size() > MAX_BYTES) throw denied();
        try {
            var plan = Plan.parseFrom(task.getSubstraitPlan());
            if (plan.getRelationsCount() != 1) throw denied();
            var root = plan.getRelations(0).getRoot();
            var project = root.getInput().getProject();
            if (root.getNamesCount() != 1 || project.getExpressionsCount() != 1) throw denied();
            var call = project.getExpressions(0).getScalarFunction();
            if (call.getArgumentsCount() != 4) throw denied();
            String name = call.getArguments(0).getValue().getLiteral().getString();
            String input = call.getArguments(1).getValue().getLiteral().getString();
            int offset = 8 + ByteString.copyFromUtf8(name).size();
            if (approval.size() <= offset + 32
                    || !approval.startsWith(selection(name, approval.substring(offset, offset + 32)))) throw denied();
            return require(task, name, input, root.getNames(0));
        } catch (InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Invalid embedding plan", invalid);
        }
    }

    /** Coordinator independently derives the only allowed plan from the authenticated SQL event. */
    public static TaskAdmissionSealRequest require(TaskRequest task, String name, String input, String column) {
        var attempt = task.getAttempt();
        var policy = task.getSecurity().getPolicyContextHash();
        if (task.getOperatorBindingsCount() != 1 || !attempt.hasWorkerExecutionIdentity()
                || attempt.getStageId() != 0 || attempt.getPartitionId() != 0 || !policy.matches("[a-f0-9]{64}")
                || !task.getResourceGrant().getGrantId().equals(attempt.getTaskId() + ":grant")
                || !column.matches("[A-Za-z_][A-Za-z_0-9]{0,63}|EXPR\\$0")
                || input.isBlank() || input.length() > 512) throw denied();
        var operator = task.getOperatorBindings(0);
        var model = operator.getModel();
        if (!model.getModel().getId().equals(name) || model.getModel().getVersion().isBlank()
                || model.getModel().getSignatureSha256().size() != 32 || model.getBindingContractSha256().size() != 32
                || !model.hasRequestLimits() || !operator.hasResources()) throw denied();
        var vector = VectorLogicalType.create(VectorLogicalType.requireDimension(model.getOutputType()));
        if (!vector.equals(model.getOutputType())) throw denied();
        var plan = plan(name, input, column, vector.getSubstraitType()).toByteString();
        var execution = ExecutionPolicy.newBuilder().setCoveragePolicy(CoveragePolicy.COVERAGE_POLICY_REQUIRE_COMPLETE)
                .setFallbackPolicy(FallbackPolicy.FALLBACK_POLICY_FORBID)
                .setRetryClass(RetryClass.RETRY_CLASS_PROVIDER_IDEMPOTENCY_KEY)
                .setDeadlineEpochMs(task.getDeadlineEpochMs())
                .setIdempotencyKey(attempt.getQueryOrJobId() + ":0:0:" + NODE);
        var expected = TaskRequest.newBuilder().setProtocol(task.getProtocol()).setAttempt(attempt)
                .setTaskKind(TaskKind.TASK_KIND_READ).setSecurity(task.getSecurity()).setSubstraitPlan(plan)
                .setSubstraitPlanChecksum(ProtocolChecksums.sha256(plan))
                .setResourceGrant(task.getResourceGrant()).setDeadlineEpochMs(task.getDeadlineEpochMs())
                .setTraceContext(task.getTraceContext())
                .setExecutionOptions(TaskExecutionOptions.newBuilder()
                        .putSessionProperties(POLICY, policy).setDirectResultOutput(true))
                .addOperatorBindings(OperatorBinding.newBuilder().setPlanNodeId(NODE)
                        .setCapability(BuiltInCapabilityCatalog.aiEmbeddingPlanRef()).setModel(model)
                        .setExecutionPolicy(execution).setResources(operator.getResources()))
                .addResultColumnTypes(ResultColumnLogicalType.newBuilder().setLogicalType(vector)).build();
        if (!task.equals(expected)) throw denied();
        return CanonicalTaskAdmissionSeals.create(task);
    }

    static Plan plan(String name, String input, String column, io.substrait.proto.Type type) {
        var values = TableFreeReadTaskContract.plan(0, "ZERO");
        var binding = Expression.ScalarFunction.newBuilder().setFunctionReference(1).setOutputType(type);
        for (String value : List.of(name, input, "RAW", NODE)) {
            binding.addArguments(FunctionArgument.newBuilder().setValue(Expression.newBuilder()
                    .setLiteral(Expression.Literal.newBuilder().setString(value))));
        }
        var project = ProjectRel.newBuilder().setInput(values.getRelations(0).getRoot().getInput())
                .setCommon(RelCommon.newBuilder().setEmit(RelCommon.Emit.newBuilder().addOutputMapping(1)))
                .addExpressions(Expression.newBuilder().setScalarFunction(binding));
        return values.toBuilder().clearRelations()
                .addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(1)
                        .setUrn("extension:org.pangrova:functions_ai"))
                .addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(
                        SimpleExtensionDeclaration.ExtensionFunction.newBuilder().setExtensionUrnReference(1)
                                .setFunctionAnchor(1).setName("ai_embed:")))
                .addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder().addNames(column)
                        .setInput(Rel.newBuilder().setProject(project)))).build();
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Model, input, binding or task differs from its exact embedding contract");
    }
}
