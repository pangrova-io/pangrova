package org.pangrova.protocol.catalog;

import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.ExecutionBehavior;
import io.substrait.proto.Expression;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelCommon;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

/** Positive wire shape for a single native integer output with no table or operator access. */
@Internal
public final class TableFreeReadTaskContract {
    private static final int MAX_PLAN_BYTES = 256;
    private static final String POLICY = "pangrova.policy_context_hash";

    private TableFreeReadTaskContract() {}

    /** Recheck the actual network plan on the Worker before presenting a detached approval. */
    public static TaskAdmissionSealRequest require(TaskRequest task) {
        var bytes = task.getSubstraitPlan();
        if (bytes.isEmpty() || bytes.size() > MAX_PLAN_BYTES) {
            throw new IllegalArgumentException("Unexpected table-free plan size");
        }
        Plan actual;
        try {
            actual = Plan.parseFrom(bytes);
        } catch (InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Invalid table-free plan", invalid);
        }
        if (actual.getRelationsCount() != 1) throw wrongOutput();
        var root = actual.getRelations(0).getRoot();
        var values = root.getInput().getRead().getVirtualTable();
        if (root.getNamesCount() != 1 || values.getExpressionsCount() != 1
                || values.getExpressions(0).getFieldsCount() != 1) {
            throw wrongOutput();
        }
        var literal = values.getExpressions(0).getFields(0).getLiteral();
        if (!literal.hasI32()) throw wrongOutput();
        return require(task, literal.getI32(), root.getNames(0));
    }

    private static IllegalArgumentException wrongOutput() {
        return new IllegalArgumentException("Expected a single table-free literal output");
    }

    /**
     * Checks the exact output requested by the independently verified admission.
     * Rebuilding the entire wire shape rejects extra relations, sources, extensions and unknown fields.
     * The resulting network seal is not a grant of execution authority.
     */
    public static TaskAdmissionSealRequest require(TaskRequest task, int value, String column) {
        var attempt = task.getAttempt();
        String policy = task.getSecurity().getPolicyContextHash();
        if (value < 0 || !("EXPR$0".equals(column) || column.matches("[A-Za-z_][A-Za-z_0-9]{0,63}"))
                || !attempt.hasWorkerExecutionIdentity() || attempt.getStageId() != 0
                || attempt.getPartitionId() != 0 || !policy.matches("[a-f0-9]{64}")
                || !task.getResourceGrant().getGrantId().equals(attempt.getTaskId() + ":grant")) {
            throw new IllegalArgumentException("Missing exact table-free task identity");
        }
        var planBytes = plan(value, column).toByteString();
        var expected = TaskRequest.newBuilder()
                .setProtocol(task.getProtocol()).setAttempt(attempt).setTaskKind(TaskKind.TASK_KIND_READ)
                .setSecurity(task.getSecurity()).setSubstraitPlan(planBytes)
                .setSubstraitPlanChecksum(ProtocolChecksums.sha256(planBytes))
                .setResourceGrant(task.getResourceGrant()).setDeadlineEpochMs(task.getDeadlineEpochMs())
                .setTraceContext(task.getTraceContext())
                .setExecutionOptions(TaskExecutionOptions.newBuilder()
                        .putSessionProperties(POLICY, policy).setDirectResultOutput(true))
                .build();
        if (!task.equals(expected)) {
            throw wrongOutput();
        }
        return CanonicalTaskAdmissionSeals.create(task);
    }

    private static Plan plan(int value, String column) {
        var required = Type.Nullability.NULLABILITY_REQUIRED;
        var schema = NamedStruct.newBuilder().addNames(column)
                .setStruct(Type.Struct.newBuilder().setNullability(required)
                        .addTypes(Type.newBuilder().setI32(Type.I32.newBuilder().setNullability(required))));
        var row = Expression.Nested.Struct.newBuilder()
                .addFields(Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setI32(value)));
        var read = ReadRel.newBuilder()
                .setCommon(RelCommon.newBuilder().setDirect(RelCommon.Direct.getDefaultInstance()))
                .setBaseSchema(schema).setVirtualTable(ReadRel.VirtualTable.newBuilder().addExpressions(row));
        var root = RelRoot.newBuilder().addNames(column).setInput(Rel.newBuilder().setRead(read));
        return Plan.newBuilder().setVersion(SubstraitProtocolVersion.build())
                .setExecutionBehavior(ExecutionBehavior.newBuilder().setVariableEvalMode(
                        ExecutionBehavior.VariableEvaluationMode.VARIABLE_EVALUATION_MODE_PER_PLAN))
                .addRelations(PlanRel.newBuilder().setRoot(root)).build();
    }
}
