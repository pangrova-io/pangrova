package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.AggregateFunction;
import io.substrait.proto.AggregateRel;
import io.substrait.proto.AggregationPhase;
import io.substrait.proto.Expression;
import io.substrait.proto.FunctionArgument;
import io.substrait.proto.Plan;
import io.substrait.proto.SimpleExtensionDeclaration;
import io.substrait.proto.SimpleExtensionURN;
import io.substrait.proto.Type;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;


/** Shared whole-file foreground plan. Each format checks its own signed physical selection. */
final class ManagedReadPlan {
    private static final int MAX_PLAN_BYTES = 65536;
    private static final String POLICY = "pangrova.policy_context_hash";

    private static final SimpleExtensionURN AGGREGATES = SimpleExtensionURN.newBuilder()
            .setExtensionUrnAnchor(1).setUrn("extension:io.substrait:functions_aggregate_generic").build();
    private static final SimpleExtensionDeclaration COUNT = SimpleExtensionDeclaration.newBuilder()
            .setExtensionFunction(SimpleExtensionDeclaration.ExtensionFunction.newBuilder()
                    .setFunctionAnchor(1).setExtensionUrnReference(1).setName("count:")).build();
    static final AggregateFunction COUNT_ALL = AggregateFunction.newBuilder()
            .setFunctionReference(1)
            .setInvocation(AggregateFunction.AggregationInvocation.AGGREGATION_INVOCATION_ALL)
            .setPhase(AggregationPhase.AGGREGATION_PHASE_INITIAL_TO_RESULT)
            .addArguments(FunctionArgument.newBuilder().setValue(Expression.newBuilder()
                    .setLiteral(Expression.Literal.newBuilder().setBoolean(true))))
            .setOutputType(Type.newBuilder().setI64(Type.I64.newBuilder()
                    .setNullability(Type.Nullability.NULLABILITY_REQUIRED))).build();

    private ManagedReadPlan() {}

    static DataSplit requireEnvelope(TaskRequest task) {
        return requireEnvelope(task, 1).get(0);
    }

    static java.util.List<DataSplit> requireEnvelope(TaskRequest task, int maxSplits) {
        var attempt = task.getAttempt();
        var bytes = task.getSubstraitPlan();
        String policy = task.getSecurity().getPolicyContextHash();
        if (task.getSplitsCount() < 1 || task.getSplitsCount() > maxSplits || !attempt.hasWorkerExecutionIdentity()
                || attempt.getStageId() != 0 || attempt.getPartitionId() != 0
                || bytes.isEmpty() || bytes.size() > MAX_PLAN_BYTES || !policy.matches("[a-f0-9]{64}")
                || !task.getResourceGrant().getGrantId().equals(attempt.getTaskId() + ":grant")) {
            throw denied();
        }
        var expected = TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_READ)
                .setProtocol(task.getProtocol()).setAttempt(attempt).setSecurity(task.getSecurity())
                .setSubstraitPlan(bytes).setSubstraitPlanChecksum(ProtocolChecksums.sha256(bytes))
                .addAllSplits(task.getSplitsList()).setResourceGrant(task.getResourceGrant())
                .setDeadlineEpochMs(task.getDeadlineEpochMs()).setTraceContext(task.getTraceContext())
                .setExecutionOptions(TaskExecutionOptions.newBuilder().putSessionProperties(POLICY, policy)
                        .setDirectResultOutput(true)).build();
        if (!task.equals(expected)) throw denied();
        return task.getSplitsList();
    }

    static Plan parse(ByteString bytes) {
        try {
            return Plan.parseFrom(bytes);
        } catch (InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Invalid managed read plan", invalid);
        }
    }

    static void requireCount(ByteString bytes, String source) {
        var plan = parse(bytes);
        if (plan.getRelationsCount() != 1 || plan.getExtensionsCount() != 1
                || plan.getExtensionUrnsCount() != 1 || !plan.getExtensionUrns(0).equals(AGGREGATES)
                || !plan.getExtensions(0).equals(COUNT) || plan.hasAdvancedExtensions()
                || !plan.getUnknownFields().asMap().isEmpty()) throw denied();
        var root = plan.getRelations(0).getRoot();
        if (root.getNamesCount() != 1) throw denied();
        requireScan(root.getInput().getAggregate(), source);
    }

    private static void requireScan(AggregateRel aggregate, String source) {
        if (aggregate.getMeasuresCount() != 1
                || aggregate.getGroupingExpressionsCount() != 0 || aggregate.getGroupingsCount() > 1
                || aggregate.getGroupingsList().stream().anyMatch(g -> g.getExpressionReferencesCount() != 0)
                || aggregate.hasAdvancedExtension()) throw denied();
        var measure = aggregate.getMeasures(0);
        if (!measure.getMeasure().equals(COUNT_ALL) || measure.hasFilter()) throw denied();
        requireNamedTable(aggregate.getInput().getRead(), source);
    }

    static void requireNamedTable(io.substrait.proto.ReadRel read, String source) {
        if (read.getNamedTable().getNamesCount() != 3
                || !read.hasNamedTable() || read.hasFilter() || read.hasBestEffortFilter()
                || read.hasProjection() || read.hasAdvancedExtension() || read.getNamedTable().hasAdvancedExtension()
                || !String.join(".", read.getNamedTable().getNamesList()).equals(source)) throw denied();
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Expected one exact managed read task");
    }
}
