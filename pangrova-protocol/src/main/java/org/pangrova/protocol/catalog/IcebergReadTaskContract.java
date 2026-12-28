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
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;

/** The only approved managed scan is a single whole-file COUNT over one exact snapshot. */
@Internal
public final class IcebergReadTaskContract {
    private static final int MAX_PLAN_BYTES = 65536;
    private static final int PREFIX_BYTES = 4 + 32 + 32 + Long.BYTES;
    private static final String POLICY = "pangrova.policy_context_hash";

    private static final SimpleExtensionURN AGGREGATES = SimpleExtensionURN.newBuilder()
            .setExtensionUrnAnchor(1).setUrn("extension:io.substrait:functions_aggregate_generic").build();
    private static final SimpleExtensionDeclaration COUNT = SimpleExtensionDeclaration.newBuilder()
            .setExtensionFunction(SimpleExtensionDeclaration.ExtensionFunction.newBuilder()
                    .setFunctionAnchor(1).setExtensionUrnReference(1).setName("count:")).build();
    private static final AggregateFunction COUNT_ALL = AggregateFunction.newBuilder()
            .setFunctionReference(1)
            .setInvocation(AggregateFunction.AggregationInvocation.AGGREGATION_INVOCATION_ALL)
            .setPhase(AggregationPhase.AGGREGATION_PHASE_INITIAL_TO_RESULT)
            .addArguments(FunctionArgument.newBuilder().setValue(Expression.newBuilder()
                    .setLiteral(Expression.Literal.newBuilder().setBoolean(true))))
            .setOutputType(Type.newBuilder().setI64(Type.I64.newBuilder()
                    .setNullability(Type.Nullability.NULLABILITY_REQUIRED))).build();

    private IcebergReadTaskContract() {}

    /** Checks the actual network task, independently of the Coordinator's selection. */
    public static TaskAdmissionSealRequest require(TaskRequest task, ByteString approval) {
        if (approval.size() <= PREFIX_BYTES || !approval.startsWith(prefix(task))) {
            throw denied();
        }
        return CanonicalTaskAdmissionSeals.create(task);
    }

    /** Bind a verified plan, physical object revision and snapshot in the signed domain. */
    public static ByteString prefix(TaskRequest task) {
        var attempt = task.getAttempt();
        var bytes = task.getSubstraitPlan();
        String policy = task.getSecurity().getPolicyContextHash();
        if (task.getSplitsCount() != 1 || !attempt.hasWorkerExecutionIdentity()
                || attempt.getStageId() != 0 || attempt.getPartitionId() != 0
                || bytes.isEmpty() || bytes.size() > MAX_PLAN_BYTES || !policy.matches("[a-f0-9]{64}")
                || !task.getResourceGrant().getGrantId().equals(attempt.getTaskId() + ":grant")) {
            throw denied();
        }
        var split = task.getSplits(0);
        var expected = TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_READ)
                .setProtocol(task.getProtocol()).setAttempt(attempt).setSecurity(task.getSecurity())
                .setSubstraitPlan(bytes).setSubstraitPlanChecksum(ProtocolChecksums.sha256(bytes))
                .addSplits(split).setResourceGrant(task.getResourceGrant())
                .setDeadlineEpochMs(task.getDeadlineEpochMs()).setTraceContext(task.getTraceContext())
                .setExecutionOptions(TaskExecutionOptions.newBuilder().putSessionProperties(POLICY, policy)
                        .setDirectResultOutput(true)).build();
        if (!task.equals(expected)) throw denied();
        requireCount(bytes, split.getSourceId());
        return ByteString.copyFrom(ByteBuffer.allocate(PREFIX_BYTES)
                .put(SubmitTaskRequest.ICEBERG_READ_PREFIX.toByteArray())
                .put(expected.getSubstraitPlanChecksum().getDigest().toByteArray())
                .put(revision(split)).putLong(split.getFileDetail().getIceberg().getSnapshotId()).array());
    }

    private static byte[] revision(DataSplit split) {
        var exact = ExactSourceReadContract.require(split);
        var file = split.getFileDetail();
        var iceberg = file.getIceberg();
        if (!split.hasIcebergExactTableRoot() || exact.provider() != StorageType.S3
                || iceberg.getReadMode() != IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT
                || file.getIndexEvalHintsCount() != 0 || file.hasSplitConstraint()
                || file.getReadUnitCase().getNumber() != 0 || split.getPartitionValuesCount() != 0) {
            throw denied();
        }
        var digest = Sha256Digests.sha256();
        digest.update("PANGROVA-ICEBERG-SPLIT-V1\0".getBytes(StandardCharsets.US_ASCII));
        frame(digest, split.getIcebergExactTableRoot());
        digest.update((byte) 1);
        digest.update(HexFormat.of().parseHex(exact.scopeSha256()));
        frame(digest, exact.objectKey());
        frame(digest, exact.versionId());
        digest.update(ByteBuffer.allocate(Long.BYTES).putLong(exact.sizeBytes()).array());
        return digest.digest();
    }

    private static void frame(MessageDigest digest, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(Short.BYTES).putShort((short) bytes.length).array());
        digest.update(bytes);
    }

    private static void requireCount(ByteString bytes, String source) {
        Plan plan;
        try {
            plan = Plan.parseFrom(bytes);
        } catch (InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Invalid managed Iceberg plan", invalid);
        }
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

    private static void requireNamedTable(io.substrait.proto.ReadRel read, String source) {
        if (read.getNamedTable().getNamesCount() != 3
                || !read.hasNamedTable() || read.hasFilter() || read.hasBestEffortFilter()
                || read.hasProjection() || read.hasAdvancedExtension() || read.getNamedTable().hasAdvancedExtension()
                || !String.join(".", read.getNamedTable().getNamesList()).equals(source)) throw denied();
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Expected one exact managed Iceberg COUNT task");
    }
}
