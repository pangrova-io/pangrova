package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import io.substrait.proto.AggregateFunction;
import io.substrait.proto.AggregateRel;
import io.substrait.proto.AggregationPhase;
import io.substrait.proto.Expression;
import io.substrait.proto.FunctionArgument;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.SimpleExtensionDeclaration;
import io.substrait.proto.SimpleExtensionURN;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.CanonicalTaskRequestTestFixture;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.http.TaskSubmission;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.IcebergSplitDetail;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.util.HexFormat;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergReadTaskContractTest {
    private static final String ROOT = "s3://bucket/warehouse/17";
    private static final String KEY = "warehouse/17/data/a.parquet";

    private static DataSplit split(String version) {
        String location = "s3://bucket/" + KEY;
        var file = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                .setIceberg(IcebergSplitDetail.newBuilder().setReadMode(IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT)
                        .setSnapshotId(91).setDataFileSizeBytes(380));
        var raw = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "iceberg", "warehouse.raw.events", "91", location, location, 0, 380, Map.of(), file.build()));
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("warehouse").setConnectorProvider("iceberg")
                .setCatalogIncarnationId("iceberg-inc").setCatalogRevision(1)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32]));
        var exact = new ExactObjectRevision(StorageType.S3, "17".repeat(32), KEY, version, 380);
        return ExactSourceReadContract.attachIceberg(raw.toBuilder().setCatalog(catalog).build(), exact, ROOT);
    }

    private static TaskRequest task(String operation) {
        return task(operation, count().build());
    }

    private static AggregateFunction.Builder count() {
        return AggregateFunction.newBuilder().setFunctionReference(1)
                .setInvocation(AggregateFunction.AggregationInvocation.AGGREGATION_INVOCATION_ALL)
                .setPhase(AggregationPhase.AGGREGATION_PHASE_INITIAL_TO_RESULT)
                .addArguments(FunctionArgument.newBuilder().setValue(Expression.newBuilder()
                        .setLiteral(Expression.Literal.newBuilder().setBoolean(true))))
                .setOutputType(Type.newBuilder().setI64(Type.I64.newBuilder()
                        .setNullability(Type.Nullability.NULLABILITY_REQUIRED)));
    }

    private static TaskRequest task(String operation, AggregateFunction count) {
        var scan = ReadRel.newBuilder().setNamedTable(ReadRel.NamedTable.newBuilder()
                .addAllNames(List.of("warehouse", "raw", "events")));
        var aggregate = AggregateRel.newBuilder().setInput(Rel.newBuilder().setRead(scan))
                .addMeasures(AggregateRel.Measure.newBuilder().setMeasure(count));
        var plan = Plan.newBuilder()
                .addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(1)
                        .setUrn("extension:io.substrait:functions_aggregate_generic"))
                .addExtensions(SimpleExtensionDeclaration.newBuilder()
                        .setExtensionFunction(SimpleExtensionDeclaration.ExtensionFunction.newBuilder()
                                .setFunctionAnchor(1).setExtensionUrnReference(1).setName(operation)))
                .addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder().addNames("EXPR$0")
                        .setInput(Rel.newBuilder().setAggregate(aggregate)))).build();
        var request = CanonicalTaskRequestTestFixture.builder("task", "query", TaskKind.TASK_KIND_READ,
                plan.toByteArray()).addSplits(split("file-3"));
        request.getAttemptBuilder().setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                .setAdmissionDomainId("12345678-1234-4234-9234-123456789000")
                .setIncarnationId("12345678-1234-4234-9234-123456789001"));
        request.setTraceContext(request.getTraceContext());
        request.getResourceGrantBuilder().setShuffleBufferBytes(65536);
        request.getSecurityBuilder().setPolicyContextHash("a".repeat(64));
        request.getExecutionOptionsBuilder().setDirectResultOutput(true)
                .putSessionProperties("pangrova.policy_context_hash", "a".repeat(64));
        return request.build();
    }

    @Test
    void qualityRequiresItsPhysicalPurposeExactBoundAndDeployment() throws Exception {
        String digest = org.pangrova.common.crypto.Sha256Digests.sha256Hex("id > 0");
        for (int purpose : List.of(1, 2)) {
            var plan = IcebergQualityPlan.build(List.of("warehouse", "raw", "events"), "id", 0, purpose == 1);
            var request = quality(plan);
            var prefix = IcebergReadTaskContract.qualityPrefix(request, purpose, digest);
            assertThat(prefix.size()).isEqualTo(76);
            assertThat(prefix.startsWith(SubmitTaskRequest.QUALITY_READ_PREFIX)).isTrue();
            var proof = approval(prefix, purpose, digest);
            assertThat(IcebergReadTaskContract.requireQuality(request, proof))
                    .isEqualTo(CanonicalTaskAdmissionSeals.create(request));
            assertThatThrownBy(() -> IcebergReadTaskContract.require(request, proof))
                    .isInstanceOf(IllegalArgumentException.class);
            var changed = IcebergQualityPlan.build(List.of("warehouse", "raw", "events"), "id", 1, purpose == 1);
            for (var other : List.of(quality(changed), quality(plan.toBuilder().clearExtensionUrns().build()),
                    task("count:"), request.toBuilder().setSplits(0, split("replaced")).build())) {
                assertThatThrownBy(() -> IcebergReadTaskContract.requireQuality(other, proof))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            for (var invalid : List.of(approval(prefix, 3 - purpose, digest), approval(prefix, purpose, "ab".repeat(32)),
                    proof.substring(0, 75), proof.substring(0, 200))) {
                assertThatThrownBy(() -> IcebergReadTaskContract.requireQuality(request, invalid))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            assertThatThrownBy(() -> IcebergReadTaskContract.qualityPrefix(request, 3 - purpose, digest))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> IcebergReadTaskContract.qualityPrefix(request, purpose, "00".repeat(32)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static TaskRequest quality(Plan plan) {
        var request = task("count:").toBuilder().setSubstraitPlan(plan.toByteString())
                .setSubstraitPlanChecksum(ProtocolChecksums.sha256(plan.toByteString()));
        request.getAttemptBuilder().getExecutionOwnerBuilder().setFencingToken(2);
        return request.build();
    }

    /** This boundary checks the physical contract. The opaque signature suffix belongs to the Meta verifier. */
    private static ByteString approval(ByteString prefix, int purpose, String digest) throws java.io.IOException {
        var bytes = new java.io.ByteArrayOutputStream();
        var out = new java.io.DataOutputStream(bytes);
        prefix.writeTo(out);
        for (long value : List.of(1L, 1L, 1L, 2L, 1L)) out.writeLong(value);
        out.write(new byte[64]);
        for (String name : List.of("warehouse", "iceberg-inc", "raw", "events", "parent")) {
            var utf8 = ByteString.copyFromUtf8(name);
            out.writeInt(utf8.size());
            utf8.writeTo(out);
        }
        out.writeLong(1);
        out.writeLong(3);
        out.writeLong(5);
        out.writeByte(purpose);
        out.write(HexFormat.of().parseHex(digest));
        out.writeBytes("opaque-to-worker");
        return ByteString.copyFrom(bytes.toByteArray());
    }

    @Test
    void onlyCountStarIsAdmissibleEvenBeforeAnyApprovalIsSigned() {
        var no = FunctionArgument.newBuilder().setValue(Expression.newBuilder()
                .setLiteral(Expression.Literal.newBuilder().setBoolean(false)));
        var distinct = AggregateFunction.AggregationInvocation.AGGREGATION_INVOCATION_DISTINCT;
        for (var invalid : List.of(count().setArguments(0, no), count().clearArguments(), count().addArguments(no),
                count().setInvocation(distinct), count().clearInvocation(), count().clearPhase(),
                count().setPhase(AggregationPhase.AGGREGATION_PHASE_INITIAL_TO_INTERMEDIATE))) {
            var request = task("count:", invalid.build());
            assertThatThrownBy(() -> IcebergReadTaskContract.prefix(request))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void onlyTheExactSignedSplitCanMatchTheRustRoster() {
        var request = task("count:");
        var prefix = IcebergReadTaskContract.prefix(request);
        var revision = HexFormat.of().formatHex(prefix.substring(36, 68).toByteArray());
        assertThat(revision).isEqualTo("e776416e434d3de1d4bd8b22dd4ec618cfcd235cab2614e2d85f69e529b2b7d0");
        var approval = prefix.concat(ByteString.copyFromUtf8("opaque-to-worker"));
        assertThat(IcebergReadTaskContract.require(request, approval)).isEqualTo(
                CanonicalTaskAdmissionSeals.create(request));
        for (var other : List.of(task("sum"), request.toBuilder().clearSplits().build(),
                request.toBuilder().addSplits(request.getSplits(0)).build(),
                request.toBuilder().setSplits(0, split("another-version")).build(),
                request.toBuilder().setTaskKind(TaskKind.TASK_KIND_WRITE).build(),
                request.toBuilder().setBudgetReservationId("foreign").build())) {
            assertThatThrownBy(() -> IcebergReadTaskContract.require(other, approval))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> TableFreeReadTaskContract.require(request))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void wirePurposesCannotBeReclassifiedOrCombined() throws Exception {
        var task = task("count:");
        var selection = IcebergReadTaskContract.prefix(task);
        var managed = TaskSubmission.newBuilder().setTask(task).setIcebergReadApproval(selection);
        assertThat(SubmitTaskRequest.decode(managed.build().toByteArray()).taskApproval()).isEqualTo(selection);
        var plain = ByteString.copyFromUtf8("literal");
        for (var invalid : List.of(managed.clone().setTableFreeApproval(plain),
                managed.clone().setIcebergReadApproval(plain),
                managed.clone().clearIcebergReadApproval().setTableFreeApproval(selection))) {
            assertThatThrownBy(() -> SubmitTaskRequest.decode(invalid.build().toByteArray()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }
}
