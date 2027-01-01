package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import io.substrait.proto.Plan;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.CanonicalTaskRequestTestFixture;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.http.TaskSubmission;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergWriteTaskContractTest {
    private static final UUID TABLE = UUID.fromString("13000000-0000-4000-8000-000000000001");

    @Test
    void originalWriteHeadBindsExactProviderAndMetadataObject() {
        var scope = "a".repeat(64);
        var digest = "b".repeat(64);
        for (var provider : List.of(org.pangrova.common.enums.StorageType.S3,
                org.pangrova.common.enums.StorageType.OSS)) {
            String scheme = provider.name().toLowerCase(java.util.Locale.ROOT);
            String root = scheme + "://bucket/warehouse/table";
            String metadata = root + "/metadata/original.json";
            var revision = new org.pangrova.common.file.ExactObjectRevision(provider, scope,
                    "warehouse/table/metadata/original.json", "original-version", 32);
            assertThat(new IcebergWriteTaskContract.Head(root, metadata, 2, revision, digest).metadata())
                    .isEqualTo(revision);
            assertThatThrownBy(() -> new IcebergWriteTaskContract.Head(root, root + "/metadata/other.json",
                    2, revision, digest)).isInstanceOf(IllegalArgumentException.class);
            var foreign = provider == org.pangrova.common.enums.StorageType.S3
                    ? org.pangrova.common.enums.StorageType.OSS : org.pangrova.common.enums.StorageType.S3;
            var foreignRevision = new org.pangrova.common.file.ExactObjectRevision(foreign, scope,
                    revision.objectKey(), revision.versionId(), revision.sizeBytes());
            assertThatThrownBy(() -> new IcebergWriteTaskContract.Head(root, metadata, 2, foreignRevision, digest))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void preservesWritePurposeAndExactNetworkSeal() throws Exception {
        var task = task(33);
        var approval = approval(task);
        var encoded = SubmitTaskRequest.from(task).encode(approval);
        var envelope = TaskSubmission.parseFrom(encoded);
        assertThat(envelope.getIcebergWriteApproval()).isEqualTo(approval);
        assertThat(envelope.getIcebergReadApproval().isEmpty()).isTrue();
        assertThat(envelope.getTableFreeApproval().isEmpty()).isTrue();
        var submission = SubmitTaskRequest.decode(encoded);
        assertThat(submission.taskApproval()).isEqualTo(approval);
        assertThat(IcebergWriteTaskContract.require(submission.taskRequest(), submission.taskApproval()))
                .isEqualTo(CanonicalTaskAdmissionSeals.create(task));
        assertThat(IcebergWriteTaskContract.selected(task, approval))
                .isEqualTo(new IcebergWriteTaskContract.Target(TABLE, 88, "sales", "orders"));
        assertThatThrownBy(() -> submission.withBoundTask(task(34))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void writeCannotTravelByReadOrMixedApproval() throws Exception {
        var task = task(33);
        var approval = approval(task);
        var envelope = TaskSubmission.newBuilder().setTask(task);
        var read = task.toBuilder().setTaskKind(TaskKind.TASK_KIND_READ).build();
        for (var invalid : List.of(envelope.clone().setTableFreeApproval(approval),
                envelope.clone().setIcebergReadApproval(approval),
                envelope.clone().setTask(read).setIcebergWriteApproval(approval),
                envelope.clone().setIcebergWriteApproval(SubmitTaskRequest.ICEBERG_READ_PREFIX),
                envelope.clone().setIcebergWriteApproval(approval).setTableFreeApproval(ByteString.copyFromUtf8("r")))) {
            assertThatThrownBy(() -> SubmitTaskRequest.decode(invalid.build().toByteArray()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> SubmitTaskRequest.from(read).encode(approval))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void refusesRedirectedOutputOrDifferentPlanBeforeSelection() throws Exception {
        var original = task(33);
        var approval = approval(original);
        var overwrite = original.toBuilder();
        overwrite.getExecutionOptionsBuilder().getWriteBuilder().setWriteMode("OVERWRITE");
        var target = original.toBuilder();
        target.getExecutionOptionsBuilder().getWriteBuilder().setTargetTable("lake.sales.other");
        var foreign = original.toBuilder();
        foreign.getSecurityBuilder().setTenantId("other");
        var changed = original.toBuilder();
        changed.getExecutionOptionsBuilder().getWriteBuilder().getOutputBindingBuilder()
                .getConnectorBuilder().getCatalogBuilder().setCatalogRevision(6);
        var split = original.toBuilder();
        split.addSplitsBuilder();
        for (var invalid : List.of(overwrite.build(), target.build(), task(34), foreign.build(),
                changed.build(), split.build())) {
            assertThatThrownBy(() -> IcebergWriteTaskContract.require(invalid, approval))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        for (int length : List.of(4, 68, 90, 180, 213)) {
            assertThatThrownBy(() -> IcebergWriteTaskContract.require(original, approval.substring(0, length)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    static TaskRequest task(long value) {
        var plan = Plan.newBuilder();
        var read = plan.addRelationsBuilder().getRootBuilder().getInputBuilder().getReadBuilder();
        read.getBaseSchemaBuilder().addNames("id").getStructBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED).addTypesBuilder()
                .getI64Builder().setNullability(Type.Nullability.NULLABILITY_REQUIRED);
        read.getVirtualTableBuilder().addExpressionsBuilder().addFieldsBuilder().getLiteralBuilder().setI64(value);
        var task = CanonicalTaskRequestTestFixture.builder("task", "query", TaskKind.TASK_KIND_WRITE,
                plan.build().toByteArray());
        task.getAttemptBuilder().getWorkerExecutionIdentityBuilder()
                .setAdmissionDomainId("12345678-1234-4234-9234-123456789000")
                .setIncarnationId("12345678-1234-4234-9234-123456789001");
        task.setTraceContext(task.getTraceContext());
        task.getSecurityBuilder().setPolicyContextHash("a".repeat(64));
        var output = task.getExecutionOptionsBuilder().putSessionProperties("pangrova.policy_context_hash",
                "a".repeat(64)).getWriteBuilder().setTargetTable("lake.sales.orders").setWriteMode("INSERT")
                .setFileFormat(FileFormat.FILE_FORMAT_PARQUET).getOutputBindingBuilder().getConnectorBuilder();
        output.getCatalogBuilder().setCatalogName("lake").setConnectorProvider("iceberg")
                .setCatalogRevision(5).setCatalogIncarnationId("incarnation")
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32]));
        var payload = ByteString.copyFromUtf8("opaque-connector-handle");
        output.getOutputHandleBuilder().setPayload(payload).setPayloadChecksum(ProtocolChecksums.sha256(payload))
                .setTypeUrl("pangrova.io/connector/iceberg/output-handle").setCodecVersion(6).addWriteColumnNames("id");
        return task.build();
    }

    private static ByteString approval(TaskRequest task) throws IOException {
        return approval(task, 88);
    }

    @Test
    void onlyAnInitialSentinelOrRealSnapshotCanBeSelectedForInsert() throws IOException {
        var task = task(33);
        assertThat(IcebergWriteTaskContract.selected(task, approval(task, -1)).baseSnapshot()).isEqualTo(-1);
        for (long snapshot : new long[] {0, -2}) {
            assertThatThrownBy(() -> IcebergWriteTaskContract.selected(task, approval(task, snapshot)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static ByteString approval(TaskRequest task, long snapshot) throws IOException {
        var buffer = new ByteArrayOutputStream();
        var out = new DataOutputStream(buffer);
        IcebergWriteTaskContract.prefix(task).writeTo(out);
        out.writeLong(snapshot);
        out.writeLong(2);
        out.writeLong(5);
        out.writeLong(TABLE.getMostSignificantBits());
        out.writeLong(TABLE.getLeastSignificantBits());
        out.writeLong(4);
        var digest = ProtocolChecksums.sha256(new byte[32]).getDigest();
        digest.writeTo(out);
        digest.writeTo(out);
        for (var s : List.of("lake", "incarnation", "sales", "orders")) text(out, s);
        ProtocolChecksums.sha256(task.getExecutionOptions().getWrite().getOutputBinding()
                .toByteString()).getDigest().writeTo(out);
        digest.writeTo(out);
        text(out, task.getSecurity().getTenantId());
        text(out, task.getSecurity().getPrincipal());
        digest.writeTo(out);
        text(out, "issuer-tail");
        return ByteString.copyFrom(buffer.toByteArray());
    }

    private static void text(DataOutputStream out, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }
}
