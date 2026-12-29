package org.pangrova.worker.task;

import com.google.protobuf.ByteString;
import io.substrait.proto.Plan;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.PaimonWriteTaskContract;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.http.TaskSubmission;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture;
import org.pangrova.worker.enums.TaskAdmissionAuthorityReason;
import org.pangrova.worker.exception.TaskAdmissionAuthorityException;
import org.pangrova.worker.task.admission.TaskAdmissionAuthority;
import org.pangrova.worker.task.admission.TaskAdmissionProof;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The opaque approval must reach the dedicated Meta authority before any Worker side effect. */
class PaimonWriteAdmissionTest {
    private static final UUID TABLE = UUID.fromString("13000000-0000-4000-8000-000000000001");

    @Test
    void requiresTheDedicatedAuthorityOverTheExactApprovalAndSeal() throws Exception {
        try (var manager = TaskManager.forHttpWiringOnly()) {
            var task = task(manager);
            var approval = approval(task);
            var raw = SubmitTaskRequest.from(task);
            var envelope = TaskSubmission.parseFrom(raw.encode(approval));
            assertThat(envelope.getPaimonWriteApproval()).isEqualTo(approval);
            assertThat(envelope.getIcebergWriteApproval().isEmpty()).isTrue();
            var request = SubmitTaskRequest.decode(envelope.toByteArray());
            assertThat(PaimonWriteTaskContract.selected(task, approval).uuid()).isEqualTo(TABLE);
            var authority = new Selection(CanonicalTaskAdmissionSeals.create(task), approval);
            manager.configureMetaTaskAdmission(authority);
            assertThatThrownBy(() -> manager.verifyNetworkAdmission(raw, authority))
                    .isInstanceOf(TaskAdmissionAuthorityException.class);
            assertThatThrownBy(() -> manager.verifyTaskAdmission(task))
                    .isInstanceOf(TaskAdmissionAuthorityException.class);
            var wrong = SubmitTaskRequest.decode(raw.encode(approval.concat(ByteString.copyFromUtf8("extra"))));
            assertThatThrownBy(() -> manager.verifyNetworkAdmission(wrong, authority))
                    .isInstanceOf(TaskAdmissionAuthorityException.class).hasMessage("Unknown approval");
            assertThat(manager.resolveWorkerTaskId("task")).isNull();
            assertThat(manager.verifyNetworkAdmission(request, authority)).isNotNull();
        }
    }

    @Test
    void preventsApprovalConfusionAndUnapprovedInputBeforeContactingMeta() throws Exception {
        try (var manager = TaskManager.forHttpWiringOnly()) {
            var task = task(manager);
            var approval = approval(task);
            var envelope = TaskSubmission.newBuilder().setTask(task);
            for (var invalid : List.of(envelope.clone().setTableFreeApproval(approval),
                    envelope.clone().setIcebergWriteApproval(approval),
                    envelope.clone().setEmbeddingApproval(approval),
                    envelope.clone().setExternalLanceReadApproval(approval),
                    envelope.clone().setPaimonWriteApproval(approval)
                            .setExternalLanceReadApproval(SubmitTaskRequest.EXTERNAL_LANCE_READ_PREFIX),
                    envelope.clone().setPaimonWriteApproval(approval)
                            .setEmbeddingApproval(SubmitTaskRequest.EMBEDDING_PREFIX),
                    envelope.clone().setPaimonWriteApproval(SubmitTaskRequest.ICEBERG_WRITE_PREFIX),
                    envelope.clone().setPaimonWriteApproval(approval)
                            .setIcebergWriteApproval(SubmitTaskRequest.ICEBERG_WRITE_PREFIX),
                    envelope.clone().setPaimonWriteApproval(approval).setTableFreeApproval(ByteString.copyFromUtf8("r")),
                    envelope.clone().setPaimonWriteApproval(approval)
                            .setTask(task.toBuilder().setTaskKind(TaskKind.TASK_KIND_READ)))) {
                assertThatThrownBy(() -> SubmitTaskRequest.decode(invalid.build().toByteArray()))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            var foreign = task.toBuilder();
            foreign.getSecurityBuilder().setPrincipal("other");
            var tenant = task.toBuilder();
            tenant.getSecurityBuilder().setTenantId("other");
            var target = task.toBuilder();
            target.getExecutionOptionsBuilder().getWriteBuilder().setTargetTable("lake.sales.other");
            var changed = task.toBuilder();
            changed.getExecutionOptionsBuilder().getWriteBuilder().getOutputBindingBuilder()
                    .getConnectorBuilder().getCatalogBuilder().setCatalogRevision(6);
            var split = task.toBuilder();
            split.addSplitsBuilder();
            for (var invalid : List.of(foreign.build(), tenant.build(), target.build(), changed.build(), split.build())) {
                assertThatThrownBy(() -> PaimonWriteTaskContract.require(invalid, approval))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            for (int size : List.of(4, 68, 74, 99, 140, 200, 250)) {
                assertThatThrownBy(() -> PaimonWriteTaskContract.require(task, approval.substring(0, size)))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            var plan = Plan.parseFrom(task.getSubstraitPlan()).toBuilder();
            plan.getRelationsBuilder(0).getRootBuilder().getInputBuilder().getReadBuilder()
                    .getNamedTableBuilder().addNames("external_table");
            var external = plan.build().toByteString();
            var read = task.toBuilder().setSubstraitPlan(external)
                    .setSubstraitPlanChecksum(ProtocolChecksums.sha256(external)).build();
            assertThatThrownBy(() -> PaimonWriteTaskContract.prefix(read)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    private record Selection(TaskAdmissionSealRequest original, ByteString expected)
            implements TaskAdmissionAuthority.PaimonWrite {
        @Override public TaskAdmissionProof verify(TaskAdmissionSealRequest seal) {
            throw new AssertionError("Generic selection cannot authorize a Paimon write");
        }

        @Override public TaskAdmissionProof verifyPaimonWrite(TaskAdmissionSealRequest seal, ByteString approval) {
            if (!original.equals(seal) || !expected.equals(approval)) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED, "Unknown approval");
            }
            return new TaskAdmissionProof(seal.getAttempt().getControlEpoch(), Instant.now().plusSeconds(5));
        }
    }

    private static TaskRequest task(TaskManager manager) {
        var plan = Plan.newBuilder();
        var read = plan.addRelationsBuilder().getRootBuilder().getInputBuilder().getReadBuilder();
        read.getBaseSchemaBuilder().addNames("id").getStructBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED).addTypesBuilder()
                .getI64Builder().setNullability(Type.Nullability.NULLABILITY_REQUIRED);
        read.getVirtualTableBuilder().addExpressionsBuilder().addFieldsBuilder().getLiteralBuilder().setI64(33);
        var task = CanonicalTaskRequestTestFixture.builder("task", "query", 0, 0, TaskKind.TASK_KIND_WRITE,
                plan.build().toByteArray());
        task.getAttemptBuilder().setWorkerExecutionIdentity(manager.workerExecutionIdentity().toProto());
        task.setTraceContext(task.getTraceContext());
        task.getSecurityBuilder().setPolicyContextHash("a".repeat(64));
        var output = task.getExecutionOptionsBuilder().putSessionProperties("pangrova.policy_context_hash",
                "a".repeat(64)).getWriteBuilder().setTargetTable("lake.sales.orders").setWriteMode("INSERT")
                .setFileFormat(FileFormat.FILE_FORMAT_PARQUET).getOutputBindingBuilder().getConnectorBuilder();
        output.getCatalogBuilder().setCatalogName("lake").setConnectorProvider("paimon")
                .setCatalogRevision(5).setCatalogIncarnationId("incarnation")
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32]));
        var payload = ByteString.copyFromUtf8("opaque-connector-handle");
        output.getOutputHandleBuilder().setPayload(payload).setPayloadChecksum(ProtocolChecksums.sha256(payload))
                .setTypeUrl("pangrova.io/connector/paimon/output-handle").setCodecVersion(6).addWriteColumnNames("id");
        return task.build();
    }

    @Test
    void requiresIssuedReferenceEncoding() {
        for (String value : new String[] {"50414e47-524f-8000-8000-000000000000",
                "50414e47-524f-8004-8000-000000000001", "50414e47-524f-8000-4000-000000000001",
                "50414e47-524f-4000-8000-000000000001"}) {
            assertThatThrownBy(() -> PaimonWriteTaskContract.requireReference(UUID.fromString(value)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        PaimonWriteTaskContract.requireReference(UUID.fromString("50414e47-524f-8003-bfff-ffffffffffff"));
    }

    private static ByteString approval(TaskRequest task) throws IOException {
        var buffer = new ByteArrayOutputStream();
        var out = new DataOutputStream(buffer);
        PaimonWriteTaskContract.prefix(task).writeTo(out);
        out.writeLong(2);
        text(out, "lake");
        text(out, "incarnation");
        out.writeLong(5);
        text(out, "sales");
        text(out, "orders");
        out.writeLong(TABLE.getMostSignificantBits());
        out.writeLong(TABLE.getLeastSignificantBits());
        out.writeLong(0);
        var reference = UUID.fromString("50414e47-524f-8000-8000-000000000009");
        out.writeLong(reference.getMostSignificantBits());
        out.writeLong(reference.getLeastSignificantBits());
        var digest = ProtocolChecksums.sha256(new byte[32]).getDigest();
        digest.writeTo(out);
        digest.writeTo(out);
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
