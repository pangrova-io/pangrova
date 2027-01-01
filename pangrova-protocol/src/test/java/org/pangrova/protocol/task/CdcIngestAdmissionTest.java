package org.pangrova.protocol.task;

import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.catalog.IcebergCdcAdmission;
import org.pangrova.protocol.http.TaskSubmission;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;

import org.pangrova.protocol.CanonicalTaskRequestTestFixture;
import org.pangrova.protocol.checksum.ProtocolChecksums;

import com.google.protobuf.ByteString;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.v2.CdcIngestBinding;
import org.pangrova.protocol.v2.CdcSourceRange;
import org.pangrova.protocol.v2.CdcWriteOperation;
import org.pangrova.protocol.v2.ConnectorWriteBinding;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteOutputBinding;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CdcIngestAdmissionTest {

    @Test
    void acceptsExactBoundedCdcIngest() {
        assertThatCode(() -> CanonicalTaskRequests.validateForAdmission(valid().build()))
                .doesNotThrowAnyException();
    }

    @Test
    void rejectsCdcIngestWithoutItsBinding() {
        var request = valid().clearCdcIngest();
        assertThatThrownBy(() -> CanonicalTaskRequests.validateForAdmission(request.build()))
                .hasMessageContaining("bounded source binding");
    }

    @Test
    void rejectsCdcIngestCarryingAPlan() {
        var request = valid().setSubstraitPlan(ByteString.copyFrom(new byte[] {1}))
                .setSubstraitPlanChecksum(ProtocolChecksums.sha256(new byte[] {1}));
        assertThatThrownBy(() -> CanonicalTaskRequests.validateForAdmission(request.build()))
                .hasMessageContaining("cannot carry a plan");
    }

    @Test
    void rejectsUnboundedSourceRange() {
        var request = valid();
        request.setCdcIngest(request.getCdcIngest().toBuilder()
                .addRanges(CdcSourceRange.newBuilder()
                        .setTopic("events").setPartition(0).setStartOffset(5).setEndOffset(5)));
        assertThatThrownBy(() -> CanonicalTaskRequests.validateForAdmission(request.build()))
                .hasMessageContaining("bounded topic partition interval");
    }

    @Test
    void rejectsTenantMismatch() {
        var request = valid();
        request.setCdcIngest(request.getCdcIngest().toBuilder().setTenantId("other"));
        assertThatThrownBy(() -> CanonicalTaskRequests.validateForAdmission(request.build()))
                .hasMessageContaining("tenant differs");
    }

    @Test
    void rejectsMissingOrUnknownAuthorizedOperations() {
        var request = valid();
        var binding = request.getCdcIngest().toBuilder().clearAllowedOperations();
        assertThatThrownBy(() -> CanonicalTaskRequests.validateForAdmission(request.setCdcIngest(binding).build()))
                .hasMessageContaining("explicit, unique authorized operations");
        binding.addAllowedOperationsValue(99);
        assertThatThrownBy(() -> CanonicalTaskRequests.validateForAdmission(request.setCdcIngest(binding).build()))
                .hasMessageContaining("explicit, unique authorized operations");
    }

    @Test
    void icebergAppendBindsOnePhysicalRangeUnderItsOwnApproval() throws Exception {
        var id = UUID.fromString("00000000-0000-0000-0000-000000000004");
        var request = valid();
        var input = request.getCdcIngestBuilder().setSourceOwnershipEpoch("2").setTargetTableUuid(id.toString());
        var connector = input.getWriteBuilder().getConnectorBuilder();
        connector.getCatalogBuilder().setConnectorProvider("iceberg").setCatalogName("lake")
                .setCatalogIncarnationId("incarnation").setCatalogRevision(4);
        var payload = ByteString.copyFromUtf8("append");
        connector.getOutputHandleBuilder().setPayload(payload).setPayloadChecksum(ProtocolChecksums.sha256(payload));
        request.getAttemptBuilder().getWorkerExecutionIdentityBuilder()
                .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                .setIncarnationId("00000000-0000-0000-0000-000000000002");
        var task = request.build();
        var buffer = new ByteArrayOutputStream();
        var out = new DataOutputStream(buffer);
        IcebergCdcAdmission.prefix(task).writeTo(out);
        out.writeLong(5);
        out.writeLong(4);
        out.writeLong(id.getMostSignificantBits());
        out.writeLong(id.getLeastSignificantBits());
        out.writeLong(1);
        var digest = ProtocolChecksums.sha256(payload).getDigest();
        digest.writeTo(out);
        digest.writeTo(out);
        for (String value : List.of("lake", "incarnation", "sales", "orders", "tenant", "test-user")) {
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            out.writeInt(bytes.length);
            out.write(bytes);
        }
        digest.writeTo(out);
        out.writeByte(1);
        var approval = ByteString.copyFrom(buffer.toByteArray());
        var encoded = SubmitTaskRequest.from(task).encode(approval);
        assertThat(TaskSubmission.parseFrom(encoded).getIcebergCdcApproval()).isEqualTo(approval);
        var submission = SubmitTaskRequest.decode(encoded);
        assertThat(IcebergCdcAdmission.require(submission.taskRequest(), submission.taskApproval()))
                .isEqualTo(CanonicalTaskAdmissionSeals.create(task));
        assertThatThrownBy(() -> SubmitTaskRequest.decode(TaskSubmission.newBuilder().setTask(task)
                .setIcebergWriteApproval(approval).build().toByteArray())).isInstanceOf(IllegalArgumentException.class);
        var range = input.getRanges(0);
        for (var changed : List.of(input.clone().setSourceIncarnation("moved"),
                input.clone().setRanges(0, range.toBuilder().setEndOffset(21)),
                input.clone().addRanges(range.toBuilder().setPartition(1)),
                input.clone().addAllowedOperations(CdcWriteOperation.CDC_WRITE_OPERATION_UPDATE))) {
            assertThatThrownBy(() -> IcebergCdcAdmission.require(task.toBuilder().setCdcIngest(changed).build(),
                    approval)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static TaskRequest.Builder valid() {
        var builder = CanonicalTaskRequestTestFixture.builder(
                "cdc-task", "cdc-query", TaskKind.TASK_KIND_CDC_INGEST, new byte[0])
                .clearSubstraitPlan()
                .clearSubstraitPlanChecksum();
        return builder.setCdcIngest(CdcIngestBinding.newBuilder()
                .setStreamId("stream-1")
                .setTenantId("tenant")
                .setSourceOwnershipEpoch("epoch-1")
                .setSourceIncarnation("fixture-physical-source")
                .setSourceProvider("kafka")
                .setFormatId("debezium-json")
                .addRanges(CdcSourceRange.newBuilder()
                        .setTopic("events").setPartition(0).setStartOffset(10).setEndOffset(20))
                .setWrite(WriteOutputBinding.newBuilder().setConnector(
                        ConnectorWriteBinding.getDefaultInstance()))
                .setCommitIntentId("intent-1")
                .setCommitIdentitySha256(ProtocolChecksums.sha256(new byte[] {7}))
                .setTargetTableUuid("table-uuid")
                .setBaseSnapshotId(3)
                        .addAllowedOperations(CdcWriteOperation.CDC_WRITE_OPERATION_INSERT));
    }
}
