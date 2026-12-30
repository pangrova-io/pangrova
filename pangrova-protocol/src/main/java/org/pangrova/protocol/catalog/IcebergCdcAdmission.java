package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.CdcWriteOperation;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

import static org.pangrova.protocol.catalog.LiteralInsertTask.digest;
import static org.pangrova.protocol.catalog.LiteralInsertTask.text;

/** The Worker independently reconstructs this partition binding before redeeming a signed admission. */
public final class IcebergCdcAdmission {
    private IcebergCdcAdmission() {}

    public static ByteString prefix(TaskRequest task) {
        var input = task.getCdcIngest();
        if (task.getTaskKind() != TaskKind.TASK_KIND_CDC_INGEST || !task.hasCdcIngest()
                || input.hasRealtimeOutput() || task.getSplitsCount() != 0 || task.getExecutionOptions().hasWrite()
                || !task.getSubstraitPlan().isEmpty() || !input.getWrite().hasConnector()
                || !"iceberg".equals(input.getWrite().getConnector().getCatalog().getConnectorProvider())
                || input.getRangesCount() != 1 || input.getBaseSnapshotId() <= 0
                || !input.getTenantId().equals(task.getSecurity().getTenantId())
                || !input.getAllowedOperationsList().equals(List.of(CdcWriteOperation.CDC_WRITE_OPERATION_INSERT))) {
            throw invalid();
        }
        var range = input.getRanges(0);
        var epoch = Long.parseLong(input.getSourceOwnershipEpoch());
        if (epoch < 0 || !Long.toString(epoch).equals(input.getSourceOwnershipEpoch())
                || range.getTopic().isBlank() || range.getPartition() < 0 || range.getStartOffset() < 0
                || range.getStartOffset() >= range.getEndOffset()) throw invalid();
        var digest = Sha256Digests.sha256();
        digest.update("pangrova-iceberg-cdc-input-v1\0".getBytes(StandardCharsets.US_ASCII));
        for (String part : List.of(input.getStreamId(), input.getSourceProvider(), input.getSourceIncarnation())) {
            if (part.isBlank()) throw invalid();
            var bytes = part.getBytes(StandardCharsets.UTF_8);
            digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
            digest.update(bytes);
        }
        digest.update(ByteBuffer.allocate(Long.BYTES).putLong(epoch).array());
        digest.update(Sha256Digests.sha256().digest(range.getTopicBytes().toByteArray()));
        digest.update(ByteBuffer.allocate(Integer.BYTES + 2 * Long.BYTES).putInt(range.getPartition())
                .putLong(range.getStartOffset()).putLong(range.getEndOffset()).array());
        return SubmitTaskRequest.ICEBERG_CDC_PREFIX.concat(ByteString.copyFrom(
                Sha256Digests.sha256().digest(input.toByteArray()))).concat(ByteString.copyFrom(digest.digest()))
                .concat(ByteString.copyFrom(ByteBuffer.allocate(Long.BYTES).putLong(input.getBaseSnapshotId()).array()));
    }

    public static TaskAdmissionSealRequest require(TaskRequest task, ByteString approval) {
        var prefix = prefix(task);
        if (approval.size() > SubmitTaskRequest.MAX_WRITE_APPROVAL_BYTES || !approval.startsWith(prefix)
                || approval.size() <= prefix.size() + 104) throw invalid();
        var bytes = approval.substring(prefix.size()).asReadOnlyByteBuffer();
        var binding = task.getCdcIngest();
        var deployment = binding.getWrite().getConnector().getCatalog();
        long authorization = bytes.getLong();
        long revision = bytes.getLong();
        var uuid = new UUID(bytes.getLong(), bytes.getLong());
        long head = bytes.getLong();
        digest(bytes);
        digest(bytes);
        if (authorization <= 0 || head <= 0 || revision != deployment.getCatalogRevision()
                || !uuid.toString().equals(binding.getTargetTableUuid())
                || !text(bytes).equals(deployment.getCatalogName())
                || !text(bytes).equals(deployment.getCatalogIncarnationId())
                || text(bytes).isBlank() || text(bytes).isBlank()
                || !text(bytes).equals(task.getSecurity().getTenantId())
                || !text(bytes).equals(task.getSecurity().getPrincipal()) || bytes.remaining() <= 32) {
            throw invalid();
        }
        var seal = CanonicalTaskAdmissionSeals.create(task);
        CanonicalTaskAdmissionSeals.validate(seal, seal.getAttempt().getTaskId());
        return seal;
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Missing the original single-partition Iceberg CDC append");
    }
}
