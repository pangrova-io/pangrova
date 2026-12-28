package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.substrait.InsertLiteralRows;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteTaskOptions;

import java.nio.ByteBuffer;
import java.util.UUID;

/** One sealed, source-free INSERT into a selected existing managed Iceberg snapshot. */
@Internal
public final class IcebergWriteTaskContract {
    private static final String POLICY = "pangrova.policy_context_hash";
    private static final int MAX_PLAN_BYTES = 65536;
    private static final int PREFIX_BYTES = 4 + 32 + 32;
    private static final ByteString ZERO_DIGEST = ByteString.copyFrom(new byte[32]);

    private IcebergWriteTaskContract() {}

    /** The detached prefix binds the literal plan and the exact connector-owned output envelope. */
    public static ByteString prefix(TaskRequest task) {
        var attempt = task.getAttempt();
        var plan = task.getSubstraitPlan();
        var security = task.getSecurity();
        String policy = security.getPolicyContextHash();
        var write = task.getExecutionOptions().getWrite();
        var output = write.getOutputBinding().getConnector();
        var handle = output.getOutputHandle();
        var catalog = output.getCatalog();
        if (!attempt.hasWorkerExecutionIdentity() || attempt.getStageId() != 0 || attempt.getPartitionId() != 0
                || plan.isEmpty() || plan.size() > MAX_PLAN_BYTES || !policy.matches("[a-f0-9]{64}")
                || !task.getResourceGrant().getGrantId().equals(attempt.getTaskId() + ":grant")
                || !"iceberg".equals(catalog.getConnectorProvider()) || catalog.getCatalogRevision() <= 0
                || catalog.getCatalogName().isBlank() || catalog.getCatalogIncarnationId().isBlank()
                || !"pangrova.io/connector/iceberg/output-handle".equals(handle.getTypeUrl())
                || handle.getCodecVersion() <= 0 || handle.getPayload().isEmpty()
                || !handle.getPayloadChecksum().equals(ProtocolChecksums.sha256(handle.getPayload()))
                || handle.getWriteColumnNamesList().stream().anyMatch(String::isBlank)
                || write.getTargetTable().isBlank()) {
            throw denied();
        }
        var expected = TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_WRITE)
                .setProtocol(task.getProtocol()).setAttempt(attempt).setSecurity(security)
                .setSubstraitPlan(plan).setSubstraitPlanChecksum(ProtocolChecksums.sha256(plan))
                .setResourceGrant(task.getResourceGrant()).setDeadlineEpochMs(task.getDeadlineEpochMs())
                .setTraceContext(task.getTraceContext()).setExecutionOptions(TaskExecutionOptions.newBuilder()
                        .putSessionProperties(POLICY, policy).setWrite(WriteTaskOptions.newBuilder()
                                .setTargetTable(write.getTargetTable()).setWriteMode("INSERT")
                                .setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                                .setOutputBinding(write.getOutputBinding()))).build();
        if (!task.equals(expected) || InsertLiteralRows.decode(plan, handle.getWriteColumnNamesList()).isEmpty()) {
            throw denied();
        }
        return SubmitTaskRequest.ICEBERG_WRITE_PREFIX.concat(expected.getSubstraitPlanChecksum().getDigest())
                .concat(ProtocolChecksums.sha256(handle.toByteString()).getDigest());
    }

    /** Verify the physical task before sending its exact admission seal to Meta. */
    public static TaskAdmissionSealRequest require(TaskRequest task, ByteString approval) {
        if (!approval.startsWith(prefix(task))) throw denied();
        selected(task, approval);
        return CanonicalTaskAdmissionSeals.create(task);
    }

    /** Supplied by the Worker-only authenticated selection, never by the detached HTTP request. */
    public record Head(String tableLocation, String metadataLocation, int formatVersion,
            ExactObjectRevision metadata, String metadataSha256) {
        public Head {
            if (metadata.provider() != StorageType.S3 || formatVersion < 1 || formatVersion > 3
                    || !Sha256Digests.isSha256Hex(metadataSha256) || metadata.sizeBytes() <= 0
                    || !metadataLocation.startsWith(tableLocation + "/metadata/")) {
                throw denied();
            }
            StorageObjectScope.object("s3", tableLocation, metadataLocation);
        }
    }

    /** Used after connector decode to recheck the connector-owned identity before creating a sink. */
    public record Target(UUID tableUuid, long baseSnapshot, String schema, String table) {}

    /** This parser supplies no authority. The Worker additionally requires the live Meta proof over all bytes. */
    public static Target selected(TaskRequest task, ByteString approval) {
        if (!approval.startsWith(SubmitTaskRequest.ICEBERG_WRITE_PREFIX)
                || approval.size() > SubmitTaskRequest.MAX_WRITE_APPROVAL_BYTES
                || approval.size() <= PREFIX_BYTES + 6 * Long.BYTES + 2 * 32) throw denied();
        var bytes = approval.asReadOnlyByteBuffer();
        bytes.position(PREFIX_BYTES);
        var write = task.getExecutionOptions().getWrite();
        var deployment = write.getOutputBinding().getConnector().getCatalog();
        long snapshot = bytes.getLong();
        long authorization = bytes.getLong();
        long revision = bytes.getLong();
        var uuid = new UUID(bytes.getLong(), bytes.getLong());
        long head = bytes.getLong();
        digest(bytes);
        digest(bytes);
        String catalog = text(bytes);
        String incarnation = text(bytes);
        String schema = text(bytes);
        String table = text(bytes);
        var output = digest(bytes);
        // Only Meta has the write authorization record. Its digest must be nonzero and covered
        // by the verified approval, including the canonical request and this exact output.
        digest(bytes);
        var security = task.getSecurity();
        if (snapshot <= 0 || authorization <= 0 || head <= 0 || uuid.equals(new UUID(0, 0))
                || revision != deployment.getCatalogRevision() || !catalog.equals(deployment.getCatalogName())
                || !incarnation.equals(deployment.getCatalogIncarnationId())
                || !String.join(".", catalog, schema, table).equals(write.getTargetTable())
                || !output.equals(ProtocolChecksums.sha256(write.getOutputBinding().toByteString()).getDigest())
                || !text(bytes).equals(security.getTenantId()) || !text(bytes).equals(security.getPrincipal())
                || bytes.remaining() <= 32) {
            throw denied();
        }
        return new Target(uuid, snapshot, schema, table);
    }

    private static ByteString digest(ByteBuffer bytes) {
        if (bytes.remaining() < 32) throw denied();
        var value = ByteString.copyFrom(bytes, 32);
        if (value.equals(ZERO_DIGEST)) throw denied();
        return value;
    }

    private static String text(ByteBuffer bytes) {
        if (bytes.remaining() < Integer.BYTES) throw denied();
        int length = bytes.getInt();
        if (length <= 0 || length > bytes.remaining()) throw denied();
        var value = ByteString.copyFrom(bytes, length);
        if (!value.isValidUtf8() || value.toStringUtf8().isBlank()) throw denied();
        return value.toStringUtf8();
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Expected one approved managed Iceberg literal INSERT");
    }
}
