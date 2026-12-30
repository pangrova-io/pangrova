package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.substrait.InsertLiteralRows;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteTaskOptions;

import java.nio.ByteBuffer;

/** Shared source-free literal INSERT envelope, independent of the selected format authority. */
final class LiteralInsertTask {
    private static final String POLICY = "pangrova.policy_context_hash";
    private static final int MAX_PLAN_BYTES = 65536;
    static final int PREFIX_BYTES = 4 + 32 + 32;
    private static final ByteString ZERO_DIGEST = ByteString.copyFrom(new byte[32]);

    private LiteralInsertTask() {}

    /** The detached prefix binds the literal plan and the exact connector-owned output envelope. */
    static ByteString prefix(TaskRequest task, String provider, ByteString purpose) {
        return prefix(task,provider,purpose,false);
    }

    static ByteString prefix(TaskRequest task,String provider,ByteString purpose,boolean paimonPartitions) {
        var expected = envelope(task, provider,paimonPartitions);
        var handle = task.getExecutionOptions().getWrite().getOutputBinding().getConnector().getOutputHandle();
        var plan = task.getSubstraitPlan();
        var columns = handle.getWriteColumnNamesList();
        if (!task.equals(expected) || InsertLiteralRows.decode(plan, columns).isEmpty()
                && !(paimonPartitions && task.getAttempt().getPartitionId() == 0
                        && PaimonEmptyLiteralPlan.matches(plan, columns))) {
            throw denied();
        }
        return purpose.concat(expected.getSubstraitPlanChecksum().getDigest())
                .concat(ProtocolChecksums.sha256(handle.toByteString()).getDigest());
    }

    /** Canonical output only. Each purpose also verifies the input and the exact physical plan. */
    static TaskRequest envelope(TaskRequest task, String provider) {
        return envelope(task,provider,false);
    }

    private static TaskRequest envelope(TaskRequest task,String provider,boolean paimonPartitions) {
        var attempt = task.getAttempt();
        var plan = task.getSubstraitPlan();
        var security = task.getSecurity();
        String policy = security.getPolicyContextHash();
        var write = task.getExecutionOptions().getWrite();
        var output = write.getOutputBinding().getConnector();
        var handle = output.getOutputHandle();
        var catalog = output.getCatalog();
        if (!attempt.hasWorkerExecutionIdentity() || attempt.getStageId() != 0 || (paimonPartitions ? !"paimon".equals(provider) || attempt.getPartitionId()<0 || attempt.getPartitionId()>=PaimonAppendWinner.MAX_ELECTED : attempt.getPartitionId()!=0)
                || plan.isEmpty() || plan.size() > MAX_PLAN_BYTES || !policy.matches("[a-f0-9]{64}")
                || !task.getResourceGrant().getGrantId().equals(attempt.getTaskId() + ":grant")
                || !provider.equals(catalog.getConnectorProvider()) || catalog.getCatalogRevision() <= 0
                || catalog.getCatalogName().isBlank() || catalog.getCatalogIncarnationId().isBlank()
                || !("pangrova.io/connector/" + provider + "/output-handle").equals(handle.getTypeUrl())
                || handle.getCodecVersion() <= 0 || handle.getPayload().isEmpty()
                || !handle.getPayloadChecksum().equals(ProtocolChecksums.sha256(handle.getPayload()))
                || handle.getWriteColumnNamesList().stream().anyMatch(String::isBlank)
                || write.getTargetTable().isBlank()) {
            throw denied();
        }
        return TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_WRITE)
                .setProtocol(task.getProtocol()).setAttempt(attempt).setSecurity(security)
                .setSubstraitPlan(plan).setSubstraitPlanChecksum(ProtocolChecksums.sha256(plan))
                .setResourceGrant(task.getResourceGrant()).setDeadlineEpochMs(task.getDeadlineEpochMs())
                .setTraceContext(task.getTraceContext()).setExecutionOptions(TaskExecutionOptions.newBuilder()
                        .putSessionProperties(POLICY, policy).setWrite(WriteTaskOptions.newBuilder()
                                .setTargetTable(write.getTargetTable()).setWriteMode("INSERT")
                                .setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                                .setOutputBinding(write.getOutputBinding()))).build();
    }

    static ByteString digest(ByteBuffer bytes) {
        if (bytes.remaining() < 32) throw denied();
        var value = ByteString.copyFrom(bytes, 32);
        if (value.equals(ZERO_DIGEST)) throw denied();
        return value;
    }

    static String text(ByteBuffer bytes) {
        if (bytes.remaining() < Integer.BYTES) throw denied();
        int length = bytes.getInt();
        if (length <= 0 || length > bytes.remaining()) throw denied();
        var value = ByteString.copyFrom(bytes, length);
        if (!value.isValidUtf8() || value.toStringUtf8().isBlank()) throw denied();
        return value.toStringUtf8();
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Expected one approved managed literal INSERT");
    }
}
