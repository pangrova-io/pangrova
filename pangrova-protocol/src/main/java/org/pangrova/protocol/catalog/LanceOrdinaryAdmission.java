package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/** A managed physical INSERT cannot reuse a read, CDC or original Arrow task signature. */
public final class LanceOrdinaryAdmission {
    private LanceOrdinaryAdmission() {}

    public static boolean isOrdinary(TaskRequest task) {
        return task.getTaskKind() == TaskKind.TASK_KIND_WRITE
                && task.getExecutionOptions().getWrite().getOutputBinding().getLance().hasOrdinaryFile();
    }

    /** Require the full physical allocation and the very same task seal that Meta selects. */
    public static TaskAdmissionSealRequest require(TaskRequest task, ByteString approval) {
        var prefix = SubmitTaskRequest.LANCE_ORDINARY_PREFIX;
        requireShape(task);
        if (!approval.startsWith(prefix)
                || approval.size() <= prefix.size() + Integer.BYTES
                || approval.size() > SubmitTaskRequest.MAX_WRITE_APPROVAL_BYTES) throw invalid();
        var inventory = LanceOrdinaryFilePlan.inventory(task);
        if (!inventory.provider().equals("lance") || inventory.ordinaryTransaction() == null) throw invalid();
        var seal = CanonicalTaskAdmissionSeals.create(task);
        CanonicalTaskAdmissionSeals.validate(seal, seal.getAttempt().getTaskId());
        var size = approval.substring(prefix.size()).asReadOnlyByteBuffer().getInt();
        var offset = prefix.size() + Integer.BYTES;
        var security = task.getSecurity();
        var subject = field(security.getTenantId()).concat(field(security.getPrincipal()));
        if (size <= seal.getSerializedSize() || size > approval.size() - offset - subject.size()
                || !approval.substring(offset, offset + size).endsWith(seal.toByteString())
                || !approval.substring(offset + size).startsWith(subject)) throw invalid();
        return seal;
    }

    private static void requireShape(TaskRequest task) {
        if (!isOrdinary(task) || !"INSERT".equals(task.getExecutionOptions().getWrite().getWriteMode())
                || task.getSplitsCount() != 0 || task.hasCdcIngest()
                || !task.getAttempt().hasWorkerExecutionIdentity() || task.hasWorkerLocalCopyInput()
                || task.getWorkerLocalStorageBindingsCount() != 0) throw invalid();
    }

    private static ByteString field(String value) {
        var bytes = value.getBytes(StandardCharsets.UTF_8);
        if (value.isBlank() || bytes.length > 1024 || value.chars().anyMatch(Character::isISOControl)) throw invalid();
        return ByteString.copyFrom(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array())
                .concat(ByteString.copyFrom(bytes));
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid ordinary Lance task selection");
    }
}
