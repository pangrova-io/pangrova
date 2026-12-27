package org.pangrova.metastore.client.task;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.meta.v1.TaskWindowAttemptState;
import org.pangrova.protocol.meta.v1.TaskWindowDrainState;
import org.pangrova.protocol.meta.v1.TaskWindowOutcome;
import org.pangrova.protocol.meta.v1.TaskWindowObservation;
import org.pangrova.protocol.meta.v1.TaskWindowSinkContract;
import org.pangrova.protocol.meta.v1.TaskWindowSlotObservation;
import org.pangrova.protocol.meta.v1.TaskWindowState;

import java.nio.charset.StandardCharsets;
import org.pangrova.metastore.client.codec.MetaWireCodec;

/** Exact reservation recovered from the original external-write plan and attempt. */
@Internal
public record ExternalWriteReservation(String executionId, ByteString windowId, int windowAttemptNumber,
        long fencingToken, ByteString planRosterSha256, int slotIndex, String taskId,
        int attemptNumber, ByteString attemptId) {
    public ExternalWriteReservation {
        windowId = MetaWireCodec.snapshot(windowId);
        planRosterSha256 = MetaWireCodec.snapshot(planRosterSha256);
        attemptId = MetaWireCodec.snapshot(attemptId);
        if (fencingToken <= 0 || windowAttemptNumber == 0 || slotIndex < 0 || slotIndex >= 64
                || taskId.length() > 512 || taskId.isBlank() || taskId.indexOf(0) >= 0
                || taskId.codePointCount(0, taskId.length()) > 256
                || !StandardCharsets.UTF_8.newEncoder().canEncode(taskId)
                || attemptNumber < 1 || attemptNumber >= 4 || !TaskWindowChecks.validAttemptId(attemptId)
                || !TaskWindowChecks.validDigest(planRosterSha256)) {
            throw new IllegalArgumentException("Invalid task window reservation");
        }
    }

    @Override public ByteString windowId() { return MetaWireCodec.snapshot(windowId); }
    @Override public ByteString planRosterSha256() { return MetaWireCodec.snapshot(planRosterSha256); }
    @Override public ByteString attemptId() { return MetaWireCodec.snapshot(attemptId); }

    /** A dispatch racing this observation still blocks Replace at apply for external writes. */
    boolean matches(TaskWindowObservation current) {
        if (!current.getExecutionId().equals(executionId) || !current.getWindowId().equals(windowId)
                || current.getWindowAttemptNumber() != windowAttemptNumber
                || current.getOwnerFence().getFencingToken() != fencingToken
                || !current.getPlanRosterSha256().equals(planRosterSha256)
                || current.getState() != TaskWindowState.TASK_WINDOW_STATE_OPEN
                || !current.hasReleased() || current.getReleased()) {
            return false;
        }
        for (var slot : current.getSlotsList()) {
            if (slot.hasSlotIndex() && slot.getSlotIndex() == slotIndex) {
                return slot.getTaskId().equals(taskId) && slot.getAttemptNumber() == attemptNumber
                        && slot.getAttemptId().equals(attemptId) && reserved(slot);
            }
        }
        return false;
    }

    private static boolean reserved(TaskWindowSlotObservation slot) {
        return slot.getSink() == TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_EXTERNAL_WRITES
                && slot.getState() == TaskWindowAttemptState.TASK_WINDOW_ATTEMPT_STATE_RESERVED
                && !slot.getCreditReleased()
                && slot.getWorkerIncarnationSha256().isEmpty() && slot.getPlanRosterSha256().isEmpty()
                && slot.getRequestChecksum().isEmpty()
                && slot.getOutcome() == TaskWindowOutcome.TASK_WINDOW_OUTCOME_UNSPECIFIED
                && slot.getDrainState() == TaskWindowDrainState.TASK_WINDOW_DRAIN_STATE_UNSPECIFIED
                && !slot.hasWinningAttemptNumber()
                && slot.getCoverageBitmap().isEmpty() && slot.getCanonicalOutputManifestRef().isEmpty();
    }
}
