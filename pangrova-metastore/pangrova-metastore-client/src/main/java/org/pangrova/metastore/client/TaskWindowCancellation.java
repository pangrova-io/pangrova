package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.client.task.TaskWindowChecks;
import org.pangrova.protocol.meta.v1.TaskWindowCancelAction;
import org.pangrova.protocol.meta.v1.TaskWindowMutationReceipt;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;

import java.io.DataOutputStream;
import java.io.IOException;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;

/** Canonical cancellation intent and the custody change proven by its committed receipt. */
@Internal
public final class TaskWindowCancellation {
    private TaskWindowCancellation() {}

    /** The common intent has already written the action tag and the execution owner fence. */
    static void append(DataOutputStream out, TaskWindowCancelAction action) throws IOException {
        requireAction(action);
        out.writeInt(action.getSlotIndex());
        out.writeInt(action.getAttemptNumber());
        action.getAttemptId().writeTo(out);
        action.getRequestChecksum().writeTo(out);
        out.writeBoolean(action.getCancelWindow());
        out.writeBoolean(action.getProvenDrain());
        // Rust encodes the optional digest with its own presence tag after the proof flag.
        out.writeBoolean(!action.getDrainProofSha256().isEmpty());
        action.getDrainProofSha256().writeTo(out);
    }

    private static void requireAction(TaskWindowCancelAction action) {
        require(action.hasOwnerFence() && action.hasSlotIndex() && action.getSlotIndex() >= 0
                && action.getSlotIndex() < 64 && action.getAttemptNumber() > 0 && action.getAttemptNumber() <= 4
                && TaskWindowChecks.validAttemptId(action.getAttemptId()) && action.getRequestChecksum().size() == 32
                && action.hasCancelWindow() && action.hasProvenDrain(), "Invalid task window cancellation");
        require(action.getProvenDrain() ? TaskWindowChecks.validDigest(action.getDrainProofSha256())
                : action.getDrainProofSha256().isEmpty(), "Inconsistent task window drain proof");
    }

    /** Verify the cancellation after the common envelope, original intent digest and coverage frontier. */
    public static void requireReceipt(TaskWindowMutationRequest original, TaskWindowMutationReceipt receipt,
            long bits) {
        var action = original.getCancel();
        requireAction(action);
        TaskWindowChecks.requireOwner(original, action.getOwnerFence());
        var result = receipt.getCancelled();
        require(receipt.hasCancelled() && result.getOwnerFence().equals(action.getOwnerFence())
                && result.hasSlotIndex() && result.getSlotIndex() == action.getSlotIndex()
                && result.getAttemptNumber() == action.getAttemptNumber()
                && result.getAttemptId().equals(action.getAttemptId())
                && result.getRequestChecksum().equals(action.getRequestChecksum())
                && result.hasCancelWindow() && result.getCancelWindow() == action.getCancelWindow()
                && result.hasProvenDrain() && result.getProvenDrain() == action.getProvenDrain(),
                "Foreign task window cancellation");
        boolean dispatched = TaskWindowChecks.validDigest(action.getRequestChecksum());
        // An all-zero checksum identifies an undispatched reservation. A dispatched attempt
        // without a proof may receive DrainUnproven, but never a positive cancellation receipt.
        require(!dispatched || action.getProvenDrain(), "Unproven task drain");
        require(receipt.getSlotsReserved() > 0 && receipt.getCreditsUsed() < TaskWindowChecks.MAX_CREDITS,
                "Cancellation did not release an attempt credit");
        long slot = 1L << action.getSlotIndex();
        if (bits != 0 && !dispatched) {
            require(receipt.getSlotsReserved() > 1 && bits != slot, "Unissued attempt cannot supply coverage");
        }
        if (bits != 0 && receipt.getSlotsReserved() == 1) {
            require((bits & slot) != 0, "Single completion must cover its own slot");
        }
        requireState(action.getCancelWindow(), receipt, bits);
    }

    private static void requireState(boolean cancelWindow, TaskWindowMutationReceipt receipt, long bits) {
        boolean released = receipt.getReleased();
        boolean drained = receipt.getCreditsUsed() == 0;
        boolean valid = switch (receipt.getState()) {
            case TASK_WINDOW_STATE_OPEN -> !cancelWindow && !released && bits != -1L;
            case TASK_WINDOW_STATE_CANCELLED -> cancelWindow && released && drained && bits != -1L;
            // A completed window can still hold credits. Draining a prior attempt preserves
            // the original contiguous coverage, which may include slots covered by another task.
            case TASK_WINDOW_STATE_COMPLETE -> !cancelWindow && released == drained
                    && (bits & (bits + 1)) == 0 && Long.bitCount(bits) >= receipt.getSlotsReserved()
                    && (bits & (1L << receipt.getCancelled().getSlotIndex())) != 0;
            default -> false;
        };
        require(valid, "Inconsistent window state after cancellation");
    }
}
