package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.TaskWindowCancelAction;
import org.pangrova.protocol.meta.v1.TaskWindowCancelledOutcome;
import org.pangrova.protocol.meta.v1.TaskWindowMutationReceipt;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.meta.v1.TaskWindowOwnerFence;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.pangrova.protocol.meta.v1.TaskWindowState.TASK_WINDOW_STATE_CANCELLED;
import static org.pangrova.protocol.meta.v1.TaskWindowState.TASK_WINDOW_STATE_COMPLETE;
import static org.pangrova.protocol.meta.v1.TaskWindowState.TASK_WINDOW_STATE_OPEN;

final class TaskWindowCancellationTest {
    private static final TaskWindowOwnerFence FENCE = TaskWindowOwnerFence.newBuilder()
            .setExecutionId("query").setOwnerId("coord").setOwnerIncarnation("inc").setFencingToken(7).build();
    private static final ByteString ID = ByteString.copyFromUtf8("a".repeat(16));
    private static final ByteString CHECKSUM = ByteString.copyFromUtf8("b".repeat(32));
    private static final ByteString PROOF = ByteString.copyFromUtf8("c".repeat(32));
    private static final ByteString ZERO = ByteString.copyFrom(new byte[32]);
    private static final TaskWindowCancelAction RESERVED = TaskWindowCancelAction.newBuilder().setOwnerFence(FENCE)
            .setSlotIndex(0).setAttemptNumber(1).setAttemptId(ID).setRequestChecksum(ZERO)
            .setCancelWindow(false).setProvenDrain(false).build();
    private static final TaskWindowCancelAction DRAIN = RESERVED.toBuilder().setSlotIndex(63).setAttemptNumber(4)
            .setRequestChecksum(CHECKSUM).setProvenDrain(true).setDrainProofSha256(PROOF).build();

    @Test
    void encodesBigEndianAttemptAndSeparateOptionTagAfterBothFlags() throws IOException {
        assertEquals("0000000000000001" + "61".repeat(16) + "00".repeat(32) + "000000", encoded(RESERVED));
        assertEquals("0000003f00000004" + "61".repeat(16) + "62".repeat(32) + "010101" + "63".repeat(32),
                encoded(DRAIN.toBuilder().setCancelWindow(true).build()));
        assertEquals("0000003f00000004" + "61".repeat(16) + "62".repeat(32) + "000101" + "63".repeat(32),
                encoded(DRAIN));
    }

    @Test
    void malformedIdentitiesFlagsAndProofsFailBeforeEncoding() {
        for (var invalid : new TaskWindowCancelAction.Builder[] {
                RESERVED.toBuilder().clearOwnerFence(), RESERVED.toBuilder().clearSlotIndex(),
                RESERVED.toBuilder().setSlotIndex(-1), RESERVED.toBuilder().setSlotIndex(64),
                RESERVED.toBuilder().clearAttemptNumber(), RESERVED.toBuilder().setAttemptNumber(5),
                RESERVED.toBuilder().setAttemptNumber(-1), RESERVED.toBuilder().setAttemptId(ID.substring(1)),
                RESERVED.toBuilder().setAttemptId(ZERO.substring(0, 16)),
                RESERVED.toBuilder().setRequestChecksum(CHECKSUM.substring(1)),
                RESERVED.toBuilder().clearCancelWindow(), RESERVED.toBuilder().clearProvenDrain(),
                RESERVED.toBuilder().setDrainProofSha256(PROOF), DRAIN.toBuilder().clearDrainProofSha256(),
                DRAIN.toBuilder().setDrainProofSha256(PROOF.substring(1)), DRAIN.toBuilder().setDrainProofSha256(ZERO)
        }) {
            assertThrows(IllegalArgumentException.class, () -> encoded(invalid.build()));
        }
    }

    @Test
    void everyCancellationOutcomeFieldMustMatchEvenWhenFalseOrZero() {
        var receipt = receipt(RESERVED);
        check(RESERVED, receipt, 0);
        var result = receipt.getCancelled();
        for (var foreign : new TaskWindowCancelledOutcome.Builder[] {
                result.toBuilder().setOwnerFence(FENCE.toBuilder().setFencingToken(8)),
                result.toBuilder().clearSlotIndex(), result.toBuilder().setSlotIndex(1),
                result.toBuilder().setAttemptNumber(2), result.toBuilder().setAttemptId(ID.substring(1)),
                result.toBuilder().setRequestChecksum(CHECKSUM), result.toBuilder().clearCancelWindow(),
                result.toBuilder().setCancelWindow(true), result.toBuilder().clearProvenDrain(),
                result.toBuilder().setProvenDrain(true)
        }) {
            reject(RESERVED, receipt.toBuilder().setCancelled(foreign), 0);
        }
        reject(RESERVED, receipt.toBuilder().clearCancelled(), 0);
        var foreign = RESERVED.toBuilder().setOwnerFence(FENCE.toBuilder().setOwnerIncarnation("other")).build();
        reject(foreign, receipt(foreign).toBuilder(), 0);
    }

    @Test
    void dispatchedWorkNeedsPositiveDrainEvidenceEvenIfTheServerEchoesTheClaim() throws IOException {
        var missing = RESERVED.toBuilder().setRequestChecksum(CHECKSUM).build();
        assertEquals("0000000000000001" + "61".repeat(16) + "62".repeat(32) + "000000", encoded(missing));
        reject(missing, receipt(missing).toBuilder(), 0);
        check(DRAIN, receipt(DRAIN), 0);
    }

    @Test
    void closingRequiresTheWindowReleaseAndNoOutstandingCredit() {
        var close = RESERVED.toBuilder().setCancelWindow(true).build();
        var closed = receipt(close).toBuilder().setState(TASK_WINDOW_STATE_CANCELLED).setReleased(true).build();
        check(close, closed, 0);
        check(close, closed.toBuilder().setSlotsReserved(2).build(), 2);
        reject(close, closed.toBuilder().setCreditsUsed(1), 0);
        reject(close, closed.toBuilder().setReleased(false), 0);
        reject(close, receipt(close).toBuilder(), 0);
        reject(close, closed.toBuilder().setState(TASK_WINDOW_STATE_COMPLETE), 1);
        reject(close, closed.toBuilder().setSlotsReserved(2), -1L);
        reject(DRAIN, receipt(DRAIN).toBuilder().setState(TASK_WINDOW_STATE_CANCELLED).setReleased(true), 0);
    }

    @Test
    void reservedCancellationDoesNotCreateCoverageOrReleaseAnOpenWindow() {
        var open = receipt(RESERVED);
        reject(RESERVED, open.toBuilder().setSlotsReserved(0), 0);
        reject(RESERVED, open.toBuilder().setCreditsUsed(1_000_000), 0);
        reject(RESERVED, open.toBuilder().setReleased(true), 0);
        reject(RESERVED, open.toBuilder(), 2);
        reject(RESERVED, open.toBuilder().setSlotsReserved(2), 1);
        check(RESERVED, open.toBuilder().setSlotsReserved(2).setCreditsUsed(1).build(), 3);
        reject(DRAIN, receipt(DRAIN).toBuilder(), 1);
        reject(DRAIN, receipt(DRAIN).toBuilder(), -1L);
    }

    @Test
    void completingPriorCustodyPreservesTheWinningCoverageIncludingTheHighBit() {
        var complete = receipt(DRAIN).toBuilder().setState(TASK_WINDOW_STATE_COMPLETE).setReleased(true).build();
        check(DRAIN, complete, -1L);
        check(DRAIN, complete.toBuilder().setSlotsReserved(2).setReleased(false).setCreditsUsed(3).build(), -1L);
        reject(DRAIN, complete.toBuilder().setCreditsUsed(1), -1L);
        reject(DRAIN, complete.toBuilder().setReleased(false), -1L);
        reject(DRAIN, complete.toBuilder(), Long.MAX_VALUE);
        reject(DRAIN, complete.toBuilder(), Long.MIN_VALUE);
        var covered = receipt(RESERVED).toBuilder().setState(TASK_WINDOW_STATE_COMPLETE)
                .setSlotsReserved(2).setReleased(true).build();
        check(RESERVED, covered, 3);
        reject(RESERVED, covered.toBuilder().setSlotsReserved(3), 3);
    }

    private static String encoded(TaskWindowCancelAction action) throws IOException {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            TaskWindowCancellation.append(out, action);
        }
        return HexFormat.of().formatHex(bytes.toByteArray());
    }

    private static TaskWindowMutationReceipt receipt(TaskWindowCancelAction action) {
        return TaskWindowMutationReceipt.newBuilder().setState(TASK_WINDOW_STATE_OPEN).setReleased(false)
                .setSlotsReserved(1).setCreditsUsed(0)
                .setCancelled(TaskWindowCancelledOutcome.newBuilder().setOwnerFence(action.getOwnerFence())
                        .setSlotIndex(action.getSlotIndex()).setAttemptNumber(action.getAttemptNumber())
                        .setAttemptId(action.getAttemptId()).setRequestChecksum(action.getRequestChecksum())
                        .setCancelWindow(action.getCancelWindow()).setProvenDrain(action.getProvenDrain())).build();
    }

    private static void check(TaskWindowCancelAction action, TaskWindowMutationReceipt receipt, long bits) {
        var original = TaskWindowMutationRequest.newBuilder().setExecutionId("query").setCancel(action)
                .setOwner(CoordinatorProcessFence.newBuilder().setIdentity(CoordinatorProcessIdentity.newBuilder()
                        .setCoordinatorId("coord").setIncarnation("inc"))).build();
        TaskWindowCancellation.requireReceipt(original, receipt, bits);
    }

    private static void reject(TaskWindowCancelAction action, TaskWindowMutationReceipt.Builder receipt, long bits) {
        assertThrows(IllegalArgumentException.class, () -> check(action, receipt.build(), bits));
    }
}
