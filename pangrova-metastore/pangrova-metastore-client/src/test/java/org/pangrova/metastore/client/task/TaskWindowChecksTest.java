package org.pangrova.metastore.client.task;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.TaskWindowDispatchAction;
import org.pangrova.protocol.meta.v1.TaskWindowDispatchedOutcome;
import org.pangrova.protocol.meta.v1.TaskWindowMutationReceipt;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.meta.v1.TaskWindowOpenAction;
import org.pangrova.protocol.meta.v1.TaskWindowOpenedOutcome;
import org.pangrova.protocol.meta.v1.TaskWindowOwnerFence;
import org.pangrova.protocol.meta.v1.TaskWindowReserveAction;
import org.pangrova.protocol.meta.v1.TaskWindowReservedOutcome;
import org.pangrova.protocol.meta.v1.TaskWindowScopeFence;
import org.pangrova.protocol.meta.v1.TaskWindowSinkContract;
import org.pangrova.protocol.meta.v1.TaskWindowState;

import java.nio.ByteBuffer;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.pangrova.metastore.client.task.TaskWindowChecks.requireReceipt;

final class TaskWindowChecksTest {
    private static final TaskWindowOwnerFence FENCE = TaskWindowOwnerFence.newBuilder()
            .setExecutionId("query").setOwnerId("coord").setOwnerIncarnation("inc").setFencingToken(8).build();
    private static final CoordinatorProcessFence OWNER = CoordinatorProcessFence.newBuilder()
            .setIdentity(CoordinatorProcessIdentity.newBuilder().setCoordinatorId("coord").setIncarnation("inc"))
            .setGeneration(4).setToken(7).build();
    private static final ReadRoute ROUTE = ReadRoute.newBuilder().setClusterIncarnation(text("cluster"))
            .setGroupId(text("root")).setScopeId(text("system/execution-owner/v1"))
            .setAuthorityEpoch(1).setOwnerEpoch(1).setDirectoryRevision(7).build();
    private static final TaskWindowScopeFence SCOPE = TaskWindowScopeFence.newBuilder()
            .setClusterIncarnation(ROUTE.getClusterIncarnation()).setGroupId(ROUTE.getGroupId())
            .setScopeId(ROUTE.getScopeId()).setAuthorityEpoch(1).setOwnerEpoch(1).build();
    private static final AnchorInstant DEADLINE = AnchorInstant.newBuilder().setEpochSecond(500).setNano(0).build();
    private static final ByteString DIGEST = text("a".repeat(32));
    private static final ByteString OTHER = text("b".repeat(32));
    private static final ByteString ATTEMPT = text("c".repeat(16));

    private static ByteString text(String value) {
        return ByteString.copyFromUtf8(value);
    }

    private static ByteString bigEndian(long bits) {
        return ByteString.copyFrom(ByteBuffer.allocate(Long.BYTES).putLong(bits).array());
    }

    private static TaskWindowMutationRequest.Builder original(String operation) {
        return TaskWindowMutationRequest.newBuilder().setRoute(ROUTE).setOwner(OWNER).setExecutionId("query")
                .setWindowId(text("window")).setWindowAttemptNumber(3).setOperationId(text(operation))
                .setAbsoluteDeadline(DEADLINE).setIntentSha256(DIGEST);
    }

    private static TaskWindowMutationReceipt.Builder receipt(TaskWindowMutationRequest request) {
        return TaskWindowMutationReceipt.newBuilder().setOperationId(request.getOperationId()).setIntentSha256(DIGEST)
                .setOriginalDeadline(DEADLINE).setAppliedRevision(8).setOwner(OWNER).setExecutionId("query")
                .setWindowId(request.getWindowId()).setWindowAttemptNumber(3).setReleased(false)
                .setState(TaskWindowState.TASK_WINDOW_STATE_OPEN).setCoverageBitmap(bigEndian(0))
                .setConfirmedFrontier(0).setCreditsUsed(0).setSlotsReserved(0);
    }

    private static void reject(TaskWindowMutationRequest request, TaskWindowMutationReceipt receipt,
            Consumer<TaskWindowMutationReceipt.Builder> change) {
        var changed = receipt.toBuilder();
        change.accept(changed);
        var invalid = changed.build();
        assertThrows(IllegalArgumentException.class, () -> requireReceipt(request, invalid));
    }

    @Test
    void openRequiresTheExactQuotaRosterScopeAndUnusedWindow() {
        var expiry = DEADLINE.toBuilder().setEpochSecond(900).build();
        // Canonical S3 reference with a two-byte key length and version length.
        var manifest = text("\001" + "s".repeat(32) + "\000\006roster\000\002v1")
                .concat(bigEndian(64)).concat(OTHER);
        var request = original("open").setOpen(TaskWindowOpenAction.newBuilder().setOwnerFence(FENCE)
                .setScopeFence(SCOPE).setReservedCredits(7).setSlotCount(6).setExpectedSlots(4)
                .setPlanRosterSha256(DIGEST).setParticipantSetSha256(OTHER)
                .setCanonicalRosterManifestRef(manifest).setExpiresAt(expiry)).build();
        var result = receipt(request).setOpened(TaskWindowOpenedOutcome.newBuilder().setOwnerFence(FENCE)
                .setScopeFence(SCOPE).setReservedCredits(7).setSlotCount(6).setExpectedSlots(4)
                .setPlanRosterSha256(DIGEST).setParticipantSetSha256(OTHER)
                .setCanonicalRosterManifestRef(manifest).setExpiresAt(expiry)).build();
        requireReceipt(request, result);
        reject(request, result, b -> b.getOpenedBuilder().setOwnerFence(FENCE.toBuilder().setFencingToken(9)));
        reject(request, result, b -> b.getOpenedBuilder().setScopeFence(SCOPE.toBuilder().setAuthorityEpoch(2)));
        reject(request, result, b -> b.getOpenedBuilder().setReservedCredits(8));
        reject(request, result, b -> b.getOpenedBuilder().setSlotCount(5));
        reject(request, result, b -> b.getOpenedBuilder().setExpectedSlots(5));
        reject(request, result, b -> b.getOpenedBuilder().setPlanRosterSha256(OTHER));
        reject(request, result, b -> b.getOpenedBuilder().setParticipantSetSha256(DIGEST));
        reject(request, result, b -> b.getOpenedBuilder().setCanonicalRosterManifestRef(OTHER));
        reject(request, result, b -> b.getOpenedBuilder().setExpiresAt(DEADLINE));
        reject(request, result, b -> b.setSlotsReserved(1));
        reject(request, result, b -> b.setCreditsUsed(1));
        reject(request, result, TaskWindowMutationReceipt.Builder::clearSlotsReserved);
        reject(request, result, TaskWindowMutationReceipt.Builder::clearCreditsUsed);
        reject(request, result, b -> b.setCoverageBitmap(bigEndian(2)));
        reject(request, result, b -> b.setReserved(reservation(0)));
    }

    private static TaskWindowMutationRequest reserve(int index) {
        return original("reserve").setReserve(TaskWindowReserveAction.newBuilder().setOwnerFence(FENCE)
                .setSlotIndex(index).setTaskId("task")
                .setSink(TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_EXTERNAL_WRITES)
                .setRosterEntrySha256(DIGEST).setAttemptId(ATTEMPT).setCreditCost(3)).build();
    }

    private static TaskWindowReservedOutcome reservation(int index) {
        return TaskWindowReservedOutcome.newBuilder().setOwnerFence(FENCE).setSlotIndex(index).setTaskId("task")
                .setSink(TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_EXTERNAL_WRITES).setAttemptNumber(1)
                .setAttemptId(ATTEMPT).setRosterEntrySha256(DIGEST).setCreditCost(3).build();
    }

    @Test
    void firstReservationMayUseANonzeroSlotButHoldsOnlyItsOwnCredit() {
        var request = reserve(63);
        var result = receipt(request).setSlotsReserved(1).setCreditsUsed(3).setReserved(reservation(63)).build();
        requireReceipt(request, result);
        reject(request, result, b -> b.setCreditsUsed(4));
        reject(request, result, b -> b.setCreditsUsed(2));
        reject(request, result, b -> b.setSlotsReserved(0));
        reject(request, result, b -> b.setCoverageBitmap(bigEndian(1)).setConfirmedFrontier(1));
        reject(request, result, b -> b.getReservedBuilder().setSlotIndex(1));
        reject(request, result, b -> b.getReservedBuilder().setAttemptNumber(2));
        reject(request, result, b -> b.getReservedBuilder().setAttemptId(text("d".repeat(16))));
        reject(request, result, b -> b.getReservedBuilder().setOwnerFence(FENCE.toBuilder().setFencingToken(9)));
        reject(request, result, b -> b.getReservedBuilder().setRosterEntrySha256(OTHER));
        reject(request, result, b -> b.getReservedBuilder().setTaskId("other"));
        reject(request, result, b -> b.getReservedBuilder().setSinkValue(2));
        reject(request, result, b -> b.getReservedBuilder().setCreditCost(2));
        var pureRequest = request.toBuilder();
        pureRequest.getReserveBuilder().setSink(TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_PURE_IDEMPOTENT);
        var pureResult = result.toBuilder();
        pureResult.getReservedBuilder().setSink(TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_PURE_IDEMPOTENT);
        requireReceipt(pureRequest.build(), pureResult.build());
    }

    @Test
    void anotherCompletedSlotCanCoverTheReservationButCannotCloseTheWindow() {
        var request = reserve(0);
        var result = receipt(request).setSlotsReserved(2).setCreditsUsed(3).setReserved(reservation(0))
                .setCoverageBitmap(bigEndian(3)).setConfirmedFrontier(2).build();
        requireReceipt(request, result);
        reject(request, result, b -> b.getReservedBuilder().clearSlotIndex());
        reject(request, result, b -> b.setConfirmedFrontier(1));
        reject(request, result, b -> b.setCoverageBitmap(bigEndian(1)).setConfirmedFrontier(1));
        reject(request, result, b -> b.setCoverageBitmap(bigEndian(-1)).setConfirmedFrontier(64));
        reject(request, result, b -> b.setCreditsUsed(TaskWindowChecks.MAX_CREDITS + 1));
        reject(request, result, b -> b.setSlotsReserved(65));
    }

    private static TaskWindowMutationRequest dispatch(int slot) {
        return original("dispatch").setDispatch(TaskWindowDispatchAction.newBuilder()
                .setOwnerFence(FENCE).setSlotIndex(slot).setAttemptNumber(2).setAttemptId(ATTEMPT)
                .setWorkerIncarnationSha256(OTHER).setTaskId("task").setPlanRosterSha256(DIGEST)
                .setRequestChecksum(text("r".repeat(32)))).build();
    }

    private static TaskWindowMutationReceipt.Builder dispatched(TaskWindowMutationRequest request) {
        return receipt(request).setDispatched(TaskWindowDispatchedOutcome.newBuilder()
                .setOwnerFence(FENCE).setSlotIndex(request.getDispatch().getSlotIndex()).setAttemptNumber(2)
                .setAttemptId(ATTEMPT).setWorkerIncarnationSha256(OTHER).setTaskId("task")
                .setPlanRosterSha256(DIGEST).setRequestChecksum(text("r".repeat(32))));
    }

    @Test
    void dispatchBindsTheCurrentAttemptWorkerAndExactTaskBytes() {
        var request = dispatch(0);
        var result = dispatched(request).setSlotsReserved(1).setCreditsUsed(4).build();
        requireReceipt(request, result);
        reject(request, result, b -> b.getDispatchedBuilder().setOwnerFence(FENCE.toBuilder().setFencingToken(9)));
        reject(request, result, b -> b.getDispatchedBuilder().clearSlotIndex());
        reject(request, result, b -> b.getDispatchedBuilder().setSlotIndex(1));
        reject(request, result, b -> b.getDispatchedBuilder().setAttemptNumber(1));
        reject(request, result, b -> b.getDispatchedBuilder().setAttemptId(text("x".repeat(16))));
        reject(request, result, b -> b.getDispatchedBuilder().setWorkerIncarnationSha256(DIGEST));
        reject(request, result, b -> b.getDispatchedBuilder().setTaskId("another"));
        reject(request, result, b -> b.getDispatchedBuilder().setPlanRosterSha256(OTHER));
        reject(request, result, b -> b.getDispatchedBuilder().setRequestChecksum(OTHER));
        reject(request, result, b -> b.setReserved(reservation(0)));
        reject(request, result, b -> b.setCreditsUsed(0));
        reject(request, result, b -> b.setSlotsReserved(0));
        reject(request, result, b -> b.setCoverageBitmap(bigEndian(2)));
    }

    @Test
    void dispatchCanOverlapAnotherFinishedSlotButCannotSupplyItsOwnCompletion() {
        var request = dispatch(63);
        var result = dispatched(request).setSlotsReserved(2).setCreditsUsed(1)
                .setCoverageBitmap(bigEndian(Long.MIN_VALUE | 1)).setConfirmedFrontier(1).build();
        requireReceipt(request, result);
        reject(request, result, b -> b.setCoverageBitmap(bigEndian(Long.MIN_VALUE)).setConfirmedFrontier(0));
        reject(request, result, b -> b.setConfirmedFrontier(2));
        reject(request, result, b -> b.setCoverageBitmap(bigEndian(-1)).setConfirmedFrontier(64));
        reject(request, result, b -> b.setReleased(true));
        reject(request, result, b -> b.setState(TaskWindowState.TASK_WINDOW_STATE_COMPLETE));
    }

    @Test
    void reservationReceiptCannotSubstituteAnotherDeadlineOwnerOrWindow() {
        var request = reserve(0);
        var result = receipt(request).setSlotsReserved(1).setCreditsUsed(3).setReserved(reservation(0)).build();
        requireReceipt(request, result);
        reject(request, result, b -> b.setOperationId(text("different")));
        reject(request, result, b -> b.setIntentSha256(OTHER));
        reject(request, result, b -> b.setOriginalDeadline(DEADLINE.toBuilder().setNano(1000)));
        reject(request, result, b -> b.setAppliedRevision(6));
        reject(request, result, TaskWindowMutationReceipt.Builder::clearAppliedRevision);
        reject(request, result, TaskWindowMutationReceipt.Builder::clearWindowAttemptNumber);
        reject(request, result, TaskWindowMutationReceipt.Builder::clearOriginalDeadline);
        reject(request, result, TaskWindowMutationReceipt.Builder::clearOwner);
        reject(request, result, b -> b.setOwner(OWNER.toBuilder().setGeneration(5)));
        reject(request, result, b -> b.setExecutionId("another"));
        reject(request, result, b -> b.setWindowId(text("another")));
        reject(request, result, b -> b.setWindowAttemptNumber(2));
        reject(request, result, b -> b.setReleased(true));
        reject(request, result, TaskWindowMutationReceipt.Builder::clearReleased);
        reject(request, result, b -> b.setState(TaskWindowState.TASK_WINDOW_STATE_COMPLETE));
        reject(request, result, TaskWindowMutationReceipt.Builder::clearCoverageBitmap);
        reject(request, result, TaskWindowMutationReceipt.Builder::clearConfirmedFrontier);
        reject(request, result, TaskWindowMutationReceipt.Builder::clearOutcome);
        var missing = request.toBuilder().clearAction().build();
        assertThrows(IllegalArgumentException.class, () -> requireReceipt(missing, result));
    }
}
