package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.TaskWindowCompleteAction;
import org.pangrova.protocol.meta.v1.TaskWindowCompletedOutcome;
import org.pangrova.protocol.meta.v1.TaskWindowInterval;
import org.pangrova.protocol.meta.v1.TaskWindowMutationReceipt;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.meta.v1.TaskWindowOwnerFence;
import org.pangrova.protocol.meta.v1.TaskWindowState;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HexFormat;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.pangrova.protocol.meta.v1.TaskWindowDrainState.TASK_WINDOW_DRAIN_STATE_ACTIVE;
import static org.pangrova.protocol.meta.v1.TaskWindowDrainState.TASK_WINDOW_DRAIN_STATE_DRAINED;
import static org.pangrova.protocol.meta.v1.TaskWindowDrainState.TASK_WINDOW_DRAIN_STATE_DRAINING;
import static org.pangrova.protocol.meta.v1.TaskWindowOutcome.TASK_WINDOW_OUTCOME_CANCELLED;
import static org.pangrova.protocol.meta.v1.TaskWindowOutcome.TASK_WINDOW_OUTCOME_FAILED;
import static org.pangrova.protocol.meta.v1.TaskWindowOutcome.TASK_WINDOW_OUTCOME_FINISHED;
import static org.pangrova.protocol.meta.v1.TaskWindowOutcome.TASK_WINDOW_OUTCOME_UNKNOWN;
import static org.pangrova.protocol.meta.v1.TaskWindowState.TASK_WINDOW_STATE_COMPLETE;
import static org.pangrova.protocol.meta.v1.TaskWindowState.TASK_WINDOW_STATE_OPEN;

final class TaskWindowCompletionTest {
    private static final String TASK = "task-🧭";
    private static final ByteString ZERO = ByteString.copyFrom(new byte[32]);
    private static final ByteString OTHER = ByteString.copyFromUtf8("e".repeat(32));
    private static final TaskWindowOwnerFence FENCE = TaskWindowOwnerFence.newBuilder().setExecutionId("query")
            .setOwnerId("coord").setOwnerIncarnation("inc").setFencingToken(8).build();

    @Test
    void reportCommitsBitmapWhileIntentPreservesAdjacentInputIntervals() throws IOException {
        var action = finished();
        // Independent big-endian vectors for report.rs and action/codec.rs, including UTF-8 frame length.
        requireVector(action, "01bd98e66fc8649d2c83daa1d90b06f079e049e129e7414ff4447be5ce76c7fe");
        var merged = action.toBuilder().clearCoverage().addCoverage(range(0, 1)).build();
        TaskWindowCompletion.requireReport(request(merged), TASK);
        assertNotEquals(append(action), append(merged));
        var receipt = receipt(merged, 3, TASK_WINDOW_STATE_COMPLETE, 1, 0, true);
        check(action, receipt);
        reject(action, receipt(action, 3, TASK_WINDOW_STATE_COMPLETE, 1, 0, true));
        reject(action, receipt.toBuilder().setCompleted(receipt.getCompleted().toBuilder().clearCoverage()
                .addCoverage(range(0, 0))).build());
    }

    @Test
    void originalTaskWindowAttemptAndOutputCannotBeSubstituted() throws IOException {
        var action = finished();
        var draft = request(action);
        for (String invalid : new String[]{null, "", " ", "task", "task\0", "a".repeat(257), "task-\ud800"}) {
            assertThrows(IllegalArgumentException.class, () -> TaskWindowCompletion.requireReport(draft, invalid));
        }
        for (var changed : List.of(draft.toBuilder().setExecutionId("elsewhere").build(),
                draft.toBuilder().setWindowId(OTHER).build(), draft.toBuilder().setWindowAttemptNumber(2).build(),
                draft.toBuilder().clearComplete().build())) {
            assertThrows(IllegalArgumentException.class, () -> TaskWindowCompletion.requireReport(changed, TASK));
        }
        for (var changed : List.of(action.toBuilder().setAttemptId(OTHER.substring(0, 16)).build(),
                action.toBuilder().setSlotIndex(1).build(), action.toBuilder().setRequestChecksum(OTHER).build(),
                action.toBuilder().setAttemptNumber(3).setWinningAttemptNumber(3).build(),
                action.toBuilder().setDrainState(TASK_WINDOW_DRAIN_STATE_DRAINING).build(),
                action.toBuilder().addCoverage(range(3, 3)).build(), action.toBuilder().setReportSha256(OTHER).build(),
                action.toBuilder().setCanonicalOutputManifestRef(changeDigest(action, OTHER)).build())) {
            assertThrows(IllegalArgumentException.class, () -> TaskWindowCompletion.requireReport(request(changed), TASK));
        }
    }

    @Test
    void slot63AndAll64BitsRetainExactCoverageAndCredits() throws IOException {
        var all = finished().toBuilder().setSlotIndex(63).setAttemptNumber(1).setWinningAttemptNumber(1)
                .clearCoverage().addCoverage(range(0, 63)).setReportSha256(hex(
                        "6a053b83e664e8155db822eb28b1e0f5d8e4e89078413dc13506086273d7b847")).build();
        requireVector(all, "88927c8ae1949ac982184fa25fdf88f05149bb310b1f616199fbee1324d8df16");
        check(all, receipt(all, -1L, TASK_WINDOW_STATE_COMPLETE, 1, 0, true));
        reject(all, receipt(all, -1L, TASK_WINDOW_STATE_OPEN, 1, 0, false));
        reject(all, receipt(all, -1L, TASK_WINDOW_STATE_COMPLETE, 1, 1, false));
        reject(all, receipt(all, Long.MAX_VALUE, TASK_WINDOW_STATE_COMPLETE, 1, 0, true));
        var sparse = all.toBuilder().setSlotIndex(0).clearCoverage().addCoverage(range(0, 0))
                .addCoverage(range(2, 2)).addCoverage(range(63, 63)).setDrainState(TASK_WINDOW_DRAIN_STATE_DRAINING)
                .setReportSha256(hex("18b5a6a5fdb27fa46f7c9ef90ac5553695b260c672d57a68f45e00f71ed6abc1")).build();
        requireVector(sparse, "1c2768ce764cfcf796b44bff8e494fb563317126f5c1a5b20962475e5e7e778d");
        long bits = Long.MIN_VALUE | 5L;
        check(sparse, receipt(sparse, bits, TASK_WINDOW_STATE_OPEN, 1, 1, false));
        check(sparse, receipt(sparse, -1L, TASK_WINDOW_STATE_COMPLETE, 2, 1, false));
        reject(sparse, receipt(sparse, bits, TASK_WINDOW_STATE_COMPLETE, 1, 1, false));
        reject(sparse, receipt(sparse, bits, TASK_WINDOW_STATE_OPEN, 1, 0, false));
        reject(sparse, receipt(sparse, -1L, TASK_WINDOW_STATE_COMPLETE, 2, 0, true));
    }

    @Test
    void unknownKeepsCreditEvenIfTheOriginalReportSaysDrained() throws IOException {
        var unknown = attempt().setOutcome(TASK_WINDOW_OUTCOME_UNKNOWN)
                .setReportSha256(hex("38766f62f52efe997b944b69d663f267560ddc5d441c8beee30bcdac7cdb88e4")).build();
        requireVector(unknown, "f8e31ae271a59f2d5d5728b63c1cb5796f75ce7c61514b2e180775366e3faf74");
        check(unknown, receipt(unknown, 0, TASK_WINDOW_STATE_OPEN, 1, 1, false));
        check(unknown, receipt(unknown, 3, TASK_WINDOW_STATE_OPEN, 2, 1, false));
        reject(unknown, receipt(unknown, 0, TASK_WINDOW_STATE_OPEN, 1, 0, false));
        reject(unknown, receipt(unknown, 0, TASK_WINDOW_STATE_OPEN, 1, 1, true));
        reject(unknown, receipt(unknown, 1, TASK_WINDOW_STATE_OPEN, 2, 1, false));
        reject(unknown, receipt(unknown, 3, TASK_WINDOW_STATE_COMPLETE, 2, 1, false));
        reject(unknown, receipt(unknown, 0, TaskWindowState.TASK_WINDOW_STATE_CANCELLED, 1, 0, true));
        rejectAction(unknown.toBuilder().setWinningAttemptNumber(0).build());
        rejectAction(unknown.toBuilder().setCanonicalOutputManifestRef(LiveTaskWindowRecovery.manifest()).build());
        rejectAction(unknown.toBuilder().addCoverage(range(0, 0)).build());
    }

    @Test
    void failedMayKeepAnOutputAndCancelledDoesNotCloseTheWindow() throws IOException {
        var failed = attempt().setOutcome(TASK_WINDOW_OUTCOME_FAILED)
                .setCanonicalOutputManifestRef(LiveTaskWindowRecovery.manifest())
                .setReportSha256(hex("4d51c8e56f1a98ae3f4c571021fa66c1dbdc40fffaf32c0f79cd9be75c4d78a5")).build();
        requireVector(failed, "0de21ad6c41b01b23493c6c1b144ef6d4729b90a6e6e2600658b06442172df9c");
        check(failed, receipt(failed, 0, TASK_WINDOW_STATE_OPEN, 1, 0, false));
        reject(failed, receipt(failed, 0, TASK_WINDOW_STATE_OPEN, 1, 0, true));
        rejectAction(failed.toBuilder().setWinningAttemptNumber(2).build());
        rejectAction(failed.toBuilder().addCoverage(range(0, 0)).build());
        var cancelled = attempt().setOutcome(TASK_WINDOW_OUTCOME_CANCELLED).setAttemptNumber(1)
                .setDrainState(TASK_WINDOW_DRAIN_STATE_ACTIVE)
                .setReportSha256(hex("b96e44e249e106a99e52434c52bdc290f2b5f229ba8ab17389a78151ccc3be1a")).build();
        requireVector(cancelled, "7faca2cd92885d715a3833fafe66e233c1dddcf68b264ff705ac7e7c016cb2d5");
        check(cancelled, receipt(cancelled, 0, TASK_WINDOW_STATE_OPEN, 1, 1, false));
        reject(cancelled, receipt(cancelled, 0, TaskWindowState.TASK_WINDOW_STATE_CANCELLED, 1, 1, false));
        rejectAction(cancelled.toBuilder().setCanonicalOutputManifestRef(LiveTaskWindowRecovery.manifest()).build());
    }

    @Test
    void malformedIdentityDrainWinnerAndIntervalsFailBeforeEncoding() throws IOException {
        var action = finished();
        for (var invalid : List.of(action.toBuilder().clearOwnerFence(), action.toBuilder().clearSlotIndex(),
                action.toBuilder().setSlotIndex(-1), action.toBuilder().setSlotIndex(64),
                action.toBuilder().clearAttemptNumber(), action.toBuilder().setAttemptNumber(5),
                action.toBuilder().setAttemptId(ZERO.substring(0, 16)), action.toBuilder().setAttemptId(OTHER),
                action.toBuilder().setRequestChecksum(ZERO), action.toBuilder().clearRequestChecksum(),
                action.toBuilder().setReportSha256(ZERO), action.toBuilder().clearReportSha256(),
                action.toBuilder().clearOutcome(), action.toBuilder().setOutcomeValue(99),
                action.toBuilder().clearDrainState(), action.toBuilder().setDrainStateValue(99),
                action.toBuilder().clearWinningAttemptNumber(), action.toBuilder().setWinningAttemptNumber(1),
                action.toBuilder().clearCanonicalOutputManifestRef(), action.toBuilder().clearCoverage(),
                action.toBuilder().clearCoverage().addCoverage(range(1, 1)),
                action.toBuilder().addCoverage(range(1, 2)), action.toBuilder().addCoverage(range(0, 0)),
                action.toBuilder().addCoverage(range(3, 2)), action.toBuilder().addCoverage(range(63, 64)),
                action.toBuilder().clearCoverage().addCoverage(range(0, 0).toBuilder().clearStart()),
                action.toBuilder().clearCoverage().addCoverage(range(0, 0).toBuilder().clearEnd()),
                action.toBuilder().clearCoverage().addCoverage(range(-1, 0)))) {
            rejectAction(invalid.build());
        }
    }

    @Test
    void outputMustBeCanonicalBoundedAndCommitBothDigests() throws IOException {
        var action = finished();
        var ref = action.getCanonicalOutputManifestRef();
        var excessive = ref.substring(0, ref.size() - 40)
                .concat(ByteString.copyFrom(ByteBuffer.allocate(8).putLong(16L * 1024 * 1024 + 1).array()))
                .concat(ref.substring(ref.size() - 32));
        for (var invalid : List.of(ref.substring(0, ref.size() - 1), ref.concat(OTHER), changeDigest(action, ZERO),
                ref.substring(0, 1).concat(ZERO).concat(ref.substring(33)), excessive,
                ByteString.copyFrom(new byte[4097]))) {
            rejectAction(action.toBuilder().setCanonicalOutputManifestRef(invalid).build());
        }
    }

    @Test
    void receiptMustProveEveryOriginalFieldAndAConsistentRelease() throws IOException {
        var action = finished().toBuilder().clearCoverage().addCoverage(range(0, 1)).build();
        var receipt = receipt(action, 3, TASK_WINDOW_STATE_COMPLETE, 1, 0, true);
        var result = receipt.getCompleted();
        for (var change : List.of(result.toBuilder().clearSlotIndex(), result.toBuilder().setSlotIndex(1),
                result.toBuilder().setOwnerFence(FENCE.toBuilder().setFencingToken(9)),
                result.toBuilder().setAttemptNumber(1), result.toBuilder().setAttemptId(OTHER.substring(0, 16)),
                result.toBuilder().setRequestChecksum(OTHER), result.toBuilder().setOutcome(TASK_WINDOW_OUTCOME_FAILED),
                result.toBuilder().setDrainState(TASK_WINDOW_DRAIN_STATE_DRAINING),
                result.toBuilder().clearWinningAttemptNumber(), result.toBuilder().setWinningAttemptNumber(1),
                result.toBuilder().setCanonicalOutputManifestRef(changeDigest(action, OTHER)),
                result.toBuilder().setReportSha256(OTHER))) {
            reject(action, receipt.toBuilder().setCompleted(change).build());
        }
        reject(action, receipt.toBuilder().clearCompleted().build());
        reject(action, receipt.toBuilder().setReleased(false).build());
        reject(action, receipt.toBuilder().setSlotsReserved(0).build());
        reject(action, receipt.toBuilder().setSlotsReserved(3).build());
        reject(action, receipt.toBuilder().setCreditsUsed(1).build());
        reject(action, receipt(action, 3, TASK_WINDOW_STATE_COMPLETE, 1, 1_000_000, false));
        reject(action, receipt(action, 7, TASK_WINDOW_STATE_COMPLETE, 1, 0, true));
        check(action, receipt(action, 7, TASK_WINDOW_STATE_COMPLETE, 2, 0, true));
        check(action, receipt(action, 3, TASK_WINDOW_STATE_COMPLETE, 1, 1, false));
    }

    private static TaskWindowCompleteAction.Builder attempt() {
        return TaskWindowCompleteAction.newBuilder().setOwnerFence(FENCE).setSlotIndex(0).setAttemptNumber(2)
                .setAttemptId(ByteString.copyFromUtf8("b".repeat(16)))
                .setRequestChecksum(ByteString.copyFromUtf8("C".repeat(32)))
                .setDrainState(TASK_WINDOW_DRAIN_STATE_DRAINED);
    }

    private static TaskWindowCompleteAction finished() throws IOException {
        return attempt().setOutcome(TASK_WINDOW_OUTCOME_FINISHED).setWinningAttemptNumber(2)
                .addCoverage(range(0, 0)).addCoverage(range(1, 1))
                .setCanonicalOutputManifestRef(LiveTaskWindowRecovery.manifest())
                .setReportSha256(hex("1495795e187f0da8396dd14ea69718015a6c6e128adee3c8f7f829fa1a467012")).build();
    }

    private static TaskWindowMutationRequest request(TaskWindowCompleteAction action) {
        return TaskWindowMutationRequest.newBuilder().setExecutionId("query")
                .setOwner(CoordinatorProcessFence.newBuilder().setIdentity(CoordinatorProcessIdentity.newBuilder()
                        .setCoordinatorId("coord").setIncarnation("inc")).setGeneration(4).setToken(7))
                .setWindowId(ByteString.copyFromUtf8("window")).setWindowAttemptNumber(1).setComplete(action).build();
    }

    private static TaskWindowMutationReceipt receipt(TaskWindowCompleteAction action, long bits, TaskWindowState state,
            int slots, long credits, boolean released) {
        var result = TaskWindowCompletedOutcome.newBuilder().setOwnerFence(FENCE).setSlotIndex(action.getSlotIndex())
                .setAttemptNumber(action.getAttemptNumber()).setAttemptId(action.getAttemptId())
                .setRequestChecksum(action.getRequestChecksum()).setOutcome(action.getOutcome())
                .setDrainState(action.getDrainState()).addAllCoverage(action.getCoverageList())
                .setCanonicalOutputManifestRef(action.getCanonicalOutputManifestRef())
                .setReportSha256(action.getReportSha256());
        if (action.hasWinningAttemptNumber()) result.setWinningAttemptNumber(action.getWinningAttemptNumber());
        return TaskWindowMutationReceipt.newBuilder().setCompleted(result).setState(state)
                .setCoverageBitmap(ByteString.copyFrom(ByteBuffer.allocate(8).putLong(bits).array()))
                .setConfirmedFrontier(Long.numberOfTrailingZeros(~bits)).setSlotsReserved(slots)
                .setCreditsUsed(credits).setReleased(released).build();
    }

    private static TaskWindowInterval range(int start, int end) {
        return TaskWindowInterval.newBuilder().setStart(start).setEnd(end).build();
    }

    private static ByteString changeDigest(TaskWindowCompleteAction action, ByteString digest) {
        var ref = action.getCanonicalOutputManifestRef();
        return ref.substring(0, ref.size() - 32).concat(digest);
    }

    private static ByteString hex(String text) {
        return ByteString.copyFrom(HexFormat.of().parseHex(text));
    }

    private static ByteString append(TaskWindowCompleteAction action) throws IOException {
        var buffer = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(buffer)) {
            TaskWindowCompletion.append(out, action);
        }
        return ByteString.copyFrom(buffer.toByteArray());
    }

    private static void requireVector(TaskWindowCompleteAction action, String digest) throws IOException {
        TaskWindowCompletion.requireReport(request(action), TASK);
        assertEquals(hex(digest), WorkerRegistryIntentCodec.sha256(append(action)));
    }

    private static void rejectAction(TaskWindowCompleteAction invalid) {
        assertThrows(IllegalArgumentException.class, () -> append(invalid));
    }

    private static void check(TaskWindowCompleteAction action, TaskWindowMutationReceipt receipt) {
        TaskWindowCompletion.requireReceipt(request(action), receipt, receipt.getCoverageBitmap()
                .asReadOnlyByteBuffer().getLong());
    }

    private static void reject(TaskWindowCompleteAction action, TaskWindowMutationReceipt receipt) {
        assertThrows(IllegalArgumentException.class, () -> check(action, receipt));
    }
}
