package org.pangrova.metastore.client.task;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.client.TaskWindowCancellation;
import org.pangrova.metastore.client.TaskWindowCompletion;
import org.pangrova.protocol.meta.v1.TaskWindowMutationReceipt;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.meta.v1.TaskWindowObservation;
import org.pangrova.protocol.meta.v1.TaskWindowOwnerFence;
import org.pangrova.protocol.meta.v1.TaskWindowScopeFence;
import org.pangrova.protocol.meta.v1.TaskWindowSinkContract;
import org.pangrova.protocol.meta.v1.TaskWindowState;

/** Bounded window and receipt invariants after the execution owner verifies the read cut. */
@Internal
public final class TaskWindowChecks {
    public static final long MAX_CREDITS = 1_000_000L;

    private static final ByteString ZERO_ATTEMPT = ByteString.copyFrom(new byte[16]);
    private static final ByteString ZERO_DIGEST = ByteString.copyFrom(new byte[32]);

    private TaskWindowChecks() {}

    public static boolean validAttemptId(ByteString value) {
        return value.size() == ZERO_ATTEMPT.size() && !value.equals(ZERO_ATTEMPT);
    }

    public static boolean validDigest(ByteString value) {
        return value.size() == ZERO_DIGEST.size() && !value.equals(ZERO_DIGEST);
    }

    /** Derive the authority fence from the selected read route. */
    public static TaskWindowScopeFence scopeOf(TaskWindowMutationRequest original) {
        var route = original.getRoute();
        return TaskWindowScopeFence.newBuilder().setClusterIncarnation(route.getClusterIncarnation())
                .setGroupId(route.getGroupId()).setScopeId(route.getScopeId()).setOwnerEpoch(route.getOwnerEpoch())
                .setAuthorityEpoch(route.getAuthorityEpoch()).build();
    }

    /** Check the roster and immutable reference commitments on both reads and writes. */
    public static void requireRoster(ByteString plan, ByteString participants, ObjectRef roster) {
        require(validDigest(plan) && validDigest(participants)
                && !roster.revision().scopeSha256().equals("0".repeat(64))
                && !roster.contentSha256().equals("0".repeat(64)), "Invalid task roster commitments");
    }

    /** A changed attempt is distinct from an inconsistent or malformed window. */
    public static boolean matches(ExternalWriteReservation expected, TaskWindowMutationRequest original,
            TaskWindowObservation current, ObjectRef roster) {
        long bits = requireObservation(original, current, roster);
        return current.getOwnerFence().equals(original.getReplace().getOwnerFence())
                && expected.matches(current) && (bits & 1L << expected.slotIndex()) == 0
                && original.getReplace().getCreditCost() <= current.getReservedCredits();
    }

    /** Validate the scoped roster and return the original coverage bitmap. */
    public static long requireObservation(TaskWindowMutationRequest original, TaskWindowObservation current,
            ObjectRef roster) {
        require(current.getRoute().equals(original.getRoute())
                && current.getScopeFence().equals(scopeOf(original))
                && current.getExecutionId().equals(original.getExecutionId())
                && current.getWindowId().equals(original.getWindowId())
                && current.getWindowAttemptNumber() == original.getWindowAttemptNumber()
                && current.hasOwnerFence() && current.hasReleased()
                && validState(current.getState()), "Different selected execution window");
        int count = current.getExpectedSlots();
        requireQuota(current, count);
        requireRoster(current.getPlanRosterSha256(), current.getParticipantSetSha256(), roster);
        requireHolds(current, count);
        long bits = coverage(current.getCoverageBitmap(), current.hasConfirmedFrontier(),
                current.getConfirmedFrontier());
        require(count == 64 || bits >>> count == 0, "Out-of-range window coverage");
        return bits;
    }

    private static void requireQuota(TaskWindowObservation current, int count) {
        require(count > 0 && count <= current.getSlotCount() && current.getSlotCount() <= 64
                && current.hasSlotsReserved() && current.getSlotsReserved() == current.getSlotsCount()
                && current.getSlotsCount() <= count && current.hasCreditsUsed() && current.getCreditsUsed() >= 0
                && current.getReservedCredits() > 0 && current.getReservedCredits() <= MAX_CREDITS
                && current.getCreditsUsed() <= current.getReservedCredits(), "Invalid window quota");
    }

    private static void requireHolds(TaskWindowObservation current, int count) {
        long seen = 0;
        int visibleHolds = 0;
        for (var slot : current.getSlotsList()) {
            int index = slot.getSlotIndex();
            require(slot.hasSlotIndex() && index >= 0 && index < count && (seen & 1L << index) == 0,
                    "Duplicate or invalid window slot");
            seen |= 1L << index;
            require(slot.hasCreditReleased() && slot.hasAttemptNumber() && slot.getAttemptNumber() >= 1
                    && slot.getAttemptNumber() <= 4 && validAttemptId(slot.getAttemptId()),
                    "Missing or invalid current task attempt");
            if (!slot.getCreditReleased()) visibleHolds++;
        }
        // Only the latest attempt is visible for each slot. Earlier attempts
        // may still hold credits and an individual attempt can cost more than one.
        require(current.getCreditsUsed() >= visibleHolds, "Window credits below the visible holds");
    }

    private static boolean validState(TaskWindowState state) {
        return switch (state) {
            case TASK_WINDOW_STATE_OPEN, TASK_WINDOW_STATE_COMPLETE, TASK_WINDOW_STATE_CANCELLED -> true;
            case TASK_WINDOW_STATE_UNSPECIFIED, UNRECOGNIZED -> false;
        };
    }

    private static long coverage(ByteString raw, boolean present, int frontier) {
        require(raw.size() == Long.BYTES && present, "Incomplete task coverage");
        long bits = raw.asReadOnlyByteBuffer().getLong();
        require(frontier == Long.numberOfTrailingZeros(~bits), "Noncontiguous task frontier");
        return bits;
    }

    /** Binds a successful window mutation to the original validated intent. */
    public static void requireReceipt(TaskWindowMutationRequest original, TaskWindowMutationReceipt receipt) {
        requireOperation(original, receipt);
        requireWindow(original, receipt);
        long bits = coverage(receipt.getCoverageBitmap(), receipt.hasConfirmedFrontier(),
                receipt.getConfirmedFrontier());
        if (!original.hasComplete() && !original.hasCancel() && !original.hasCloseEmpty()) {
            require(receipt.getState() == TaskWindowState.TASK_WINDOW_STATE_OPEN
                    && !receipt.getReleased() && bits != -1L, "Expected an unreleased open window");
        }
        switch (original.getActionCase()) {
            case OPEN -> requireOpened(original, receipt, bits);
            case RESERVE -> requireReserved(original, receipt, bits);
            case DISPATCH -> requireDispatched(original, receipt, bits);
            case COMPLETE -> TaskWindowCompletion.requireReceipt(original, receipt, bits);
            case CANCEL -> TaskWindowCancellation.requireReceipt(original, receipt, bits);
            case REPLACE -> requireReplaced(original, receipt);
            case CLOSE_EMPTY -> requireClosedEmpty(original, receipt, bits);
            default -> throw new IllegalArgumentException("Unsupported task window receipt");
        }
    }

    /** Reject a different execution or process before accepting its fencing token. */
    public static void requireOwner(TaskWindowMutationRequest original, TaskWindowOwnerFence fence) {
        var identity = original.getOwner().getIdentity();
        require(fence.getExecutionId().equals(original.getExecutionId())
                && fence.getOwnerId().equals(identity.getCoordinatorId())
                && fence.getOwnerIncarnation().equals(identity.getIncarnation())
                && fence.getFencingToken() > 0, "Foreign task window owner");
    }

    private static void requireOperation(TaskWindowMutationRequest original, TaskWindowMutationReceipt receipt) {
        require(!receipt.getOperationId().isEmpty() && receipt.getOperationId().equals(original.getOperationId())
                && validDigest(receipt.getIntentSha256())
                && receipt.getIntentSha256().equals(original.getIntentSha256())
                && receipt.hasOriginalDeadline() && receipt.getOriginalDeadline().equals(original.getAbsoluteDeadline())
                && receipt.hasAppliedRevision() && receipt.getAppliedRevision() != 0
                && Long.compareUnsigned(receipt.getAppliedRevision(), original.getRoute().getDirectoryRevision()) >= 0,
                "Foreign task operation receipt");
    }

    private static void requireWindow(TaskWindowMutationRequest original, TaskWindowMutationReceipt receipt) {
        require(receipt.hasOwner() && receipt.getOwner().equals(original.getOwner())
                && receipt.getExecutionId().equals(original.getExecutionId())
                && receipt.getWindowId().equals(original.getWindowId())
                && receipt.getWindowAttemptNumber() != 0
                && receipt.getWindowAttemptNumber() == original.getWindowAttemptNumber()
                && validState(receipt.getState()) && receipt.hasReleased()
                && receipt.hasSlotsReserved() && receipt.getSlotsReserved() >= 0 && receipt.getSlotsReserved() <= 64
                && receipt.hasCreditsUsed() && receipt.getCreditsUsed() >= 0 && receipt.getCreditsUsed() <= MAX_CREDITS,
                "Foreign task window receipt");
    }

    private static void requireClosedEmpty(TaskWindowMutationRequest original, TaskWindowMutationReceipt receipt,
            long bits) {
        var expected = original.getCloseEmpty();
        var outcome = receipt.getClosedEmpty();
        requireOwner(original, expected.getOwnerFence());
        require(receipt.hasClosedEmpty() && outcome.getOwnerFence().equals(expected.getOwnerFence())
                && outcome.hasOpenedRevision() && outcome.getOpenedRevision() != 0
                && outcome.getOpenedRevision() == expected.getOpenedRevision()
                && Long.compareUnsigned(receipt.getAppliedRevision(), outcome.getOpenedRevision()) > 0
                && receipt.getState() == TaskWindowState.TASK_WINDOW_STATE_CANCELLED && receipt.getReleased()
                && bits == 0 && receipt.getSlotsReserved() == 0 && receipt.getCreditsUsed() == 0,
                "Inconsistent empty window withdrawal");
    }

    private static void requireOpened(TaskWindowMutationRequest original, TaskWindowMutationReceipt receipt,
            long bits) {
        var expected = original.getOpen();
        var outcome = receipt.getOpened();
        requireOwner(original, outcome.getOwnerFence());
        require(receipt.hasOpened() && bits == 0 && receipt.getSlotsReserved() == 0 && receipt.getCreditsUsed() == 0
                && outcome.getOwnerFence().equals(expected.getOwnerFence())
                && outcome.getScopeFence().equals(expected.getScopeFence())
                && outcome.getScopeFence().equals(scopeOf(original))
                && outcome.getReservedCredits() == expected.getReservedCredits()
                && outcome.getReservedCredits() > 0 && outcome.getReservedCredits() <= MAX_CREDITS,
                "Inconsistent Open identity or quota");
        requireOpenRoster(original, receipt);
    }

    private static void requireReserved(TaskWindowMutationRequest original, TaskWindowMutationReceipt receipt,
            long bits) {
        var expected = original.getReserve();
        var outcome = receipt.getReserved();
        requireOwner(original, outcome.getOwnerFence());
        require(receipt.hasReserved() && receipt.getSlotsReserved() > 0
                && outcome.getOwnerFence().equals(expected.getOwnerFence())
                && outcome.hasSlotIndex() && outcome.getSlotIndex() == expected.getSlotIndex()
                && expected.hasSlotIndex() && outcome.getSlotIndex() >= 0 && outcome.getSlotIndex() < 64
                && validAttemptId(outcome.getAttemptId()) && validDigest(outcome.getRosterEntrySha256()),
                "Inconsistent Reserve identity or quota");
        requireReservedAttempt(original, receipt);
        requirePendingCoverage(receipt, outcome.getSlotIndex(), bits);
        if (receipt.getSlotsReserved() == 1) {
            require(receipt.getCreditsUsed() == outcome.getCreditCost(), "Invalid first reservation");
        }
    }

    private static void requireReservedAttempt(TaskWindowMutationRequest original, TaskWindowMutationReceipt receipt) {
        var expected = original.getReserve();
        var outcome = receipt.getReserved();
        require(outcome.getTaskId().equals(expected.getTaskId())
                && outcome.getSink() == expected.getSink()
                && (outcome.getSink() == TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_EXTERNAL_WRITES
                    || outcome.getSink() == TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_PURE_IDEMPOTENT)
                && outcome.getAttemptNumber() == 1 && outcome.getAttemptId().equals(expected.getAttemptId())
                && outcome.getRosterEntrySha256().equals(expected.getRosterEntrySha256())
                && outcome.getCreditCost() == expected.getCreditCost() && outcome.getCreditCost() > 0
                && receipt.getCreditsUsed() >= outcome.getCreditCost(), "Foreign task reservation receipt");
    }

    private static void requireOpenRoster(TaskWindowMutationRequest original, TaskWindowMutationReceipt receipt) {
        var expected = original.getOpen();
        var outcome = receipt.getOpened();
        require(outcome.getSlotCount() == expected.getSlotCount() && outcome.getSlotCount() <= 64
                && outcome.getExpectedSlots() == expected.getExpectedSlots()
                && outcome.getExpectedSlots() > 0 && outcome.getExpectedSlots() <= outcome.getSlotCount()
                && validDigest(outcome.getPlanRosterSha256()) && validDigest(outcome.getParticipantSetSha256())
                && !outcome.getCanonicalRosterManifestRef().isEmpty()
                && outcome.getPlanRosterSha256().equals(expected.getPlanRosterSha256())
                && outcome.getParticipantSetSha256().equals(expected.getParticipantSetSha256())
                && outcome.getCanonicalRosterManifestRef().equals(expected.getCanonicalRosterManifestRef())
                && outcome.hasExpiresAt() && outcome.getExpiresAt().equals(expected.getExpiresAt()),
                "Foreign task window open receipt");
    }

    private static void requireDispatched(TaskWindowMutationRequest original, TaskWindowMutationReceipt receipt,
            long bits) {
        var expected = original.getDispatch();
        var outcome = receipt.getDispatched();
        requireOwner(original, outcome.getOwnerFence());
        // A superseded attempt can still hold credit, even in a single-slot window.
        require(receipt.hasDispatched() && receipt.getSlotsReserved() > 0 && receipt.getCreditsUsed() > 0
                && outcome.getOwnerFence().equals(expected.getOwnerFence())
                && expected.hasSlotIndex() && outcome.hasSlotIndex()
                && outcome.getSlotIndex() == expected.getSlotIndex()
                && outcome.getSlotIndex() >= 0 && outcome.getSlotIndex() < 64
                && outcome.getAttemptNumber() >= 1 && outcome.getAttemptNumber() <= 4
                && outcome.getAttemptNumber() == expected.getAttemptNumber()
                && validAttemptId(outcome.getAttemptId()) && outcome.getAttemptId().equals(expected.getAttemptId()),
                "Inconsistent Dispatch identity or quota");
        requireDispatchCommitment(original, receipt);
        requirePendingCoverage(receipt, outcome.getSlotIndex(), bits);
    }

    private static void requireDispatchCommitment(TaskWindowMutationRequest original,
            TaskWindowMutationReceipt receipt) {
        var expected = original.getDispatch();
        var outcome = receipt.getDispatched();
        require(validDigest(outcome.getWorkerIncarnationSha256())
                && outcome.getWorkerIncarnationSha256().equals(expected.getWorkerIncarnationSha256())
                && outcome.getTaskId().equals(expected.getTaskId())
                && validDigest(outcome.getPlanRosterSha256())
                && outcome.getPlanRosterSha256().equals(expected.getPlanRosterSha256())
                && validDigest(outcome.getRequestChecksum())
                && outcome.getRequestChecksum().equals(expected.getRequestChecksum()), "Foreign task dispatch receipt");
    }

    private static void requirePendingCoverage(TaskWindowMutationReceipt receipt, int slot, long bits) {
        // Only another completed slot can cover a pending task, and its own bit must be present.
        require(bits == 0 || (receipt.getSlotsReserved() > 1 && bits != (1L << slot)),
                "Pending task cannot supply its own completion");
    }

    private static void requireReplaced(TaskWindowMutationRequest original, TaskWindowMutationReceipt receipt) {
        var expected = original.getReplace();
        var outcome = receipt.getReplaced();
        requireOwner(original, outcome.getOwnerFence());
        // Another slot can finish a range including this slot between
        // selection and apply. The receipt proves replacement, never dispatch.
        require(receipt.hasReplaced() && receipt.getSlotsReserved() > 0
                && receipt.getCreditsUsed() >= expected.getCreditCost()
                && outcome.getOwnerFence().equals(expected.getOwnerFence())
                && outcome.hasSlotIndex() && outcome.getSlotIndex() == expected.getSlotIndex()
                && outcome.getSupersededAttemptNumber() == expected.getSupersededAttemptNumber()
                && outcome.getSupersededAttemptId().equals(expected.getSupersededAttemptId())
                && outcome.getNewAttemptNumber() == expected.getNewAttemptNumber()
                && outcome.getNewAttemptId().equals(expected.getNewAttemptId())
                && outcome.getCreditCost() == expected.getCreditCost(), "Foreign task replacement receipt");
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new IllegalArgumentException(message);
    }
}
