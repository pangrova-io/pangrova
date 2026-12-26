package org.pangrova.metastore.client.task;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.protocol.meta.v1.TaskWindowMutationReceipt;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.meta.v1.TaskWindowObservation;
import org.pangrova.protocol.meta.v1.TaskWindowScopeFence;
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

    static boolean validDigest(ByteString value) {
        return value.size() == ZERO_DIGEST.size() && !value.equals(ZERO_DIGEST);
    }

    /** A changed attempt is distinct from an inconsistent or malformed window. */
    public static boolean matches(ExternalWriteReservation expected, TaskWindowMutationRequest original,
            TaskWindowObservation current, ObjectRef roster) {
        var route = original.getRoute();
        var scope = TaskWindowScopeFence.newBuilder().setClusterIncarnation(route.getClusterIncarnation())
                .setGroupId(route.getGroupId()).setScopeId(route.getScopeId()).setOwnerEpoch(route.getOwnerEpoch())
                .setAuthorityEpoch(route.getAuthorityEpoch()).build();
        require(current.getRoute().equals(route) && current.getScopeFence().equals(scope)
                && current.getExecutionId().equals(original.getExecutionId())
                && current.getWindowId().equals(original.getWindowId())
                && current.getWindowAttemptNumber() == original.getWindowAttemptNumber()
                && current.hasOwnerFence() && current.hasReleased()
                && validState(current.getState()), "Different selected execution window");
        int count = current.getExpectedSlots();
        require(count > 0 && count <= current.getSlotCount() && current.getSlotCount() <= 64
                && current.hasSlotsReserved() && current.getSlotsReserved() == current.getSlotsCount()
                && current.getSlotsCount() <= count && current.hasCreditsUsed() && current.getCreditsUsed() >= 0
                && current.getReservedCredits() > 0 && current.getReservedCredits() <= MAX_CREDITS
                && current.getCreditsUsed() <= current.getReservedCredits(), "Invalid window quota");
        require(validDigest(current.getPlanRosterSha256()) && validDigest(current.getParticipantSetSha256())
                && !roster.revision().scopeSha256().equals("0".repeat(64))
                && !roster.contentSha256().equals("0".repeat(64)),
                "Invalid task roster commitments");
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
        long bits = coverage(current.getCoverageBitmap(), current.hasConfirmedFrontier(),
                current.getConfirmedFrontier());
        require(count == 64 || bits >>> count == 0, "Out-of-range window coverage");
        return current.getOwnerFence().equals(original.getReplace().getOwnerFence())
                && expected.matches(current) && (bits & 1L << expected.slotIndex()) == 0
                && original.getReplace().getCreditCost() <= current.getReservedCredits();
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

    /** Checks that a replacement receipt matches the original request and its task window. */
    public static void requireReceipt(TaskWindowMutationRequest original, TaskWindowMutationReceipt receipt) {
        var expected = original.getReplace();
        var outcome = receipt.getReplaced();
        require(original.hasReplace() && receipt.hasReplaced()
                && receipt.getOperationId().equals(original.getOperationId())
                && receipt.getIntentSha256().equals(original.getIntentSha256())
                && receipt.getOriginalDeadline().equals(original.getAbsoluteDeadline())
                && receipt.hasAppliedRevision() && Long.compareUnsigned(receipt.getAppliedRevision(),
                        original.getRoute().getDirectoryRevision()) >= 0
                && receipt.getOwner().equals(original.getOwner())
                && receipt.getExecutionId().equals(original.getExecutionId())
                && receipt.getWindowId().equals(original.getWindowId())
                && receipt.getWindowAttemptNumber() == original.getWindowAttemptNumber()
                && receipt.getState() == TaskWindowState.TASK_WINDOW_STATE_OPEN
                && receipt.hasReleased() && !receipt.getReleased()
                && receipt.getSlotsReserved() > 0 && receipt.getSlotsReserved() <= 64
                && receipt.getCreditsUsed() >= expected.getCreditCost() && receipt.getCreditsUsed() <= MAX_CREDITS
                && outcome.getOwnerFence().equals(expected.getOwnerFence())
                && outcome.hasSlotIndex() && outcome.getSlotIndex() == expected.getSlotIndex()
                && outcome.getSupersededAttemptNumber() == expected.getSupersededAttemptNumber()
                && outcome.getSupersededAttemptId().equals(expected.getSupersededAttemptId())
                && outcome.getNewAttemptNumber() == expected.getNewAttemptNumber()
                && outcome.getNewAttemptId().equals(expected.getNewAttemptId())
                && outcome.getCreditCost() == expected.getCreditCost(), "Foreign task replacement receipt");
        // Another slot can finish a range including this slot between
        // selection and apply. The receipt proves replacement, never dispatch.
        coverage(receipt.getCoverageBitmap(), receipt.hasConfirmedFrontier(), receipt.getConfirmedFrontier());
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new IllegalArgumentException(message);
    }
}
