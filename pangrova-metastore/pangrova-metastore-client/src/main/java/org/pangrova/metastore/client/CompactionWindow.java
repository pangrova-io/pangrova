package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.metastore.client.task.TaskWindowChecks;
import org.pangrova.protocol.meta.v1.TaskWindowAttemptState;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.meta.v1.TaskWindowObservation;
import org.pangrova.protocol.meta.v1.TaskWindowOwnerFence;
import org.pangrova.protocol.meta.v1.TaskWindowState;
import org.pangrova.protocol.meta.v1.TaskWindowWorker;
import org.pangrova.protocol.meta.v1.TaskWindowSinkContract;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.HexFormat;
import java.util.UUID;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;

/** One external-write group of an admitted run. The table holder is the original run UUID. */
@Internal
public record CompactionWindow(UUID tableId, UUID runId, long epoch, long pageOrdinal, long groupOrdinal) {
    private static final ByteString PREFIX = ByteString.copyFromUtf8("table-compaction/v1\0");
    private static final int PAYLOAD = 7 * Long.BYTES;
    private static final int MAX_ROSTER_BYTES = 65_536;
    private static final UUID NIL = new UUID(0, 0);

    public CompactionWindow {
        require(tableId != null && runId != null && !NIL.equals(tableId) && !NIL.equals(runId)
                && epoch > 0 && pageOrdinal >= 0 && groupOrdinal >= pageOrdinal, "Invalid compaction group");
    }

    /** Encodes the immutable on-wire identity shared with the MetaServer state machine. */
    public ByteString id() {
        return PREFIX.concat(ByteString.copyFrom(ByteBuffer.allocate(PAYLOAD)
                .putLong(tableId.getMostSignificantBits()).putLong(tableId.getLeastSignificantBits())
                .putLong(runId.getMostSignificantBits()).putLong(runId.getLeastSignificantBits())
                .putLong(epoch).putLong(pageOrdinal).putLong(groupOrdinal).flip()));
    }

    /** One exact dispatched command. A staged result or a released credit cannot be reopened. */
    public record Dispatch(long revision, TaskWindowOwnerFence owner, TaskWindowWorker worker,
            ByteString workerSha256, ByteString attemptId, ByteString checksum, ExactObjectRevision roster,
            String rosterSha256, Instant expiry) {}

    static Dispatch select(TaskWindowMutationRequest selected, TaskWindowObservation value, String task,
            Instant observed) throws IOException {
        var ref = ImmutableRootRefCodec.decodeObject(value.getCanonicalRosterManifestRef().toByteArray(),
                MAX_ROSTER_BYTES);
        long bits = TaskWindowChecks.requireObservation(selected, value, ref);
        TaskWindowChecks.requireOwner(selected, value.getOwnerFence());
        var expiry = MetaWireCodec.decodeInstant(value.getExpiresAt());
        ExecutionOwnerIntentCodec.requireMicros(expiry);
        require(value.hasOpenedRevision() && value.getOpenedRevision() > 0
                && Long.compareUnsigned(value.getOpenedRevision(), value.getApplied().getIndex()) < 0
                && value.getSlotCount() == 1 && value.getReservedCredits() == 1
                && HexFormat.of().formatHex(value.getPlanRosterSha256().toByteArray()).equals(ref.contentSha256()),
                "Invalid original compaction roster");
        if (!observed.isBefore(expiry) || value.getReleased() || bits != 0
                || value.getState() != TaskWindowState.TASK_WINDOW_STATE_OPEN || value.getSlotsCount() != 1) {
            throw new IllegalStateException("No live compaction dispatch");
        }
        var slot = value.getSlots(0);
        if (slot.getState() != TaskWindowAttemptState.TASK_WINDOW_ATTEMPT_STATE_DISPATCHED
                || !task.equals(slot.getTaskId()) || slot.getCreditReleased()) {
            throw new IllegalStateException("Original compaction attempt is not dispatched");
        }
        requireDispatch(value);
        return new Dispatch(value.getOpenedRevision(), value.getOwnerFence(), slot.getWorker(),
                slot.getWorkerIncarnationSha256(), slot.getAttemptId(), slot.getRequestChecksum(),
                ref.revision(), ref.contentSha256(), expiry);
    }

    private static void requireDispatch(TaskWindowObservation value) {
        var slot = value.getSlots(0);
        require(slot.getAttemptNumber() == 1 && slot.hasWorker()
                && slot.getSink() == TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_EXTERNAL_WRITES
                && slot.getWorkerIncarnationSha256().equals(value.getParticipantSetSha256())
                && slot.getPlanRosterSha256().equals(value.getPlanRosterSha256())
                && TaskWindowChecks.validDigest(slot.getRequestChecksum()), "Inconsistent compaction dispatch");
        TaskWindowIntentCodec.requireEndpoint(slot.getWorker());
    }

    static void validate(TaskWindowMutationRequest request) {
        if (!request.getWindowId().startsWith(PREFIX)) return;
        var payload = request.getWindowId().substring(PREFIX.size()).asReadOnlyByteBuffer();
        require(payload.remaining() == PAYLOAD, "Malformed compaction group");
        var key = new CompactionWindow(new UUID(payload.getLong(), payload.getLong()),
                new UUID(payload.getLong(), payload.getLong()),
                payload.getLong(), payload.getLong(), payload.getLong());
        require(request.getExecutionId().equals(key.runId().toString()) && request.getWindowAttemptNumber() == 1,
                "Mismatched compaction run or attempt");
        boolean valid = switch (request.getActionCase()) {
            case OPEN -> request.getOpen().getSlotCount() == 1 && request.getOpen().getExpectedSlots() == 1
                    && request.getOpen().getReservedCredits() == 1;
            case RESERVE -> request.getReserve().getSink()
                    == TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_EXTERNAL_WRITES;
            case DISPATCH -> request.getDispatch().hasWorker();
            case COMPLETE, CANCEL, CLOSE_EMPTY -> true;
            default -> false;
        };
        require(valid, "Expected one external-write group with its original Worker");
    }
}
