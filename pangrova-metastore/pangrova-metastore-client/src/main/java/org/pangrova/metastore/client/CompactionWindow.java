package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.metastore.client.task.TaskWindowChecks;
import org.pangrova.protocol.meta.v1.TaskWindowAttemptState;
import org.pangrova.protocol.meta.v1.TaskWindowDrainState;
import org.pangrova.protocol.meta.v1.TaskWindowOutcome;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.TaskRequest;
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
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;
import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.sha256;

/** One external-write group of an admitted run. The table holder is the original run UUID. */
@Internal
public record CompactionWindow(UUID tableId, UUID runId, long epoch, long pageOrdinal, long groupOrdinal,
        Kind kind) {
    public enum Kind {
        GROUP("table-compaction/v1\0"),
        PLANNING("lance-planning/v1\0"),
        FINALIZATION("lance-finalization/v1\0");

        private final ByteString prefix;

        Kind(String prefix) {
            this.prefix = ByteString.copyFromUtf8(prefix);
        }
    }

    public CompactionWindow(UUID tableId, UUID runId, long epoch, long page, long group) {
        this(tableId, runId, epoch, page, group, Kind.GROUP);
    }

    public static CompactionWindow planning(UUID table, UUID run, long epoch) {
        return new CompactionWindow(table, run, epoch, 0, 0, Kind.PLANNING);
    }

    public static CompactionWindow finalization(UUID table, UUID run, long epoch, int role) {
        return new CompactionWindow(table, run, epoch, 0, role, Kind.FINALIZATION);
    }

    boolean matchesControl(String task) {
        return switch (kind) {
            case PLANNING -> task.equals("lance-recorded-planning-" + runId);
            case FINALIZATION -> task.matches("lance-finalization-" + runId + "-" + groupOrdinal + "-[a-f0-9]{32}");
            case GROUP -> false;
        };
    }

    private static final int PAYLOAD = 7 * Long.BYTES;
    static final int MAX_ROSTER_BYTES = Long.BYTES
            + org.pangrova.common.maintenance.constants.CompactionControlLimits.MAX_CANONICAL_STAGE_BYTES;
    private static final UUID NIL = new UUID(0, 0);

    public CompactionWindow {
        require(tableId != null && runId != null && !NIL.equals(tableId) && !NIL.equals(runId)
                && epoch > 0 && pageOrdinal >= 0 && groupOrdinal >= pageOrdinal
                && kind != null && (kind != Kind.PLANNING || pageOrdinal == 0 && groupOrdinal == 0)
                && (kind != Kind.FINALIZATION || pageOrdinal == 0 && (groupOrdinal == 1 || groupOrdinal == 2)), "Invalid compaction group");
    }

    /** Encodes the immutable on-wire identity shared with the MetaServer state machine. */
    public ByteString id() {
        return kind.prefix.concat(ByteString.copyFrom(ByteBuffer.allocate(PAYLOAD)
                .putLong(tableId.getMostSignificantBits()).putLong(tableId.getLeastSignificantBits())
                .putLong(runId.getMostSignificantBits()).putLong(runId.getLeastSignificantBits())
                .putLong(epoch).putLong(pageOrdinal).putLong(groupOrdinal).flip()));
    }

    /** One exact dispatched command. A staged result or a released credit cannot be reopened. */
    public record Dispatch(long revision, TaskWindowOwnerFence owner, TaskWindowWorker worker,
            ByteString workerSha256, ByteString attemptId, ByteString checksum, ExactObjectRevision roster,
            String rosterSha256, Instant expiry) {
        /** Reapply every dispatch commitment to the versioned roster before publishing a stage or receipt. */
        public void requireOriginal(TaskRequest request) {
            requireSeal(CanonicalTaskAdmissionSeals.create(request));
        }

        public void requireSeal(org.pangrova.protocol.v2.TaskAdmissionSealRequest seal) {
            requireTaskSeal(owner, workerSha256, attemptId, checksum, seal);
            require(expiry.equals(Instant.ofEpochMilli(seal.getDeadlineEpochMs())),
                    "Compaction roster differs from the committed expiry");
        }
    }

    /** Bind the locally retained operation to the canonical task before lookup or first transport entry. */
    public void requireOriginalDispatch(TaskWindowMutationRequest original, TaskRequest request) {
        require(kind == Kind.GROUP && original.hasDispatch() && original.getWindowId().equals(id())
                && original.getDispatch().getSlotIndex() == 0 && original.getDispatch().getAttemptNumber() == 1
                && original.getDispatch().getTaskId().equals(request.getAttempt().getTaskId())
                && CoordinatorMembershipIntentCodec.digestEquals(original.getIntentSha256(),
                        TaskWindowIntentCodec.digest(original, original.getRoute(), original.getOwner())),
                "Foreign or altered original compaction dispatch");
        var dispatch = original.getDispatch();
        requireTaskSeal(dispatch.getOwnerFence(), dispatch.getWorkerIncarnationSha256(), dispatch.getAttemptId(),
                dispatch.getRequestChecksum(), CanonicalTaskAdmissionSeals.create(request));
    }

    private static void requireTaskSeal(TaskWindowOwnerFence owner, ByteString workerSha256, ByteString attemptId,
            ByteString checksum, org.pangrova.protocol.v2.TaskAdmissionSealRequest seal) {
        var original = seal.getAttempt();
        var issuer = original.getExecutionOwner();
        require(owner.getExecutionId().equals(original.getQueryOrJobId())
                && owner.getOwnerId().equals(issuer.getOwnerId())
                && owner.getOwnerIncarnation().equals(issuer.getOwnerIncarnation())
                && owner.getFencingToken() == issuer.getFencingToken()
                && workerSha256.equals(sha256(original.getWorkerExecutionIdentity().toByteString()))
                && attemptId.equals(sha256(original.toByteString()).substring(0, 16))
                && checksum.equals(seal.getCanonicalRequestChecksum().getDigest()),
                "Compaction roster differs from the committed dispatch");
    }

    public record Output(ExactObjectRevision revision, String sha256) {}

    /** A retained receipt permits inspection after takeover, never a new transport entry. */
    public record History(Dispatch dispatch, boolean drained, Optional<Output> output) {}

    static History select(TaskWindowMutationRequest selected, TaskWindowObservation value, String task,
            Instant observed, boolean live) throws IOException {
        var ref = ImmutableRootRefCodec.decodeObject(value.getCanonicalRosterManifestRef().toByteArray(),
                MAX_ROSTER_BYTES);
        long bits = TaskWindowChecks.requireObservation(selected, value, ref);
        if (live) TaskWindowChecks.requireOwner(selected, value.getOwnerFence());
        var expiry = MetaWireCodec.decodeInstant(value.getExpiresAt());
        ExecutionOwnerIntentCodec.requireMicros(expiry);
        require(value.hasOpenedRevision() && value.getOpenedRevision() > 0
                && Long.compareUnsigned(value.getOpenedRevision(), value.getApplied().getIndex()) < 0
                && value.getSlotCount() == 1 && value.getReservedCredits() == 1
                && HexFormat.of().formatHex(value.getPlanRosterSha256().toByteArray()).equals(ref.contentSha256()),
                "Invalid original compaction roster");
        if (value.getSlotsCount() != 1 || !task.equals(value.getSlots(0).getTaskId())) {
            throw new IllegalStateException("Missing original compaction slot");
        }
        var slot = value.getSlots(0);
        Optional<Output> output = Optional.empty();
        if (!live && slot.getState() == TaskWindowAttemptState.TASK_WINDOW_ATTEMPT_STATE_COMPLETED) {
            require(value.getReleased() && bits == 1 && value.getCreditsUsed() == 0 && slot.getCreditReleased()
                    && value.getState() == TaskWindowState.TASK_WINDOW_STATE_COMPLETE
                    && slot.getOutcome() == TaskWindowOutcome.TASK_WINDOW_OUTCOME_FINISHED
                    && slot.getDrainState() == TaskWindowDrainState.TASK_WINDOW_DRAIN_STATE_DRAINED
                    && slot.getWinningAttemptNumber() == 1 && slot.getCoverageBitmap().size() == Long.BYTES
                    && slot.getCoverageBitmap().asReadOnlyByteBuffer().getLong() == 1, "Incomplete compaction drain");
            var result = ImmutableRootRefCodec.decodeObject(slot.getCanonicalOutputManifestRef().toByteArray(),
                    CanonicalExecutionDrainReports.MAX_CANONICAL_BYTES);
            output = Optional.of(new Output(result.revision(), result.contentSha256()));
        } else if (!live && slot.getState() == TaskWindowAttemptState.TASK_WINDOW_ATTEMPT_STATE_CANCELLED) {
            require(value.getReleased() && bits == 0 && value.getCreditsUsed() == 0 && slot.getCreditReleased()
                    && value.getState() == TaskWindowState.TASK_WINDOW_STATE_CANCELLED
                    && slot.getOutcome() == TaskWindowOutcome.TASK_WINDOW_OUTCOME_CANCELLED
                    && slot.getDrainState() == TaskWindowDrainState.TASK_WINDOW_DRAIN_STATE_DRAINED
                    && !slot.hasWinningAttemptNumber() && slot.getCanonicalOutputManifestRef().isEmpty(),
                    "Incomplete compaction cancellation");
        } else if ((live && !observed.isBefore(expiry)) || value.getReleased() || bits != 0
                || value.getState() != TaskWindowState.TASK_WINDOW_STATE_OPEN || slot.getCreditReleased()
                || slot.getState() != TaskWindowAttemptState.TASK_WINDOW_ATTEMPT_STATE_DISPATCHED) {
            throw new IllegalStateException("Original compaction attempt is not dispatched");
        }
        requireDispatch(value);
        var dispatch = new Dispatch(value.getOpenedRevision(), value.getOwnerFence(), slot.getWorker(),
                slot.getWorkerIncarnationSha256(), slot.getAttemptId(), slot.getRequestChecksum(),
                ref.revision(), ref.contentSha256(), expiry);
        return new History(dispatch, value.getReleased(), output);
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

    public static void validate(TaskWindowMutationRequest request) {
        var id = request.getWindowId();
        Kind kind = null;
        for (var candidate : Kind.values()) {
            if (id.startsWith(candidate.prefix)) {
                kind = candidate;
                break;
            }
        }
        if (kind == null) return;
        var payload = id.substring(kind.prefix.size()).asReadOnlyByteBuffer();
        require(payload.remaining() == PAYLOAD, "Malformed compaction group");
        var key = new CompactionWindow(new UUID(payload.getLong(), payload.getLong()),
                new UUID(payload.getLong(), payload.getLong()),
                payload.getLong(), payload.getLong(), payload.getLong(), kind);
        if (kind != Kind.GROUP) {
            require((!request.hasReserve() || key.matchesControl(request.getReserve().getTaskId()))
                    && (!request.hasDispatch() || key.matchesControl(request.getDispatch().getTaskId())),
                    "Foreign Lance control task");
        }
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
