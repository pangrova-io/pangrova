package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.meta.v1.RetainedShuffleTask;
import org.pangrova.protocol.meta.v1.ShuffleRecoveryEvidence;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.ManagedSourceReadSet;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HexFormat;
import java.util.UUID;

/** Lossless representation of the original Worker control address and canonical admission. */
final class MetaShuffleIssuances {
    private MetaShuffleIssuances() {}

    static RetainedShuffleTask encode(TaskStateEvent event, ExecutionAnchor grant) {
        var task = event.issuance();
        var drain = task.drainIdentity();
        var id = event.context().eventId();
        if (drain == null || task.physicalWrite() != null || !event.queryId().equals(grant.executionId())
                || !event.context().coordinatorId().equals(grant.ownerId())
                || !task.ownerIncarnation().equals(grant.ownerIncarnation())
                || task.fencingToken() != grant.fencingToken()) {
            throw new SecurityException("Original Shuffle issuance requires an exact read owner and drain identity");
        }
        var row = RetainedShuffleTask.newBuilder().setEventId(ByteString.copyFrom(ByteBuffer.allocate(16)
                        .putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits()).array()))
                .setTimestampMs(event.context().timestampMs()).setWorkerId(event.workerId())
                .setWorkerHost(task.workerHost()).setWorkerHttpPort(task.workerHttpPort())
                .setAdmissionSeal(ByteString.copyFrom(task.admissionSeal())).setRemoteShuffle(drain.remoteShuffle())
                .setAttemptSha256(ByteString.copyFrom(HexFormat.of().parseHex(drain.attemptSha256())));
        try {
            if (task.managedSourceReads() != null) {
                row.setManagedSourceReads(ByteString.copyFrom(
                        CanonicalJsonMapper.writeValueAsBytes(task.managedSourceReads())));
            }
        } catch (IOException invalid) {
            throw new IllegalArgumentException("Cannot encode original managed source identity", invalid);
        }
        var encoded = row.build();
        if (!event.equals(decode(encoded))) throw new SecurityException("Original issuance identity changed");
        return encoded;
    }

    static TaskStateEvent decode(RetainedShuffleTask row) {
        try {
            var seal = TaskAdmissionSealRequest.parseFrom(row.getAdmissionSeal());
            var attempt = seal.getAttempt();
            CanonicalTaskAdmissionSeals.validate(seal, attempt.getTaskId());
            String digest = HexFormat.of().formatHex(row.getAttemptSha256().toByteArray());
            if (row.getEventId().size() != 16 || !row.getAdmissionSeal().equals(seal.toByteString())
                    || !Sha256Digests.matchesSha256(attempt.toByteArray(), digest)) {
                throw new IllegalArgumentException("Invalid original Shuffle issuance");
            }
            var owner = attempt.getExecutionOwner();
            var bytes = row.getEventId().asReadOnlyByteBuffer();
            var event = new UUID(bytes.getLong(), bytes.getLong());
            var context = new JournalEventContext(event, row.getTimestampMs(), owner.getOwnerId());
            var managed = row.getManagedSourceReads().isEmpty() ? null : CanonicalJsonMapper.readValue(
                    row.getManagedSourceReads().toByteArray(), ManagedSourceReadSet.class);
            var issuance = new TaskIssuance(row.getWorkerHost(), row.getWorkerHttpPort(), owner.getOwnerIncarnation(),
                    owner.getFencingToken(), row.getAdmissionSeal().toByteArray(), null, managed,
                    new TaskIssuance.DrainIdentity(digest, row.getRemoteShuffle()));
            return new TaskStateEvent(context, attempt.getQueryOrJobId(), attempt.getTaskId(), row.getWorkerId(),
                    "SCHEDULED", attempt.getStageId(), 0, issuance);
        } catch (IOException invalid) {
            throw new IllegalStateException("Invalid original Shuffle issuance", invalid);
        }
    }

    static boolean validExit(RetainedShuffleTask task, ByteString encoded, boolean successfulCompute) {
        try {
            if (encoded.isEmpty()) return false;
            var actual = TaskReport.parseFrom(encoded);
            var compact = CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(actual);
            var seal = TaskAdmissionSealRequest.parseFrom(task.getAdmissionSeal());
            return actual.getAttempt().equals(seal.getAttempt()) && compact.toByteString().equals(encoded)
                    && (!successfulCompute || actual.getState() == TaskState.TASK_STATE_FINISHED
                            && actual.getReportOrigin() == TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE
                            && actual.getExecutionDrainState()
                                    == ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED);
        } catch (IOException invalid) {
            throw new IllegalArgumentException("Malformed physical Shuffle exit", invalid);
        }
    }

    static boolean matchesPhase(ShuffleRecoveryEvidence original, RetainedShuffleTask task) {
        try {
            var seal = TaskAdmissionSealRequest.parseFrom(task.getAdmissionSeal());
            var attempt = seal.getAttempt();
            if (!original.getAdaptiveIntent().isEmpty()) {
                var compute = org.pangrova.protocol.shuffle.codec.OriginalAdaptiveShuffleIntent.decode(
                        original.getAdaptiveIntent().toByteArray());
                if (compute.stageId() == attempt.getStageId()) {
                    return compute.covers(attempt, compute.outputAllocation(), seal.getDeadlineEpochMs(), true);
                }
            }
            if (original.getResultIntent().isEmpty()) return false;
            var result = org.pangrova.protocol.catalog.OriginalResultReadIntent.decode(
                    original.getResultIntent().toByteArray());
            int partition = attempt.getPartitionId();
            return partition >= 0 && partition < result.partitions().size()
                    && result.covers(attempt, result.partitions().get(partition).allocations().get(0),
                            seal.getDeadlineEpochMs());
        } catch (IOException invalid) {
            throw new IllegalStateException("Malformed original Shuffle grant", invalid);
        }
    }

    static boolean allExited(ShuffleRecoveryEvidence current, int stage, boolean successfulCompute) {
        boolean present = false;
        for (var row : current.getTasksList()) {
            if (decode(row).stageId() != stage) continue;
            if (!validExit(row, row.getExitReceipt(), successfulCompute)) return false;
            present = true;
        }
        return present;
    }
}
