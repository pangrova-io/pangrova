package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.coordinator.task.TaskJournalEventContext;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.CompactionStageRequest;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;

import com.google.protobuf.InvalidProtocolBufferException;

import java.nio.ByteBuffer;

/** Exact SCHEDULED fact of one table-compaction/v1 dispatch and its immutable roster. */
@Internal
public final class CompactionIssuance {
    public static final int MAX_BYTES = Long.BYTES + CompactionWorkerTaskAuthority.MAX_STAGE_REQUEST_BYTES;
    private final TaskRequest request;
    private final TaskStateEvent event;

    private CompactionIssuance(TaskRequest request, long time, String worker, String host, int port) {
        var stage = CompactionStageRequest.admitted(request);
        var seal = CanonicalTaskAdmissionSeals.create(request);
        var attempt = seal.getAttempt();
        var owner = attempt.getExecutionOwner();
        if (time <= 0 || time >= request.getDeadlineEpochMs() || worker == null || worker.isBlank()
                || !attempt.getQueryOrJobId().equals(stage.attempt().plan().run().runId().toString())) {
            throw new IllegalArgumentException("Invalid original compaction schedule");
        }
        var issuance = new TaskIssuance(host, port, owner.getOwnerIncarnation(), owner.getFencingToken(),
                seal.toByteArray(), null, null, new TaskIssuance.DrainIdentity(stage.attemptSha256(), false));
        this.request = request;
        event = new TaskStateEvent(TaskJournalEventContext.scheduled(request, time),
                attempt.getQueryOrJobId(), attempt.getTaskId(), worker, "SCHEDULED", attempt.getStageId(), 0, issuance);
    }

    /** Only producer time is absent from the canonical task and the committed Worker endpoint. */
    public static CompactionIssuance prepare(TaskStateEvent scheduled, byte[] canonical) {
        var issuance = scheduled.issuance();
        if (issuance == null || canonical.length == 0 || canonical.length > MAX_BYTES - Long.BYTES) {
            throw new IllegalArgumentException("Missing or oversized original compaction issuance");
        }
        var result = new CompactionIssuance(parse(ByteBuffer.wrap(canonical)), scheduled.context().timestampMs(),
                scheduled.workerId(), issuance.workerHost(), issuance.workerHttpPort());
        if (!result.event.equals(scheduled)) {
            throw new IllegalArgumentException("Compaction event and original request disagree");
        }
        return result;
    }

    /** The endpoint must come from the same committed dispatch as the verified roster reference. */
    public static CompactionIssuance read(byte[] roster, String worker, String host, int port) {
        if (roster.length <= Long.BYTES || roster.length > MAX_BYTES) {
            throw new IllegalArgumentException("Invalid compaction roster size");
        }
        var input = ByteBuffer.wrap(roster);
        long time = input.getLong();
        return new CompactionIssuance(parse(input.slice()), time, worker, host, port);
    }

    private static TaskRequest parse(ByteBuffer bytes) {
        try {
            var task = TaskRequest.parseFrom(bytes.duplicate());
            if (!bytes.equals(task.toByteString().asReadOnlyByteBuffer())) {
                throw new IllegalArgumentException("Noncanonical original compaction request");
            }
            return task;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original compaction request", malformed);
        }
    }

    public byte[] roster() {
        return ByteBuffer.allocate(Long.BYTES + request.getSerializedSize())
                .putLong(event.context().timestampMs()).put(request.toByteArray()).array();
    }

    public TaskRequest request() { return request; }
    public TaskStateEvent event() { return event; }
}
