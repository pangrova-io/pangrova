package org.pangrova.protocol.catalog;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.http.TaskFileCustodyRequest;
import org.pangrova.protocol.storage.ObjectRevisionCodec;

import java.util.HexFormat;
import java.util.UUID;

/** Exact joined provider ACK only, retained even after original execution expiry. */
public record RealtimeEventAcknowledgement(WorkerExecutionIdentity worker, String fingerprint, UUID reservation,
        RealtimeEventStageReceipts.Fragment fragment, ExactObjectRevision revision) {
    public String workerAdmissionDomainId() { return worker.admissionDomainId(); }
    public String workerIncarnationId() { return worker.incarnationId(); }

    /** Captures only the actual provider response from the authenticated original registered Worker. */
    public static RealtimeEventAcknowledgement from(WorkerExecutionIdentity worker, TaskFileCustodyRequest request) {
        var fragment = request.getRealtimeEventFragment();
        var revision = ObjectRevisionCodec.decode(request.getAcknowledge());
        var reservation = UUID.fromString(request.getEventReservationId());
        if (request.getRole() != TaskFileCustodyRequest.Role.EVENT_FRAGMENT || !request.hasAcknowledge()
                || !request.hasRealtimeEventFragment() || fragment.getEmpty() || fragment.hasOriginalRevision()
                || !request.getUnknownFields().asMap().isEmpty() || !fragment.getUnknownFields().asMap().isEmpty()
                || request.getDataOrdinal() != 0 || request.getOriginalSealSha256().size() != 32
                || !reservation.toString().equals(request.getEventReservationId())
                || !fragment.getAttempt().getTaskId().equals(request.getTaskId())
                || !fragment.getAttempt().getWorkerExecutionIdentity().equals(worker.toProto())
                || !fragment.getContentSha256().equals(request.getFileSha256())
                || request.getFileBytes() != revision.sizeBytes()
                || fragment.getCanonicalRequestSha256().size() != 32) {
            throw new IllegalArgumentException("Invalid retained original event provider acknowledgement");
        }
        return new RealtimeEventAcknowledgement(worker, HexFormat.of().formatHex(
                request.getOriginalSealSha256().toByteArray()), reservation,
                RealtimeEventStageReceipts.fragment(fragment), revision);
    }
}
