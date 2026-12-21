package org.pangrova.coordinator.query.task.write;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.RealtimeEventAcknowledgement;
import org.pangrova.protocol.catalog.RealtimeEventTaskContract;
import org.pangrova.protocol.catalog.RealtimeEventStageAuthority;
import org.pangrova.protocol.catalog.RealtimeEventStageReceipts;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.http.EventFileReservation;
import org.pangrova.protocol.http.FilePutPermission;
import org.pangrova.protocol.http.TaskFileCustodyReply;
import org.pangrova.protocol.http.TaskFileCustodyRequest;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.source.RealtimeEventOutputCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;

import java.net.URI;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;

/** Separate event slot branch on the existing registered Worker custody exchange. */
public final class RealtimeEventCustodyExchange {
    private final Function<String, SubmitTaskRequest> tasks;
    private final RealtimeEventStageAuthority authority;
    private final Function<RealtimeEventAcknowledgement, ExactObjectRevision> lateAcknowledgements;

    /** Installs the existing task resolver and actual original durable event owner. */
    public RealtimeEventCustodyExchange(Function<String, SubmitTaskRequest> tasks,
            RealtimeEventStageAuthority authority,
            Function<RealtimeEventAcknowledgement, ExactObjectRevision> lateAcknowledgements) {
        this.tasks = Objects.requireNonNull(tasks);
        this.authority = Objects.requireNonNull(authority);
        this.lateAcknowledgements = Objects.requireNonNull(lateAcknowledgements);
    }

    /** Peer and original task are resolved exclusively by the existing authenticated transport owner. */
    public TaskFileCustodyReply apply(WorkerExecutionIdentity peer, TaskFileCustodyRequest request) {
        if (request.getRole() != TaskFileCustodyRequest.Role.EVENT_FRAGMENT || !request.hasRealtimeEventFragment()
                || !request.getUnknownFields().asMap().isEmpty() || request.getDataOrdinal() != 0) {
            throw new IllegalArgumentException("Expected event-only exact original custody request");
        }
        var reply = TaskFileCustodyReply.newBuilder().setRequestSha256(
                ProtocolChecksums.sha256(request.toByteArray()).getDigest());
        if (request.hasAcknowledge()) {
            var retained = lateAcknowledgements.apply(RealtimeEventAcknowledgement.from(peer, request));
            return reply.setAcknowledged(ObjectRevisionCodec.encode(retained)).build();
        }
        var retained = Objects.requireNonNull(tasks.apply(request.getTaskId()), "original event task");
        var task = retained.taskRequest();
        var seal = CanonicalTaskAdmissionSeals.create(task);
        var allocation = RealtimeEventOutputCodec.requireTask(task);
        var fragment = request.getRealtimeEventFragment();
        RealtimeEventStageReceipts.requireTemplate(task, fragment);
        if (fragment.getEmpty() || !seal.getAttempt().getWorkerExecutionIdentity().equals(peer.toProto())
                || !ProtocolChecksums.sha256(seal.toByteArray()).getDigest().equals(request.getOriginalSealSha256())
                || !fragment.getContentSha256().equals(request.getFileSha256())
                || request.getFileBytes() <= 0
                || request.getFileBytes() > RealtimeEventStageReceipts.MAX_FRAGMENT_BYTES) {
            throw new IllegalArgumentException("Event custody differs from the original exact issued task");
        }
        var base = allocation.acceptedBase();
        var uri = URI.create(base.datasetUri() + "/" + fragment.getRelativePath());
        var scope = new CatalogObjectMembership.Scope(base.exactRevisionScopeSha256(), base.datasetUri());
        var target = new ExactObjectRevision.Target(
                StorageType.valueOf(uri.getScheme().toUpperCase(java.util.Locale.ROOT)),
                scope.namespaceId(), uri.getRawPath().substring(1), request.getFileBytes());
        try (var session = authority.open(RealtimeEventTaskContract.issued(task, peer, scope))) {
            switch (request.getOperationCase()) {
                case RESERVE_EVENT -> {
                    if (!request.getEventReservationId().isEmpty()
                            || !request.getReserveEvent().getUnknownFields().asMap().isEmpty()) {
                        throw new IllegalArgumentException("Invalid event reservation operation");
                    }
                    var original = session.reserve(RealtimeEventStageReceipts.fragment(fragment), target);
                    var row = EventFileReservation.newBuilder().setReservationId(original.slot().id().toString())
                            .setState(EventFileReservation.State.valueOf(original.state().name()));
                    original.revision().ifPresent(revision -> row.setRevision(ObjectRevisionCodec.encode(revision)));
                    return reply.setEventReservation(row).build();
                }
                case START -> {
                    var slot = requireSlot(session, request, target);
                    if (!request.getStart().getUnknownFields().asMap().isEmpty()) {
                        throw new IllegalArgumentException("Invalid original event START");
                    }
                    session.start(slot);
                    return reply.setPutOnce(FilePutPermission.newBuilder().setScopeSha256(
                            ByteString.copyFrom(HexFormat.of().parseHex(target.scopeSha256())))
                            .setObjectKey(target.objectKey())).build();
                }
                case CONFIRM -> {
                    var slot = requireSlot(session, request, target);
                    var observed = request.getConfirm();
                    if (!observed.getUnknownFields().asMap().isEmpty()) {
                        throw new IllegalArgumentException("Invalid original event readback");
                    }
                    var verified = session.confirm(slot, ObjectRevisionCodec.decode(observed.getRevision()),
                            HexFormat.of().formatHex(observed.getReadSha256().toByteArray()));
                    return reply.setVerified(ObjectRevisionCodec.encode(verified.revision())).build();
                }
                default -> throw new IllegalArgumentException("Missing original event slot operation");
            }
        }
    }

    private static RealtimeEventStageAuthority.Slot requireSlot(RealtimeEventStageAuthority.Session session,
            TaskFileCustodyRequest request, ExactObjectRevision.Target target) {
        var slot = session.retained(
                RealtimeEventStageReceipts.fragment(request.getRealtimeEventFragment()), target).slot();
        UUID id = UUID.fromString(request.getEventReservationId());
        if (!id.toString().equals(request.getEventReservationId()) || !slot.id().equals(id)) {
            throw new IllegalArgumentException("Original event reservation differs from the retained actual slot");
        }
        return slot;
    }
}
