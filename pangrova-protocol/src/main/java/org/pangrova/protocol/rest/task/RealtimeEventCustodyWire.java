package org.pangrova.protocol.rest.task;

import com.google.protobuf.ByteString;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.RealtimeEventStageAuthority;
import org.pangrova.protocol.catalog.RealtimeEventStageReceipts;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.http.EventFileReservation;
import org.pangrova.protocol.http.FileReadback;
import org.pangrova.protocol.http.FileStartRequest;
import org.pangrova.protocol.http.TaskFileCustodyReply;
import org.pangrova.protocol.http.TaskFileCustodyRequest;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.RealtimeEventStageReceipt;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

/** Event-only metadata exchanges on the existing admitted private file custody transport. */
public final class RealtimeEventCustodyWire {
    private final TaskFileCustodyRequest facts;
    private final ExactObjectRevision.Target target;

    public RealtimeEventCustodyWire(TaskRequest original, RealtimeEventStageReceipts.Fragment fragment,
            ExactObjectRevision.Target target) {
        this(original, fragment.wire(), target);
    }

    /** Binds the exact fragment metadata to the original admitted task. */
    public RealtimeEventCustodyWire(TaskRequest original, RealtimeEventStageReceipt fragment,
            ExactObjectRevision.Target target) {
        RealtimeEventStageReceipts.requireTemplate(original, fragment);
        if (fragment.getEmpty() || target.sizeBytes() <= 0
                || target.sizeBytes() > RealtimeEventStageReceipts.MAX_FRAGMENT_BYTES) {
            throw new IllegalArgumentException("Event custody requires a bounded actual fragment");
        }
        this.target = target;
        facts = TaskFileCustodyRequest.newBuilder().setRole(TaskFileCustodyRequest.Role.EVENT_FRAGMENT)
                .setTaskId(original.getAttempt().getTaskId())
                .setOriginalSealSha256(ProtocolChecksums.sha256(
                        CanonicalTaskAdmissionSeals.create(original).toByteArray()).getDigest())
                .setFileBytes(target.sizeBytes()).setFileSha256(fragment.getContentSha256())
                .setRealtimeEventFragment(fragment).build();
    }

    /** Reserve or reopen the exact existing original slot, never begin a physical PUT. */
    public TaskFileCustodyRequest reserve() {
        return facts.toBuilder().setReserveEvent(FileStartRequest.getDefaultInstance()).build();
    }

    /** Only a durable original START permits one provider PUT. */
    public TaskFileCustodyRequest start(RealtimeEventStageAuthority.Slot slot) {
        return slot(slot).setStart(FileStartRequest.getDefaultInstance()).build();
    }

    /** Retains the actual original provider version, including late joined responses. */
    public TaskFileCustodyRequest acknowledge(RealtimeEventStageAuthority.Slot slot, ExactObjectRevision observed) {
        requireTarget(observed);
        return slot(slot).setAcknowledge(ObjectRevisionCodec.encode(observed)).build();
    }

    /** The already-opened exact original version was independently read in full. */
    public TaskFileCustodyRequest confirm(RealtimeEventStageAuthority.Slot slot, ExactObjectRevision observed,
            String sha256) {
        requireTarget(observed);
        var digest = ByteString.copyFrom(HexFormat.of().parseHex(sha256));
        if (!digest.equals(facts.getFileSha256())) throw new IllegalArgumentException("Event readback differs");
        return slot(slot).setConfirm(FileReadback.newBuilder().setRevision(ObjectRevisionCodec.encode(observed))
                .setReadSha256(digest)).build();
    }

    private TaskFileCustodyRequest.Builder slot(RealtimeEventStageAuthority.Slot slot) {
        if (!slot.original().wire().equals(facts.getRealtimeEventFragment()) || !slot.target().equals(target)) {
            throw new IllegalArgumentException("Event custody does not describe the original slot");
        }
        return facts.toBuilder().setEventReservationId(slot.id().toString());
    }

    /** Response correlation remains the original complete per-operation request SHA. */
    public TaskFileCustodyReply requireReply(TaskFileCustodyRequest request, TaskFileCustodyReply reply) {
        if (!request.toBuilder().clearOperation().clearEventReservationId().build().equals(facts)
                || !reply.getUnknownFields().asMap().isEmpty()
                || !ProtocolChecksums.sha256(request.toByteArray()).getDigest().equals(reply.getRequestSha256())) {
            throw new IllegalArgumentException("Event custody reply differs from original metadata request");
        }
        boolean exact = switch (reply.getOutcomeCase()) {
            case EVENT_RESERVATION -> request.hasReserveEvent() && validReservation(reply.getEventReservation());
            case PUT_ONCE -> request.hasStart() && reply.getPutOnce().getUnknownFields().asMap().isEmpty()
                    && reply.getPutOnce().getScopeSha256().equals(ByteString.copyFrom(
                            HexFormat.of().parseHex(target.scopeSha256())))
                    && reply.getPutOnce().getObjectKey().equals(target.objectKey());
            case ACKNOWLEDGED -> request.hasAcknowledge() && request.getAcknowledge().equals(reply.getAcknowledged())
                    && matchesTarget(ObjectRevisionCodec.decode(reply.getAcknowledged()));
            case VERIFIED -> request.hasConfirm() && request.getConfirm().getRevision().equals(reply.getVerified())
                    && matchesTarget(ObjectRevisionCodec.decode(reply.getVerified()));
            default -> false;
        };
        if (!exact) throw new IllegalArgumentException("Unexpected event custody operation outcome");
        return reply;
    }

    private boolean validReservation(EventFileReservation reservation) {
        var state = reservation.getState();
        UUID id = UUID.fromString(reservation.getReservationId());
        boolean acknowledged = state == EventFileReservation.State.ACKNOWLEDGED
                || state == EventFileReservation.State.VERIFIED;
        return reservation.getUnknownFields().asMap().isEmpty() && id.toString().equals(reservation.getReservationId())
                && state != EventFileReservation.State.STATE_UNSPECIFIED
                && state != EventFileReservation.State.UNRECOGNIZED
                && acknowledged == reservation.hasRevision()
                && (!acknowledged || matchesTarget(ObjectRevisionCodec.decode(reservation.getRevision())));
    }

    /** Converts only the already correlated retained original slot state. */
    public RealtimeEventStageAuthority.Recorded recorded(TaskFileCustodyReply reply) {
        var row = reply.getEventReservation();
        if (!validReservation(row)) throw new IllegalArgumentException("Malformed original event reservation");
        return new RealtimeEventStageAuthority.Recorded(new RealtimeEventStageAuthority.Slot(
                UUID.fromString(row.getReservationId()),
                RealtimeEventStageReceipts.fragment(facts.getRealtimeEventFragment()), target),
                CatalogWriteObjectState.valueOf(row.getState().name()), row.hasRevision()
                        ? Optional.of(ObjectRevisionCodec.decode(row.getRevision())) : Optional.empty());
    }

    private void requireTarget(ExactObjectRevision observed) {
        if (!matchesTarget(observed)) throw new IllegalArgumentException("Version differs from original event object");
    }

    private boolean matchesTarget(ExactObjectRevision observed) {
        return target.acknowledged(observed.versionId()).equals(observed);
    }
}
