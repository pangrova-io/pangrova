package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactMultipartPublication.OpenProposal;
import org.pangrova.file.api.importing.StageExactMultipartPublication.Part;
import org.pangrova.file.api.importing.StageExactMultipartPublication.PartPage;
import org.pangrova.file.api.importing.StageExactMultipartPublication.Plan;
import org.pangrova.file.api.importing.StageExactMultipartPublication.State;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageExactPublication.Reservation;
import org.pangrova.file.api.importing.StageExactPublication.ReservationCandidate;
import org.pangrova.file.api.importing.StageExactPublication.Selection;
import org.pangrova.file.api.importing.StageImportAccess.Request;
import org.pangrova.file.api.importing.StageImportManifest.CopyReceipt;
import org.pangrova.file.api.importing.enums.StageTransferKind;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ReservedMultipartUpload;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.metastore.client.StageImportAuthorityClient.TicketStep;
import org.pangrova.security.api.identity.UserIdentity;

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.server.coordinator.bootstrap.MetaStageImportSubmission.text;
import static org.pangrova.server.coordinator.bootstrap.MetaStageReservation.changed;
import static org.pangrova.server.coordinator.bootstrap.MetaStageReservation.reservation;

/** An authenticated Worker must still own the exact redeemed admission on every transition. */
record MetaStageExactTransfer(MetaStageImportIntents requests, MetaStagePreparations admissions,
        ObjectLocation destination, Request request, UserIdentity actor, ExecutionAnchor anchor)
        implements StageExactPublication.ActiveReceiver, StageExactMultipartPublication.ActiveReceiver {

    private record Read(MetaStagePreparations.Admission grant, Optional<MetaStageReservation> slot) {}

    private Read inspect(Integer after) {
        return inspect(after, true);
    }

    private Read inspect(Integer after, boolean live) {
        var grant = admissions.require(request, actor, anchor, live);
        var manifest = grant.row().job().manifest().orElseThrow();
        var ordinal = manifest.sources().indexOf(manifest.requireSource(request.sourceSha256()));
        var body = requests.exact(grant.row(), anchor, ordinal, after);
        return new Read(grant, MetaStageReservation.read(body, manifest, ordinal, destination));
    }

    private MetaStageReservation active(Read read, Reservation reservation) {
        var slot = read.slot().orElseThrow(MetaStageReservation::changed);
        if (!slot.task().equals(request.attempt().taskId()) || !slot.original().equals(reservation)
                || !slot.nonce().equals(HexFormat.of().formatHex(
                        MetaStagePreparations.digest(request.ticket()).toByteArray()))) throw changed();
        return slot;
    }

    Optional<Selection> selection() {
        var read = inspect(null);
        if (read.slot().isEmpty()) return Optional.empty();
        return active(read, read.slot().orElseThrow().original()).selected();
    }

    private interface Proof {
        void append(DataOutputStream out) throws IOException;
    }

    private void change(Read current, Reservation reservation, int step, Proof proof) {
        var manifest = current.grant().row().job().manifest().orElseThrow();
        var content = reservation.content();
        manifest.requireReceipt(content);
        if (!content.sourceSha256().equals(request.sourceSha256())
                || !reservation.equals(reservation(destination, content, reservation.publicationId()))) throw changed();
        var bytes = ByteString.newOutput();
        try (var out = new DataOutputStream(bytes)) {
            MetaStagePreparations.digest(request.ticket()).writeTo(out);
            MetaStageReservation.write(out, reservation);
            out.writeByte(step);
            proof.append(out);
        } catch (IOException ex) {
            throw new UncheckedIOException(ex);
        }
        requests.ticket(current.grant().row(), anchor, TicketStep.EXACT,
                current.grant().original(), bytes.toByteString());
    }

    private void retain(Reservation r, int kind, int part, String value, ReservedMultipartUpload upload) {
        var current = inspect(null, false);
        var slot = active(current, r);
        if (!slot.upload().equals(Optional.ofNullable(upload))) throw changed();
        if (slot.lateKind() == kind && slot.latePart() == part && value.equals(slot.lateValue())) return;
        change(current, r, 9, out -> {
            out.writeByte(kind);
            if (kind == 2) out.writeShort(part);
            text(out, value);
        });
    }

    void retain(StageExactPublication.OriginalAcknowledgement ack) {
        retain(ack.reservation(), 3, 0, ack.revision().versionId(), null);
    }

    void retain(StageExactMultipartPublication.OriginalUpload ack) {
        retain(ack.reservation(), 1, 0, ack.upload().uploadId(), null);
    }

    void retain(StageExactMultipartPublication.OriginalPart ack) {
        checkPart(ack.reservation(), ack.part());
        retain(ack.reservation(), 2, ack.part().number(), ack.receipt().etag(), ack.upload());
    }

    void retain(StageExactMultipartPublication.OriginalCompletion completion) {
        var ack = completion.acknowledgement();
        retain(ack.reservation(), 3, 0, ack.revision().versionId(), completion.upload());
    }

    @Override
    public StageExactPublication.SingleState reserveActive(ReservationCandidate candidate) {
        var r = candidate.requireRoute(destination);
        var current = inspect(null);
        if (current.slot().isEmpty()) {
            change(current, r, 1, out -> {});
            return new StageExactPublication.SingleState(r, Optional.empty());
        }
        var prior = current.slot().orElseThrow();
        if (prior.task().equals(request.attempt().taskId()) || !prior.original().content().equals(r.content())
                || prior.completed().isEmpty() || prior.pending() || prior.lateKind() != 0) {
            throw changed();
        }
        var resumed = new StageExactPublication.SingleState(prior.original(), prior.completed());
        change(current, prior.original(), 2, out -> {});
        return resumed;
    }

    @Override
    public void acknowledgeActive(ReservationCandidate candidate, ExactObjectRevision revision) {
        acknowledge(candidate.requireRoute(destination), revision, null);
    }

    private void acknowledge(Reservation r, ExactObjectRevision revision, ReservedMultipartUpload upload) {
        var current = inspect(null);
        var slot = active(current, r);
        if (!r.target().acknowledged(revision.versionId()).equals(revision)
                || !slot.upload().equals(Optional.ofNullable(upload)) || slot.completed().isPresent()) throw changed();
        change(current, r, 7, out -> text(out, revision.versionId()));
    }

    @Override
    public Selection selectActive(ReservationCandidate candidate, ExactObjectRevision revision, String digest) {
        return select(candidate.requireRoute(destination), revision, digest);
    }

    @Override
    public Selection selectActive(Reservation r, ExactObjectRevision revision, String digest) {
        if (r.transferKind() != StageTransferKind.MULTIPART) throw changed();
        return select(r, revision, digest);
    }

    private Selection select(Reservation r, ExactObjectRevision revision, String digest) {
        var current = inspect(null);
        var slot = active(current, r);
        if (slot.completed().filter(revision::equals).isEmpty()
                || !r.content().object().checksum().equals(digest)) throw changed();
        if (slot.selected().isPresent()) return slot.selected().orElseThrow();
        change(current, r, 8, out -> {
            text(out, revision.versionId());
            out.write(HexFormat.of().parseHex(digest));
        });
        return selection().orElseThrow(MetaStageReservation::changed);
    }

    private State proposal(Read current, CopyReceipt content, UUID freshId) {
        var manifest = current.grant().row().job().manifest().orElseThrow();
        manifest.requireReceipt(content);
        if (!content.sourceSha256().equals(request.sourceSha256())) throw changed();
        if (current.slot().isPresent()) {
            var slot = current.slot().orElseThrow();
            if (!slot.original().content().equals(content) || slot.task().equals(request.attempt().taskId())) {
                throw changed();
            }
            return slot.resume();
        }
        return new State(reservation(destination, content, freshId), Plan.of(content.object().size()),
                Optional.empty(), 0, Optional.empty());
    }

    @Override
    public OpenProposal proposeOpen(CopyReceipt content, UUID freshId) {
        return new OpenProposal(proposal(inspect(null), content, freshId));
    }

    @Override
    public State admitOpen(OpenProposal proposed) {
        var current = inspect(null);
        var r = proposed.state().reservation();
        var admitted = proposal(current, r.content(), r.publicationId());
        if (!admitted.equals(proposed.state())) throw changed();
        change(current, r, current.slot().isPresent() ? 2 : 1, out -> {});
        return admitted;
    }

    @Override
    public void acknowledgeUploadActive(Reservation r, ReservedMultipartUpload upload) {
        var current = inspect(null);
        if (!upload.target().equals(r.target()) || active(current, r).upload().isPresent()) throw changed();
        change(current, r, 3, out -> text(out, upload.uploadId()));
    }

    private void checkPart(Reservation r, Part part) {
        if (!Plan.of(r.content().object().size()).part(part.number()).equals(part)) throw changed();
    }

    @Override
    public void issuePart(Reservation r, Part part) {
        checkPart(r, part);
        var current = inspect(null);
        var slot = active(current, r);
        if (slot.pending() || slot.upload().isEmpty() || part.number() != slot.count() + 1) throw changed();
        change(current, r, 4, out -> out.writeShort(part.number()));
    }

    @Override
    public void acknowledgePartActive(Reservation r, ReservedMultipartUpload upload, Part part, UploadedPart receipt) {
        checkPart(r, part);
        var current = inspect(null);
        var slot = active(current, r);
        if (!slot.pending() || slot.upload().filter(upload::equals).isEmpty() || part.number() != slot.count() + 1
                || receipt.partNumber() != part.number() || receipt.size() != part.length()) throw changed();
        change(current, r, 5, out -> {
            out.writeShort(part.number());
            text(out, receipt.etag());
        });
    }

    @Override
    public void freezeCompletion(Reservation r) {
        var current = inspect(null);
        var slot = active(current, r);
        if (slot.count() != Plan.of(r.content().object().size()).partCount() || slot.frozen()) throw changed();
        change(current, r, 6, out -> {});
    }

    @Override
    public PartPage completionParts(Reservation r, int afterPart, int maxItems) {
        if (maxItems < 1 || maxItems > StageExactMultipartPublication.MAX_PAGE_ITEMS) throw changed();
        var slot = active(inspect(afterPart), r);
        var plan = Plan.of(r.content().object().size());
        if (!slot.frozen() || slot.count() != plan.partCount() || slot.tags().isEmpty()) throw changed();
        var page = new ArrayList<UploadedPart>();
        for (var tag : slot.tags()) {
            var part = plan.part(afterPart + page.size() + 1);
            page.add(new UploadedPart(part.number(), tag, part.length()));
            if (page.size() == maxItems) break;
        }
        return PartPage.bounded(afterPart, slot.count(), page);
    }

    @Override
    public void acknowledgeCompletionActive(Reservation r, ReservedMultipartUpload upload,
            ExactObjectRevision revision) {
        if (r.transferKind() != StageTransferKind.MULTIPART || upload == null) throw changed();
        acknowledge(r, revision, upload);
    }
}
