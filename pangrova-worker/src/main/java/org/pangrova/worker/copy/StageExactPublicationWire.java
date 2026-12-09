package org.pangrova.worker.copy;

import org.pangrova.file.api.importing.enums.StageTransferKind;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.object.ReservedMultipartUpload;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.protocol.rest.file.StageExactPublicationHttp;

import java.util.Optional;

/** Pure projection of the actual producer's domain records. No authority or provider calls here. */
final class StageExactPublicationWire {
    private StageExactPublicationWire() {}

    static StageExactPublicationHttp.Content write(StageImportManifest.CopyReceipt content) {
        return new StageExactPublicationHttp.Content(content.sourceSha256(), content.object().tenantScope(),
                content.object().checksum(), content.object().size(), content.backendSha256(), content.mimeType());
    }

    static StageExactPublicationHttp.Candidate write(StageExactPublication.ReservationCandidate candidate) {
        return new StageExactPublicationHttp.Candidate(candidate.publicationId(), write(candidate.content()),
                candidate.target());
    }

    static StageExactPublicationHttp.Candidate write(StageExactPublication.Reservation reservation) {
        return new StageExactPublicationHttp.Candidate(reservation.publicationId(), write(reservation.content()),
                reservation.target());
    }

    static StageExactPublicationHttp.Acknowledgement write(StageExactPublication.OriginalAcknowledgement original) {
        return new StageExactPublicationHttp.Acknowledgement(write(original.reservation()), original.revision());
    }

    static StageExactPublication.Selection read(StageExactPublicationHttp.Selected chosen) {
        return new StageExactPublication.Selection(chosen.publicationId(),
                new BlobObjectId(chosen.tenantScope(), chosen.contentSha256(), chosen.sizeBytes()),
                chosen.backendSha256(), chosen.revision());
    }

    static StageExactMultipartPublication.State read(StageExactPublicationHttp.MultipartState state) {
        var candidate = state.candidate();
        var value = candidate.content();
        var content = new StageImportManifest.CopyReceipt(value.sourceSha256(),
                new BlobObjectId(value.tenantScope(), value.contentSha256(), value.sizeBytes()),
                value.backendSha256(), value.mimeType());
        var reservation = new StageExactPublication.Reservation(candidate.publicationId(), content,
                StageExactPublication.publicationPath(candidate.publicationId(), content), candidate.target(),
                StageTransferKind.MULTIPART);
        var plan = new StageExactMultipartPublication.Plan(reservation.target().sizeBytes(), state.partBytes(),
                state.partCount());
        return new StageExactMultipartPublication.State(reservation, plan, Optional.ofNullable(state.uploadId())
                .map(id -> new ReservedMultipartUpload(reservation.target(), id)), state.acknowledgedPartCount(),
                Optional.ofNullable(state.completed()));
    }

    static StageExactPublicationHttp.MultipartState write(StageExactMultipartPublication.State state) {
        return new StageExactPublicationHttp.MultipartState(write(state.reservation()), state.plan().partBytes(),
                state.plan().partCount(), state.upload().map(ReservedMultipartUpload::uploadId).orElse(null),
                state.acknowledgedPartCount(), state.completed().orElse(null));
    }

    static StageExactPublicationHttp.PartWindow write(StageExactMultipartPublication.Part part) {
        return new StageExactPublicationHttp.PartWindow(part.number(), part.offset(), part.length());
    }

    static StageExactPublicationHttp.PartReceipt write(UploadedPart receipt) {
        return new StageExactPublicationHttp.PartReceipt(receipt.partNumber(), receipt.etag(), receipt.size());
    }

    static StageExactMultipartPublication.PartPage read(StageExactPublicationHttp.PartPage page) {
        return new StageExactMultipartPublication.PartPage(page.afterPart(), page.totalParts(), page.parts().stream()
                .map(part -> new UploadedPart(part.number(), part.etag(), part.size())).toList());
    }
}
