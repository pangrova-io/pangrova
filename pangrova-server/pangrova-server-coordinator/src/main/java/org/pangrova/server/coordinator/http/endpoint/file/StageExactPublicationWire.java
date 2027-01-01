package org.pangrova.server.coordinator.http.endpoint.file;

import org.pangrova.file.api.importing.enums.StageTransferKind;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.object.ReservedMultipartUpload;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.protocol.rest.file.StageExactPublicationHttp;

import java.util.Optional;

/** Pure projection of the domain records; the authorized Stage receiver alone grants custody or records evidence. */
final class StageExactPublicationWire {
    private StageExactPublicationWire() {}

    static StageImportManifest.CopyReceipt read(StageExactPublicationHttp.Content value) {
        return new StageImportManifest.CopyReceipt(value.sourceSha256(),
                new BlobObjectId(value.tenantScope(), value.contentSha256(), value.sizeBytes()),
                value.backendSha256(), value.mimeType());
    }

    static StageExactPublicationHttp.Content write(StageImportManifest.CopyReceipt content) {
        return new StageExactPublicationHttp.Content(content.sourceSha256(), content.object().tenantScope(),
                content.object().checksum(), content.object().size(), content.backendSha256(), content.mimeType());
    }

    static StageExactPublicationHttp.Candidate write(StageExactPublication.Reservation reservation) {
        return new StageExactPublicationHttp.Candidate(reservation.publicationId(),
                write(reservation.content()), reservation.target());
    }

    static StageExactPublication.ReservationCandidate readSingle(StageExactPublicationHttp.Candidate candidate) {
        return new StageExactPublication.ReservationCandidate(candidate.publicationId(), read(candidate.content()),
                candidate.target());
    }

    static StageExactPublication.Reservation readMultipart(StageExactPublicationHttp.Candidate candidate) {
        var content = read(candidate.content());
        return new StageExactPublication.Reservation(candidate.publicationId(), content,
                StageExactPublication.publicationPath(candidate.publicationId(), content), candidate.target(),
                StageTransferKind.MULTIPART);
    }

    static StageExactPublicationHttp.Selected write(StageExactPublication.Selection selected) {
        return new StageExactPublicationHttp.Selected(selected.publicationId(), selected.object().tenantScope(),
                selected.object().checksum(), selected.object().size(), selected.backendSha256(), selected.revision());
    }

    static StageExactPublicationHttp.MultipartState write(StageExactMultipartPublication.State state) {
        return new StageExactPublicationHttp.MultipartState(write(state.reservation()), state.plan().partBytes(),
                state.plan().partCount(), state.upload().map(ReservedMultipartUpload::uploadId).orElse(null),
                state.acknowledgedPartCount(), state.completed().orElse(null));
    }

    static StageExactMultipartPublication.State read(StageExactPublicationHttp.MultipartState state) {
        var reservation = readMultipart(state.candidate());
        var plan = new StageExactMultipartPublication.Plan(reservation.target().sizeBytes(), state.partBytes(),
                state.partCount());
        return new StageExactMultipartPublication.State(reservation, plan, Optional.ofNullable(state.uploadId())
                .map(id -> new ReservedMultipartUpload(reservation.target(), id)), state.acknowledgedPartCount(),
                Optional.ofNullable(state.completed()));
    }

    static StageExactMultipartPublication.Part read(StageExactPublicationHttp.PartWindow part) {
        return new StageExactMultipartPublication.Part(part.number(), part.offset(), part.length());
    }

    static UploadedPart read(StageExactPublicationHttp.PartReceipt receipt) {
        return new UploadedPart(receipt.number(), receipt.etag(), receipt.size());
    }

    static StageExactPublicationHttp.PartPage write(StageExactMultipartPublication.PartPage page) {
        return new StageExactPublicationHttp.PartPage(page.afterPart(), page.totalParts(), page.parts().stream()
                .map(part -> new StageExactPublicationHttp.PartReceipt(part.partNumber(), part.etag(), part.size()))
                .toList());
    }
}
