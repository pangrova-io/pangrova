package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.file.api.importing.StageExactMultipartPublication.Plan;
import org.pangrova.file.api.importing.StageExactMultipartPublication.State;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageExactPublication.Reservation;
import org.pangrova.file.api.importing.StageExactPublication.Selection;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportManifest.CopyReceipt;
import org.pangrova.file.api.importing.enums.StageTransferKind;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ReservedMultipartUpload;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.server.coordinator.bootstrap.MetaStageImportSubmission.id;
import static org.pangrova.server.coordinator.bootstrap.MetaStageImportSubmission.text;

/** One owned private reservation. Provider names and paths are reconstructed from the installed destination. */
record MetaStageReservation(String task, String nonce, List<String> predecessors, Reservation original, Optional<ReservedMultipartUpload> upload, int count,
        boolean pending, boolean frozen, Optional<ExactObjectRevision> completed, Optional<Selection> selected,
        List<String> tags, int lateKind, int latePart, String lateValue) {
    static AccessDeniedException changed() {
        return new AccessDeniedException("Exact Stage publication differs from the retained original");
    }

    static Reservation reservation(ObjectLocation location, CopyReceipt receipt, UUID candidate) {
        var path = StageExactPublication.publicationPath(candidate, receipt);
        long size = receipt.object().size();
        return new Reservation(candidate, receipt, path, location.exactTarget(path, size),
                size > StageExactPublication.MAX_SINGLE_OBJECT_BYTES
                        ? StageTransferKind.MULTIPART : StageTransferKind.SINGLE);
    }

    static int provider(StorageType type) {
        return switch (type) {
            case S3 -> 1;
            case OSS -> 2;
            default -> throw changed();
        };
    }

    static void write(DataOutputStream out, Reservation reservation) throws IOException {
        id(out, reservation.publicationId());
        out.write(HexFormat.of().parseHex(reservation.content().object().checksum()));
        out.writeByte(provider(reservation.target().provider()));
        text(out, reservation.target().objectKey());
    }

    private static Reservation target(DataInputStream in, StageImportManifest manifest,
            StageImportManifest.Source source, ObjectLocation destination) throws IOException {
        var candidate = id(in);
        var digest = new byte[32];
        in.readFully(digest);
        var content = new BlobObjectId(Sha256Digests.sha256Hex(manifest.tenantId()),
                HexFormat.of().formatHex(digest), source.sizeBytes());
        var receipt = new CopyReceipt(source.sha256(), content, manifest.backendSha256(),
                StageImportManifest.mimeType(source.relativePath()));
        manifest.requireReceipt(receipt);
        var reservation = reservation(destination, receipt, candidate);
        if (in.readUnsignedByte() != provider(reservation.target().provider())
                || !text(in).equals(reservation.target().objectKey())) throw changed();
        return reservation;
    }

    static Optional<MetaStageReservation> read(ByteString body, StageImportManifest manifest,
            int ordinal, ObjectLocation destination) {
        if (manifest.publicationMode() != StagePublicationMode.EXACT_VERSIONED
                || !manifest.backendSha256().equals(destination.revisionScopeSha256())) throw changed();
        try (var in = new DataInputStream(body.newInput())) {
            int version = in.readUnsignedByte();
            if (version == 0 && in.read() == -1) return Optional.empty();
            if (version != 1 || !id(in).equals(manifest.importId()) || in.readUnsignedShort() != ordinal) throw changed();
            var task = text(in);
            byte[] nonce = new byte[32];
            in.readFully(nonce);
            int issuers = in.readUnsignedByte();
            if (issuers > 32) throw changed();
            var prior = new ArrayList<String>();
            for (int index = 0; index < issuers; index++) prior.add(text(in));
            var source = manifest.sources().get(ordinal);
            var reserved = target(in, manifest, source, destination);
            var upload = in.readBoolean() ? Optional.of(new ReservedMultipartUpload(reserved.target(), text(in)))
                    : Optional.<ReservedMultipartUpload>empty();
            int count = in.readUnsignedShort();
            boolean pending = in.readBoolean();
            boolean frozen = in.readBoolean();
            var completed = in.readBoolean() ? Optional.of(reserved.target().acknowledged(text(in)))
                    : Optional.<ExactObjectRevision>empty();
            Optional<Selection> selected = Optional.empty();
            boolean verified = in.readBoolean();
            int lateKind = in.readBoolean() ? in.readUnsignedByte() : 0;
            if (lateKind > 3 || lateKind != 0 && verified) throw changed();
            int latePart = lateKind == 2 ? in.readUnsignedShort() : 0;
            String lateValue = lateKind == 0 ? null : text(in);
            if (verified) {
                var winner = target(in, manifest, source, destination);
                if (completed.isEmpty() || !reserved.content().equals(winner.content())) throw changed();
                selected = Optional.of(new Selection(winner.publicationId(), winner.content().object(),
                        manifest.backendSha256(), winner.target().acknowledged(text(in))));
            }
            int entries = in.readUnsignedByte();
            if (entries > 32 || entries > count) throw changed();
            var tags = new ArrayList<String>(entries);
            for (int i = 0; i < entries; i++) tags.add(text(in));
            if (in.read() != -1) throw changed();
            return Optional.of(new MetaStageReservation(task, HexFormat.of().formatHex(nonce), List.copyOf(prior), reserved, upload, count,
                    pending, frozen, completed, selected, List.copyOf(tags), lateKind, latePart, lateValue));
        } catch (IOException malformed) {
            throw new IllegalStateException("Invalid exact Stage publication", malformed);
        }
    }

    State resume() {
        if (lateKind != 0 || pending || upload.isEmpty()
                || (frozen || selected.isPresent()) && completed.isEmpty()) throw changed();
        return new State(original, Plan.of(original.content().object().size()), upload, count, completed);
    }
}
