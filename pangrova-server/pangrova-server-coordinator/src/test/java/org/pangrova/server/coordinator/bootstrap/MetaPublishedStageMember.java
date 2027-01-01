package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.meta.v1.StageImportChild;

import java.io.DataInputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Reuses the production manifest and versioned reservation decoders on a single original held parent cut. */
public record MetaPublishedStageMember(long parentFence, UUID candidate, UUID winner,
        ExactObjectRevision candidateVersion, ExactObjectRevision winnerVersion, String sourceSha256,
        String fingerprint, String snapshotSha256,
        StageImportManifest manifest, StageImportRows.Target target, long version, String sqlSha256,
        org.pangrova.persistence.file.api.importing.StageImportStore.FrozenNativeClaim claim,
        StageImportRows.FrozenExactRows locators, StageImportManifest.JoinedExactCopy joined) {
    public static MetaPublishedStageMember read(DataInputStream in, UUID id, String manifestHash, String tenant,
            String principal, ObjectLocation destination) throws IOException {
        long fence = in.readLong();
        var original = MetaStageImportSubmission.decode(frame(in, 48 * 1024));
        if (fence <= 0 || !original.importId().equals(id) || original.relativePaths().size() != 1
                || !original.tenantId().equals(tenant) || !original.principal().equals(principal)
                || original.publicationMode() != StagePublicationMode.EXACT_VERSIONED) {
            throw new IOException("Unexpected Stage owner, subject or selection");
        }
        var sealed = Instant.ofEpochSecond(in.readLong(), in.readInt());
        var source = new StageImportManifest.Source(original.relativePaths().get(0), in.readUTF(), in.readUTF(), in.readLong());
        var manifest = original.manifest(sealed, List.of(source));
        if (!original.matchesExpectedSource(source) || !manifest.sha256().equals(manifestHash)) {
            throw new IOException("Stage import or frozen HEAD changed");
        }
        var child = StageImportChild.parseFrom(frame(in, 4096));
        var claim = MetaStageNativePlacement.selected(child).orElseThrow();
        if (!child.getPublished() || !child.getStarted() || !child.hasWriteState() || child.getWriteState() != 2
                || !claim.childExecutionId().equals(StageImportRows.childExecutionId(id))) {
            throw new IOException("No accepted original Stage child");
        }
        var slot = MetaStageReservation.read(frame(in, 64 * 1024), manifest, 0, destination).orElseThrow();
        var winner = slot.selected().orElseThrow();
        var completed = slot.completed().orElseThrow();
        var locators = MetaExactStagePreparation.frozenRows(manifest, child, frame(in, 48 * 1024));
        var read = MetaStageFrozenReadJournal.decode(manifest, child, frame(in, 72 * 1024)).orElseThrow();
        var issuance = read.issue();
        var seal = org.pangrova.protocol.v2.TaskAdmissionSealRequest.parseFrom(issuance.original().admissionSeal());
        var sourceOwner = seal.getAttempt().getExecutionOwner();
        if (read.phase() != MetaStageFrozenReadJournal.JOINED || !issuance.workerId().equals(claim.workerId())
                || !issuance.original().eventId().equals(claim.readIssuanceId()) || read.bytes() != source.sizeBytes()
                || !read.rows().equals(claim.rowManifestSha256()) || sourceOwner.getOwnerId().isBlank()
                || sourceOwner.getOwnerIncarnation().isBlank()
                || sourceOwner.getFencingToken() != seal.getAttempt().getFencingToken() || seal.getAttempt().getFencingToken() <= 0
                || !claim.physicalProjectionSha256().equals(MetaStageChildCommits.hex(
                        child.getObservedNativeProjectionSha256())) || !child.getNativeDispatchAuthorized()) {
            throw new IOException("Missing joined original read or Native projection");
        }
        var content = slot.original().content();
        var copy = new StageImportManifest.JoinedExactCopy(content, new org.pangrova.filesystem.api.blob.ManagedFileRevision(
                winner.publicationId(), winner.object(), content.mimeType(), winner.revision()));
        return new MetaPublishedStageMember(fence, slot.original().publicationId(), winner.publicationId(),
                completed, winner.revision(), source.sha256(), MetaStageChildCommits.hex(child.getCommitFingerprint()),
                MetaStageChildCommits.hex(child.getSnapshotManifestSha256()),
                manifest, original.destination().target(), Math.addExact(child.getBaseVersion(), 1),
                MetaStageChildCommits.hex(child.getSqlSha256()), claim, locators, copy);
    }

    private static ByteString frame(DataInputStream in, int bound) throws IOException {
        int size = in.readInt();
        if (size <= 0 || size > bound) throw new IOException("Invalid Stage evidence length");
        byte[] bytes = new byte[size];
        in.readFully(bytes);
        return ByteString.copyFrom(bytes);
    }
}
