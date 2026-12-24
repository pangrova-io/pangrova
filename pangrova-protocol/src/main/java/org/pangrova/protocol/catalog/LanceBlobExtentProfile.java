package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.LanceBlobAppendBase;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceBlobCandidateSelection;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.protocol.v2.LanceBlobSelection;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LancePartitionReadReceipts;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;

/** Explicit structural extent-profile evidence; no producer, provider grant or catalog acceptance. */
public final class LanceBlobExtentProfile {
    // The new profile is not yet admitted by any production consumer.
    private static final long MAX_STRUCTURAL_ROWS = 1L << 32;
    private static final long MAX_DATA_OBJECTS = SourceExactClosureAck.MAX_DATA_OBJECTS;
    private static final long MAX_PACK_BYTES = 1024 * 1024;

    private LanceBlobExtentProfile() {}

    /** Stable append-only source identity, distinct from an individual accepted version. */
    public static byte[] sourceScope(AcceptedSourceSnapshot snapshot) {
        StorageObjectScope.requireRemoteProvider(snapshot.datasetUri());
        if (snapshot.acceptedOriginRevision() != snapshot.deployment().revision()
                || !Sha256Digests.isSha256Hex(snapshot.exactRevisionScopeSha256())) {
            throw new IllegalArgumentException("Extent source requires its current original exact deployment");
        }
        var proof = Sha256Digests.sha256();
        proof.update("pangrova.lance.managed-blob.stable-source.v1\0".getBytes(StandardCharsets.UTF_8));
        text(proof, snapshot.deployment().catalog());
        text(proof, snapshot.deployment().incarnation());
        number(proof, snapshot.acceptedOriginRevision());
        text(proof, snapshot.tenant());
        text(proof, snapshot.tableId());
        number(proof, snapshot.generation());
        text(proof, snapshot.datasetUri());
        proof.update(snapshot.schemaSha256());
        proof.update(HexFormat.of().parseHex(snapshot.exactRevisionScopeSha256()));
        return proof.digest();
    }

    /** Structural typed extent descriptor and exact accepted source; never an admission decision. */
    public static void requireRoot(LanceBlobExtentRoot root, AcceptedSourceSnapshot snapshot) {
        if (root.getFormatVersion() != 1 || !root.getUnknownFields().asMap().isEmpty()
                || root.getVersion() != snapshot.version() || root.getVersion() < 2
                || !validExtentBounds(root) || !validExtentDigests(root)
                || !MessageDigest.isEqual(root.getSourceScopeSha256().toByteArray(), sourceScope(snapshot))
                || !MessageDigest.isEqual(root.getPublicationIntentSha256().toByteArray(),
                        HexFormat.of().parseHex(snapshot.membershipId()))) {
            throw new IllegalArgumentException("Invalid typed original Blob extent descriptor");
        }
    }

    private static boolean validExtentBounds(LanceBlobExtentRoot root) {
        return root.getRows() > 0 && root.getRows() <= MAX_STRUCTURAL_ROWS
                && root.getDataObjects() > 0 && root.getDataObjects() <= MAX_DATA_OBJECTS
                && root.getDataBytes() > 0 && root.hasBlobFieldId() && root.getBlobFieldId() >= 0
                && root.getPackIndexBytes() > 0 && root.getPackIndexBytes() <= 64 * 1024
                && root.getPackBytes() > root.getPackIndexBytes() && root.getPackBytes() <= MAX_PACK_BYTES;
    }

    private static boolean validExtentDigests(LanceBlobExtentRoot root) {
        return root.getSourceScopeSha256().size() == 32 && root.getPublicationIntentSha256().size() == 32
                && root.getRowRootSha256().size() == 32 && root.getMemberRootSha256().size() == 32
                && root.getPackIndexSha256().size() == 32 && root.getPackSha256().size() == 32
                && (root.getParentPackSha256().isEmpty() || root.getParentPackSha256().size() == 32);
    }

    /** Prevent old manifest-only consumers from interpreting a new accepted root. */
    public static void requireLegacySnapshot(AcceptedSourceSnapshotRef value) {
        if (value.getClosureProfileValue() != 0) {
            throw unsupported();
        }
    }

    /** The legacy complete membership digest never represents an extent-pack root. */
    public static void requireLegacyReceipts(LancePartitionReadReceipts value) {
        if (value.getClosureProfileValue() != 0 || value.hasExtentRoot() || value.hasExtentPack()
                || value.getMemberProofsCount() != 0) {
            throw unsupported();
        }
    }

    static void requireLegacyBlobSelection(LanceBlobSelection value) {
        requireLegacySnapshot(value.getAcceptedSnapshot());
        if (value.getClosureProfileValue() != 0 || value.hasExtentRoot() || value.hasExtentPack()
                || value.getMemberProofsCount() != 0) {
            throw unsupported();
        }
    }

    static void requireLegacyAppend(LanceBlobAppendBase value) {
        requireLegacySnapshot(value.getSnapshot());
        requireLegacyReceipts(value.getReceipts());
        if (value.getClosureProfileValue() != 0 || value.hasExtentRoot() || value.hasExtentPack()) {
            throw unsupported();
        }
    }

    static void requireLegacyStage(LanceBlobStageControlRequest value) {
        if (value.getClosureProfileValue() != 0
                || (value.hasInput() && value.getInput().getClosureProfileValue() != 0)) {
            throw unsupported();
        }
        if (value.hasInput()) {
            if (value.getInput().hasAppendBase()) {
                requireLegacyAppend(value.getInput().getAppendBase());
            }
            var allocation = value.getInput().getAllocation();
            if (allocation.hasRetainedMedia()) {
                requireLegacyBlobSelection(allocation.getRetainedMedia().getSelection());
            }
            if (allocation.hasRetainedFile()) {
                requireLegacySnapshot(allocation.getRetainedFile().getSourceSnapshot());
            }
        }
    }

    static void requireLegacyInventory(LanceBlobStageInventory value) {
        if (value.getClosureProfileValue() != 0 || value.hasProducerExtentRoot()
                || value.getMembersList().stream().anyMatch(member ->
                        member.getRole() == LanceBlobStageInventory.Member.Role.EXTENT_PACK)) {
            throw unsupported();
        }
    }

    static void requireLegacyCandidate(LanceBlobCandidateSelection value) {
        requireLegacyInventory(value.getInventory());
        if (value.getClosureProfileValue() != 0 || value.hasExtentPack()) {
            throw unsupported();
        }
        if (value.hasAppendBase()) {
            requireLegacyAppend(value.getAppendBase());
        }
        if (value.hasRetainedMedia()) {
            requireLegacyBlobSelection(value.getRetainedMedia().getSelection());
        }
        if (value.hasRetainedFile()) {
            requireLegacySnapshot(value.getRetainedFile().getSourceSnapshot());
        }
    }

    static void requireLegacyObservation(LanceBlobCandidateObserveResult value) {
        if (value.getClosureProfileValue() != 0
                || value.getFieldRowsList().stream().anyMatch(row -> row.hasExtentRoot())) {
            throw unsupported();
        }
    }

    private static IllegalArgumentException unsupported() {
        return new IllegalArgumentException("Extent-pack closure profile is not admitted by the original flat reader");
    }

    private static void text(MessageDigest proof, String text) {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        proof.update(ByteBuffer.allocate(4).putInt(bytes.length).array());
        proof.update(bytes);
    }

    private static void number(MessageDigest proof, long value) {
        proof.update(ByteBuffer.allocate(8).putLong(value).array());
    }
}
