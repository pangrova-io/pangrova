package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;

import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;

/**
 * Original accepted manifest and complete data dependency seal. Only a catalog's original durable
 * acceptance can admit this value as evidence; current provider observations cannot reconstruct it.
 */
public final class AcceptedSourceClosure {
    public enum Profile {
        LEGACY, EXTENT_PACK
    }

    /** The exact typed extent root and its independently retained immutable pack receipt. */
    public record ExtentPack(LanceBlobExtentRoot root, ExactReceipt pack) {
        public ExtentPack {
            Objects.requireNonNull(root);
            Objects.requireNonNull(pack);
        }

        public long dataObjects() { return root.getDataObjects(); }
        public long packBytes() { return root.getPackBytes(); }
        public long packIndexBytes() { return root.getPackIndexBytes(); }
        public String sourceScopeSha256() {
            return HexFormat.of().formatHex(root.getSourceScopeSha256().toByteArray());
        }
        public String packSha256() { return HexFormat.of().formatHex(root.getPackSha256().toByteArray()); }
        public String parentPackSha256() {
            return HexFormat.of().formatHex(root.getParentPackSha256().toByteArray());
        }
    }

    /** Read the original durable seal without exposing admission, cleanup or object enumeration to a plugin. */
    @FunctionalInterface
    public interface Lookup {
        int MAX_SELECTED_MEMBERS = 256;

        Optional<AcceptedSourceClosure> acceptedExactClosure(AcceptedSourceSnapshot reference);
    }

    private final SourceRetentionIdentity publication;
    private final ExactReceipt manifest;
    private final long dataObjects;
    private final String dataMembershipSha256;
    private final ExtentPack extentPack;

    /** The original complete membership stream, unchanged for legacy sources. */
    public AcceptedSourceClosure(SourceRetentionIdentity publication, ExactReceipt manifest,
            long dataObjects, String dataMembershipSha256) {
        this(publication, manifest, dataObjects, dataMembershipSha256, null);
        if (!Sha256Digests.isSha256Hex(dataMembershipSha256)) {
            throw new IllegalArgumentException("Incomplete durable accepted data closure");
        }
    }

    private AcceptedSourceClosure(SourceRetentionIdentity publication, ExactReceipt manifest,
            long dataObjects, String dataMembershipSha256, ExtentPack extentPack) {
        this.publication = Objects.requireNonNull(publication);
        this.manifest = Objects.requireNonNull(manifest);
        this.dataObjects = dataObjects;
        this.dataMembershipSha256 = dataMembershipSha256;
        this.extentPack = extentPack;
        if (dataObjects < 0 || dataObjects > SourceExactClosureAck.MAX_DATA_OBJECTS) {
            throw new IllegalArgumentException("Incomplete durable accepted data closure");
        }
    }

    /**
     * Rehydrate only the new typed seal against the full original accepted snapshot. Shape and exact
     * receipt consistency are checked here; this does not admit a publication or authorize a member read.
     */
    public static AcceptedSourceClosure extentPack(AcceptedSourceSnapshot reference, ExactReceipt manifest,
            LanceBlobExtentRoot root, ExactReceipt pack) {
        Objects.requireNonNull(reference);
        Objects.requireNonNull(manifest);
        Objects.requireNonNull(pack);
        LanceBlobExtentProfile.requireRoot(root, reference);
        var scope = new CatalogObjectMembership.Scope(reference.exactRevisionScopeSha256(), reference.datasetUri());
        var retainedManifest = manifest.toMembershipReceipt(scope);
        var retainedPack = pack.toMembershipReceipt(scope);
        String packSha256 = HexFormat.of().formatHex(root.getPackSha256().toByteArray());
        String packRelativePath = "_pangrova/blob-extents/" + reference.membershipId() + "/" + packSha256 + ".bin";
        AcceptedSourceSnapshot.requireRelativePath(packRelativePath);
        if (!retainedManifest.uri().equals(reference.datasetUri() + "/" + reference.manifestRelativePath())
                || retainedManifest.bytes() != reference.manifestSize()
                || !Sha256Digests.equalSha256(retainedManifest.sha256(),
                        HexFormat.of().formatHex(reference.manifestSha256()))
                || !retainedPack.uri().equals(reference.datasetUri() + "/" + packRelativePath)
                || retainedPack.uri().equals(retainedManifest.uri())
                || retainedPack.bytes() != root.getPackBytes()
                || !Sha256Digests.equalSha256(retainedPack.sha256(), packSha256)) {
            throw new IllegalArgumentException("Extent pack receipt differs from its original accepted publication");
        }
        return new AcceptedSourceClosure(SourceRetentionIdentity.from(reference), manifest, root.getDataObjects(),
                null, new ExtentPack(root, pack));
    }

    public SourceRetentionIdentity publication() { return publication; }
    public ExactReceipt manifest() { return manifest; }
    public long dataObjects() { return dataObjects; }
    public Profile profile() { return extentPack == null ? Profile.LEGACY : Profile.EXTENT_PACK; }

    /** Every old complete-member consumer must fail closed instead of treating a hierarchical root as its digest. */
    public AcceptedSourceClosure requireLegacy() {
        if (profile() != Profile.LEGACY) {
            throw new IllegalArgumentException("Legacy complete membership does not accept an extent pack");
        }
        return this;
    }

    public String dataMembershipSha256() {
        requireLegacy();
        return dataMembershipSha256;
    }

    /** A distinct typed descriptor, never a complete legacy membership digest. */
    public ExtentPack extentPack() {
        if (extentPack == null) {
            throw new IllegalArgumentException("Legacy membership does not carry an extent pack");
        }
        return extentPack;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof AcceptedSourceClosure that
                && publication.equals(that.publication) && manifest.equals(that.manifest)
                && dataObjects == that.dataObjects && Objects.equals(dataMembershipSha256, that.dataMembershipSha256)
                && Objects.equals(extentPack, that.extentPack);
    }

    @Override
    public int hashCode() {
        int hash = publication.hashCode();
        hash = 31 * hash + manifest.hashCode();
        hash = 31 * hash + Long.hashCode(dataObjects);
        hash = 31 * hash + Objects.hashCode(dataMembershipSha256);
        return extentPack == null ? hash : 31 * hash + extentPack.hashCode();
    }

    @Override
    public String toString() {
        if (profile() == Profile.LEGACY) {
            return "AcceptedSourceClosure[publication=" + publication + ", manifest=" + manifest + ", dataObjects="
                    + dataObjects + ", dataMembershipSha256=" + dataMembershipSha256 + "]";
        }
        return "AcceptedSourceClosure[publication=" + publication + ", manifest=" + manifest + ", dataObjects="
                + dataObjects + ", extentPack=" + extentPack + "]";
    }
}
