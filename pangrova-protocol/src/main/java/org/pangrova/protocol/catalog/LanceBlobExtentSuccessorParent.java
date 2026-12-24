package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.catalog.LanceBlobExtentStageSeal.PriorExtent;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceBlobAppendBase;
import org.pangrova.protocol.v2.LancePartitionReadReceipts;
import org.pangrova.protocol.v2.LanceSourceClosureProfile;

import java.util.Objects;

/**
 * A bounded typed accepted parent for an extent-to-extent APPEND. The original
 * owner must provide the independently accepted parent; this is not a grant.
 * No complete legacy membership roster or legacy row digest is carried.
 */
public final class LanceBlobExtentSuccessorParent {
    private static final LanceSourceClosureProfile PROFILE =
            LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK;

    private final AcceptedSourceSnapshot snapshot;
    private final AcceptedSourceClosure closure;
    private final LanceBlobAppendBase wire;

    private LanceBlobExtentSuccessorParent(AcceptedSourceSnapshot snapshot, AcceptedSourceClosure closure,
            LanceBlobAppendBase wire) {
        this.snapshot = snapshot;
        this.closure = closure;
        this.wire = wire;
    }

    /** The original current accepted extent rehydrated by the same durable authority. */
    public static LanceBlobExtentSuccessorParent original(AcceptedSourceSnapshot snapshot,
            AcceptedSourceClosure closure, ByteString semanticSchema, CatalogExecutionBinding catalog) {
        Objects.requireNonNull(closure);
        if (closure.profile() != AcceptedSourceClosure.Profile.EXTENT_PACK
                || !closure.publication().equals(SourceRetentionIdentity.from(snapshot))
                || semanticSchema == null || semanticSchema.size() != 32) {
            throw invalid();
        }
        var extent = closure.extentPack();
        var validated = AcceptedSourceClosure.extentPack(snapshot, closure.manifest(), extent.root(), extent.pack());
        var wire = LanceBlobAppendBase.newBuilder()
                .setClosureProfile(PROFILE).setSnapshot(SourceSnapshotCodec.encodeExtent(snapshot, catalog))
                .setReceipts(LancePartitionReadReceipts.newBuilder().setClosureProfile(PROFILE)
                        .setManifest(NativeDatasetReadReceiptCodec.encodeObject(
                                snapshot.datasetUri(), closure.manifest())))
                .setExtentRoot(extent.root())
                .setExtentPack(NativeDatasetReadReceiptCodec.encodeObject(snapshot.datasetUri(), extent.pack()))
                .setRows(extent.root().getRows()).setBlobFieldId(extent.root().getBlobFieldId())
                .setSemanticSchemaSha256(semanticSchema).build();
        return new LanceBlobExtentSuccessorParent(snapshot, validated, wire);
    }

    /** Worker-side structural verification of the same typed parent; no legacy fallback. */
    public static LanceBlobExtentSuccessorParent decode(LanceBlobAppendBase wire, CatalogExecutionBinding catalog,
            String datasetUri, String scope) {
        if (wire.getClosureProfile() != PROFILE || !wire.getUnknownFields().asMap().isEmpty()
                || !wire.hasSnapshot() || !wire.hasReceipts() || !wire.hasExtentRoot() || !wire.hasExtentPack()) {
            throw invalid();
        }
        var snapshot = SourceSnapshotCodec.decodeExtent(wire.getSnapshot(), catalog);
        if (!snapshot.datasetUri().equals(datasetUri) || !snapshot.exactRevisionScopeSha256().equals(scope)
                || wire.getReceipts().getClosureProfile() != PROFILE || !wire.getReceipts().hasManifest()) {
            throw invalid();
        }
        var manifest = NativeDatasetReadReceiptCodec.decodeObject(datasetUri, wire.getReceipts().getManifest());
        var pack = NativeDatasetReadReceiptCodec.decodeObject(datasetUri, wire.getExtentPack());
        var closure = AcceptedSourceClosure.extentPack(snapshot, manifest, wire.getExtentRoot(), pack);
        var result = original(snapshot, closure, wire.getSemanticSchemaSha256(), catalog);
        // All duplicated or legacy fields (including unknown nested fields, member proofs,
        // stale rows/field, original membership digest or a second root) are rejected.
        if (!result.wire().equals(wire)) throw invalid();
        return result;
    }

    public AcceptedSourceSnapshot snapshot() { return snapshot; }

    public AcceptedSourceClosure closure() { return closure; }

    public LanceBlobAppendBase wire() { return wire; }

    public long rows() { return wire.getRows(); }

    /** The producer's existing two-phase stage seal consumes the same original typed cumulative totals. */
    public PriorExtent prior() {
        var root = closure.extentPack().root();
        return new PriorExtent(snapshot.membershipId(), root.getSourceScopeSha256(), snapshot.version(),
                root.getRows(), root.getBlobFieldId(), wire.getSemanticSchemaSha256(), root.getDataObjects(),
                root.getDataBytes(), root.getPackSha256());
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Original typed extent APPEND parent differs from its accepted seal");
    }
}
