package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceBlobExtentPackReference;
import org.pangrova.protocol.v2.LanceBlobExtentPriorNeed;
import org.pangrova.protocol.v2.LanceBlobMemberProof;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/** Bounded, owner-independent identity checks for an already pinned extent. No storage access or grants. */
@Internal
public final class LanceBlobExtentLookup {
    private LanceBlobExtentLookup() {}

    /** A selected creator row to look up in the same source transaction. */
    public record Creator(String path, String fingerprint, long version, String role) {}

    public record Proofs(List<LanceBlobMemberProof> values) {
        public Proofs {
            values = List.copyOf(values);
        }

        public int size() { return values.size(); }

        /** Validate a proof and expose its original creator coordinates to the transactional lookup. */
        public Creator creator(AcceptedSourceSnapshot reference, int index) {
            var proof = values.get(index);
            LanceBlobMemberProofVerifier.requireShape(reference, proof);
            return new Creator(proof.getRelativePath(), HexFormat.of().formatHex(
                    proof.getCreatedIntentSha256().toByteArray()), proof.getCreatedVersion(),
                    proof.getRole() == 3 ? "DATA" : "MEDIA");
        }

        public SourceExactClosureAuthority.ExtentSelectedMembers select(
                SourceExactClosureAuthority.ExtentReadSnapshot held, List<ExactReceipt> receipts) {
            return new SourceExactClosureAuthority.ExtentSelectedMembers(held, values, receipts);
        }

        /** Compare the original ordered receipts to each proof in the same retained closure. */
        public Receipts verify(AcceptedSourceSnapshot reference, AcceptedSourceClosure closure,
                List<ExactReceipt> receipts) {
            var root = closure.extentPack().root();
            if (receipts.size() != values.size()) throw invalid();
            var result = new ArrayList<LanceReadObjectReceipt>(values.size());
            for (int i = 0; i < values.size(); i++) {
                result.add(LanceBlobMemberProofVerifier.requireExact(reference, root, values.get(i), receipts.get(i)));
            }
            return new Receipts(result);
        }
    }

    public record Receipts(List<LanceReadObjectReceipt> values) {
        public Receipts {
            values = List.copyOf(values);
        }
    }

    /** Catalog identity remains exact, including the deployment revision and configuration fingerprint. */
    public record Catalog(CatalogExecutionBinding binding) {
        public Catalog {
            Objects.requireNonNull(binding);
        }

        public LanceBlobExtentSuccessorParent successor(AcceptedSourceSnapshot reference,
                AcceptedSourceClosure closure, ByteString semanticSchema) {
            return LanceBlobExtentSuccessorParent.original(reference, closure, semanticSchema, binding);
        }
    }

    public record Link(Catalog catalog, long version, String receiptSha256, long offset, int length,
            String pageSha256) {
        public Link {
            Objects.requireNonNull(catalog);
        }

        /** Bind an authenticated page request to its original catalog without granting storage access. */
        public static Link reached(CatalogExecutionBinding catalog, LanceBlobExtentPriorNeed need) {
            if (!need.getUnknownFields().asMap().isEmpty() || need.getReceiptSha256().size() != 32
                    || need.getPageSha256().size() != 32) {
                throw new IllegalArgumentException("Invalid original extent ancestor link");
            }
            var hex = HexFormat.of();
            return new Link(new Catalog(catalog), need.getVersion(),
                    hex.formatHex(need.getReceiptSha256().toByteArray()), need.getOffset(), need.getLength(),
                    hex.formatHex(need.getPageSha256().toByteArray()));
        }
    }

    public record Ancestor(AcceptedSourceSnapshot reference, AcceptedSourceClosure closure,
            LanceReadObjectReceipt receipt) {
        public LanceBlobExtentPackReference bind(Catalog catalog) {
            return LanceBlobExtentPackReference.newBuilder()
                    .setSnapshot(SourceSnapshotCodec.encodeExtent(reference, catalog.binding()))
                    .setRoot(closure.extentPack().root()).setPack(receipt).build();
        }
    }

    public static void requireParent(AcceptedSourceClosure closure) {
        if (closure.extentPack().root().getParentPackSha256().isEmpty()) throw invalid();
    }

    /** The Native consumer still verifies the page digest and reachability from its current root. */
    public static Ancestor ancestor(AcceptedSourceSnapshot current, AcceptedSourceClosure held,
            AcceptedSourceSnapshot ancestor, AcceptedSourceClosure accepted, String receiptSha256,
            long offset, int length) {
        var currentRoot = held.extentPack().root();
        var root = accepted.extentPack().root();
        if (!root.getSourceScopeSha256().equals(currentRoot.getSourceScopeSha256())
                || !Arrays.equals(LanceBlobExtentProfile.sourceScope(current),
                        LanceBlobExtentProfile.sourceScope(ancestor))
                || (ancestor.version() == current.version() - 1
                        && !root.getPackSha256().equals(currentRoot.getParentPackSha256()))
                || offset < root.getPackIndexBytes() || offset > root.getPackBytes()
                || length > root.getPackBytes() - offset) {
            throw invalid();
        }
        var wire = packReceipt(ancestor, accepted.extentPack().pack());
        if (!Sha256Digests.equalSha256(Sha256Digests.sha256Hex(wire.toByteArray()), receiptSha256)) {
            throw invalid();
        }
        return new Ancestor(ancestor, accepted, wire);
    }

    private static LanceReadObjectReceipt packReceipt(AcceptedSourceSnapshot reference, ExactReceipt pack) {
        return LanceReadObjectReceipt.newBuilder()
                .setRelativePath(pack.uri().substring(reference.datasetUri().length() + 1))
                .setRevision(ObjectRevisionCodec.encode(pack.revision()))
                .setContentSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.fromHex(pack.sha256()))).build();
    }

    private static IllegalStateException invalid() {
        return new IllegalStateException("Original accepted ancestor extent pack or range differs");
    }
}
