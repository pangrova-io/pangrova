package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.LanceBlobRetention.Claim;
import org.pangrova.protocol.catalog.LanceBlobRetention.Member;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.protocol.v2.LanceBlobStageInventory;

/** Exact evidence for an aborted pack. The caller still holds the original reclaim claim and source lock. */
@Internal
public final class LanceBlobAbortedPack {
    private LanceBlobAbortedPack() {}

    public record Witness(ExactObjectRevision revision, String sha256, long version, ByteString selection,
            String observer, ByteString request) {}

    /** Verify the exact aborted pack, storage version and independent observation before reclamation. */
    public static void require(AcceptedSourceSnapshot current, Claim claim, Member member,
            Witness witness, byte[] rawInventory, byte[] rawObservation) {
        var inventory = LanceBlobExtentStageSeal.storedInventory(rawInventory);
        var root = inventory.getProducerExtentRoot();
        var pack = inventory.getMembers(inventory.getMembersCount() - 1);
        final LanceBlobCandidateObserveResult observed;
        try {
            observed = LanceBlobCandidateObserveResult.parseFrom(rawObservation);
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw invalid();
        }
        requireExactPack(current, claim, member, inventory, root, pack, witness);
        requireObservation(inventory, root, observed, witness);
    }

    private static void requireExactPack(AcceptedSourceSnapshot current, Claim claim, Member member,
            LanceBlobStageInventory inventory, LanceBlobExtentRoot root, LanceBlobStageInventory.Member pack,
            Witness witness) {
        var sourceScope = ByteString.copyFrom(LanceBlobExtentProfile.sourceScope(current));
        if (!member.revision().equals(witness.revision()) || !member.sha256().equals(witness.sha256())
                || !inventory.hasProducerExtentRoot()
                || pack.getRole() != LanceBlobStageInventory.Member.Role.EXTENT_PACK
                || !root.getSourceScopeSha256().equals(sourceScope)
                || !root.getPublicationIntentSha256().equals(ByteString.fromHex(claim.fingerprint()))
                || root.getVersion() != witness.version()
                || !pack.getRelativePath().equals(member.path()) || pack.getSizeBytes() != root.getPackBytes()
                || pack.getSizeBytes() != member.revision().sizeBytes()
                || !root.getPackSha256().equals(ByteString.fromHex(member.sha256()))
                || !pack.getSha256().equals(root.getPackSha256())) {
            throw invalid();
        }
    }

    private static void requireObservation(LanceBlobStageInventory inventory, LanceBlobExtentRoot root,
            LanceBlobCandidateObserveResult observed, Witness witness) {
        if (!observed.getSdkJoined() || observed.getClosureProfileValue() != 2
                || !observed.getInventorySha256().equals(inventory.getInventorySha256())
                || !observed.getSelectionSha256().equals(witness.selection())
                || !observed.hasOriginalObserver()
                || !observed.getOriginalObserver().getInvocationId().equals(
                        witness.observer())
                || !observed.getOriginalObserver().getRequestSha256().equals(witness.request())
                || observed.getRows() != root.getRows()
                || !observed.getPhysicalSchemaSha256().equals(inventory.getPhysicalSchemaSha256())
                || !observed.getSemanticSchemaSha256().equals(inventory.getSemanticSchemaSha256())
                || observed.getFieldRowsCount() != 1
                || observed.getFieldRows(0).getFieldId() != root.getBlobFieldId()
                || !observed.getFieldRows(0).hasExtentRoot()
                || !observed.getFieldRows(0).getExtentRoot().equals(root)) {
            throw invalid();
        }
    }

    private static SecurityException invalid() {
        return new SecurityException("Aborted extent pack lacks its exact original unreferenced receipt");
    }
}
