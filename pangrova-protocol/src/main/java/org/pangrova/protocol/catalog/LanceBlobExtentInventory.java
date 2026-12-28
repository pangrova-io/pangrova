package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceBlobCandidateCodec.OriginalObserverCall;
import org.pangrova.protocol.catalog.LanceBlobCandidateCodec.OriginalSelection;
import org.pangrova.protocol.catalog.LanceBlobExtentStageSeal.Initial;
import org.pangrova.protocol.catalog.LanceBlobExtentStageSeal.Origin;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority.ExtentInput;
import org.pangrova.protocol.catalog.LanceBlobStageEvidence.Expected;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceBlobStageInventory;

import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

/** A single authenticated stage inventory or prefix. Only the original elected owner can publish it. */
@Internal
public final class LanceBlobExtentInventory {
    private final LanceBlobStageInventory wire;

    private LanceBlobExtentInventory(LanceBlobStageInventory wire) {
        this.wire = wire;
    }

    public static LanceBlobExtentInventory stored(byte[] raw) {
        return new LanceBlobExtentInventory(LanceBlobExtentStageSeal.storedInventory(raw));
    }

    public static LanceBlobExtentInventory initial(Initial initial) {
        return new LanceBlobExtentInventory(initial.inventory());
    }

    public static LanceBlobExtentInventory selected(OriginalSelection selected) {
        return new LanceBlobExtentInventory(selected.wireSelection().getInventory());
    }

    public static LanceBlobExtentInventory finish(SourcePublicationReservation reservation, Expected expected,
            Initial initial, Origin prior, List<ExactReceipt> verified, byte[] raw) {
        return new LanceBlobExtentInventory(LanceBlobExtentStageSeal.finalInventory(
                reservation, expected, initial, prior, verified, raw));
    }

    public static LanceBlobStageAuthority.ExtentPrefix prefix(Initial initial, List<ExactReceipt> verified,
            Optional<LanceBlobExtentInventory> terminal) {
        return new LanceBlobStageAuthority.ExtentPrefix(initial, verified,
                terminal.map(LanceBlobExtentInventory::inventory));
    }

    public byte[] encoded() { return wire.toByteArray(); }

    public boolean terminal() { return wire.hasProducerExtentRoot(); }
    public int memberCount() { return wire.getMembersCount(); }
    public long version() { return wire.getVersion(); }
    public LanceBlobStageInventory inventory() { return wire; }

    public LanceBlobStageEvidence.MemberSummary member(int ordinal) {
        return LanceBlobStageEvidence.MemberSummary.of(wire.getMembers(ordinal));
    }

    public ExactObjectRevision.Target target(SourcePublicationReservation reservation, int ordinal) {
        return LanceBlobStageMemberCodec.target(reservation.base().datasetUri(),
                reservation.exactRevisionScopeSha256(), wire.getMembers(ordinal));
    }

    /** Check that the inventory belongs to the elected input and preserves external references. */
    public void requireElected(SourcePublicationReservation reservation, ExtentInput input) {
        if (wire.getRows() != Math.addExact(reservation.base().rows(), input.request().rows())) {
            throw new IllegalArgumentException("Extent stage rows differ from the original elected input");
        }
        var allocation = input.request().wireRequest().getAllocation();
        if (allocation.hasRetainedMedia() && allocation.getRetainedMedia().getExternalReference()
                && wire.getMembersList().stream().anyMatch(member ->
                        member.getRole() == LanceBlobStageInventory.Member.Role.MEDIA)) {
            throw new IllegalArgumentException("Original external media must not issue a newly copied member");
        }
    }

    public record Seal(long dataObjects, long dataBytes, String packSha256) {}

    /** Validate the root against the accepted candidate before projecting cumulative seal totals. */
    public Seal requireSeal(AcceptedSourceSnapshot candidate, boolean genesis) {
        var root = wire.getProducerExtentRoot();
        LanceBlobExtentProfile.requireRoot(root, candidate);
        if (genesis && (root.getVersion() != 1 || !root.getParentPackSha256().isEmpty())) {
            throw new IllegalArgumentException("Original extent CREATE cannot inherit a pack");
        }
        return new Seal(root.getDataObjects(), root.getDataBytes(), HexFormat.of().formatHex(
                root.getPackSha256().toByteArray()));
    }

    /** Derive the original observer selection from the elected CREATE or APPEND and retained versions. */
    public OriginalSelection selection(SourcePublicationReservation reservation, ExtentInput input,
            long metadataBytes, byte[] proof, List<ExactReceipt> receipts) {
        if (input.origin() instanceof LanceBlobExtentStageSeal.Genesis) {
            return LanceBlobCandidateCodec.extentSelection(reservation.base().datasetUri(), wire,
                    input.request().wireRequest().getCreateReservation(), metadataBytes,
                    proof, receipts);
        }
        var allocation = input.request().wireRequest().getAllocation();
        var file = allocation.hasRetainedFile() ? Optional.of(allocation.getRetainedFile())
                : Optional.<org.pangrova.protocol.v2.OriginalArrowRetainedFileInput>empty();
        var media = allocation.hasRetainedMedia() ? Optional.of(allocation.getRetainedMedia())
                : Optional.<org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput>empty();
        return LanceBlobCandidateCodec.extentSelection(reservation.base().datasetUri(), wire,
                input.request().wireRequest().getAppendBase(), metadataBytes, proof,
                receipts, media, file);
    }

    /** Recheck the independent observer against the immutable original selection and its exact invocation. */
    public static final class Observation {
        private final LanceBlobCandidateObserveResult result;

        private Observation(OriginalSelection selected, byte[] raw) {
            result = LanceBlobCandidateCodec.requireOriginalResult(selected, raw);
        }

        public static Observation reopen(OriginalSelection selected, SourcePrepareInvocation observer, byte[] raw) {
            var proof = new Observation(selected, raw);
            LanceBlobCandidateCodec.requireStoredObserver(observer, proof.result);
            return proof;
        }

        public static Observation observe(OriginalSelection selected, SourcePrepareInvocation observer,
                OriginalObserverCall call, byte[] raw) {
            var proof = new Observation(selected, raw);
            LanceBlobCandidateCodec.requireResult(call.issue(observer), proof.result);
            return proof;
        }

        public long rows() { return result.getRows(); }
        public byte[] selectionSha256() { return result.getSelectionSha256().toByteArray(); }
        public byte[] sha256() { return Sha256Digests.sha256().digest(result.toByteArray()); }
        public LanceBlobCandidateObserveResult result() { return result; }
    }
}
