package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceBlobExtentStageSeal.PriorExtent;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceSourceClosureProfile;

import java.util.Arrays;
import java.util.HexFormat;

/** Reconstructs the accepted original producer and observer evidence from one authenticated catalog cut. */
@Internal
public final class LanceBlobClosureEvidence {
    private static final int MAX_EXTENT_MEMBERS = 259;
    private static final int MAX_INVENTORY_BYTES = 300 * 1024;
    private static final int MAX_OBSERVATION_BYTES = 1024;
    private static final int EXTENT_WIRE = LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK_VALUE;
    private static final HexFormat HEX = HexFormat.of();

    private LanceBlobClosureEvidence() {}

    /** Coordinates owned by the source publication and the independently joined observer. */
    public record Witness(long rows, long dataObjects, Long dataBytes, String sealedSha256, ExactReceipt manifest,
            ExactReceipt pack, int memberCount, ByteString selection, String observer, ByteString request) {}

    public record Extent(AcceptedSourceClosure closure, PriorExtent prior) {}

    private record Header(Witness witness, LanceBlobStageInventory inventory,
            LanceBlobCandidateObserveResult observation, int field) {}

    /** Check one typed parent against the original manifest, independent observer and retained pack. */
    public static Extent extent(AcceptedSourceSnapshot reference, Witness witness, byte[] inventoryBytes,
            byte[] observationBytes) {
        var header = decodeHeader(witness, reference, inventoryBytes, observationBytes);
        var inventory = header.inventory();
        requireExtentShape(header);
        LanceBlobExtentStageSeal.storedInventory(inventory.toByteArray());
        var root = inventory.getProducerExtentRoot();
        requireExtentPack(header, reference);
        var closure = AcceptedSourceClosure.extentPack(reference, witness.manifest(), root, witness.pack());
        return new Extent(closure, new PriorExtent(reference.membershipId(), root.getSourceScopeSha256(),
                reference.version(), root.getRows(), root.getBlobFieldId(), inventory.getSemanticSchemaSha256(),
                root.getDataObjects(), root.getDataBytes(), root.getPackSha256()));
    }

    private static void requireExtentShape(Header header) {
        var inventory = header.inventory();
        var observed = header.observation();
        if (header.witness().dataBytes() == null || header.witness().pack() == null
                || inventory.getClosureProfileValue() != EXTENT_WIRE || !inventory.hasProducerExtentRoot()
                || observed.getClosureProfileValue() != EXTENT_WIRE
                || !observed.getFieldRows(0).hasExtentRoot()
                || !observed.getFieldRows(0).getRowsSha256().isEmpty()
                || inventory.hasProducerSegmentSeal() || inventory.hasProducerTreeSeal()
                || observed.getFieldRows(0).hasSegmentSeal() || observed.getFieldRows(0).hasTreeSeal()
                || inventory.getOriginalInitialInventorySha256().size() != 32
                || inventory.getVerifiedPrefixReceiptsSha256().size() != 32
                || inventory.getProducerExtentRowRootSha256().size() != 32
                || inventory.getMembersCount() < 4 || inventory.getMembersCount() > MAX_EXTENT_MEMBERS) {
            throw invalid();
        }
    }

    private static void requireExtentPack(Header header, AcceptedSourceSnapshot reference) {
        var inventory = header.inventory();
        var observed = header.observation();
        var root = inventory.getProducerExtentRoot();
        var packMember = inventory.getMembers(inventory.getMembersCount() - 1);
        if (packMember.getRole() != LanceBlobStageInventory.Member.Role.EXTENT_PACK
                || !packMember.getUnknownFields().asMap().isEmpty()
                || !packMember.getSha256().equals(root.getPackSha256())
                || !header.witness().pack().uri().equals(reference.datasetUri() + "/" + packMember.getRelativePath())
                || packMember.getSizeBytes() != root.getPackBytes()
                || !root.equals(observed.getFieldRows(0).getExtentRoot())
                || root.getRows() != header.witness().rows() || root.getDataObjects() != header.witness().dataObjects()
                || root.getDataBytes() != header.witness().dataBytes() || root.getBlobFieldId() != header.field()
                || !root.getRowRootSha256().equals(inventory.getProducerExtentRowRootSha256())
                || !Sha256Digests.equalSha256(header.witness().sealedSha256(), header.witness().pack().sha256())) {
            throw invalid();
        }
    }

    public record LegacySchema(int field, ByteString semanticSchema) {}

    /** Validate the original flat publication before the owner looks up its bounded creator receipts. */
    public static LegacySchema legacySchema(AcceptedSourceSnapshot reference, Witness witness, byte[] inventoryBytes,
            byte[] observationBytes, long baseRows) {
        var header = decodeHeader(witness, reference, inventoryBytes, observationBytes);
        var field = LanceBlobStageEvidence.acceptedField(reference, header.inventory().toByteArray());
        requireLegacyShape(header, baseRows, field.rows(), field.id());
        return new LegacySchema(field.id(), header.inventory().getSemanticSchemaSha256());
    }

    private static void requireLegacyShape(Header header, long baseRows, long fieldRows, int fieldId) {
        var inventory = header.inventory();
        var observed = header.observation();
        if (header.witness().dataBytes() != null || header.witness().pack() != null
                || header.witness().dataObjects() <= 0
                || header.witness().dataObjects() > LanceBlobAppendParent.MAX_MEMBERS
                || header.witness().rows() != baseRows || fieldRows != header.witness().rows()
                || fieldId != header.field() || observed.getClosureProfileValue() != 0
                || observed.getFieldRows(0).hasExtentRoot() || observed.getFieldRows(0).getRowsSha256().size() != 32
                || (inventory.hasProducerSegmentSeal()
                        && !inventory.getProducerSegmentSeal().equals(observed.getFieldRows(0).getSegmentSeal()))
                || (inventory.hasProducerTreeSeal()
                        && !inventory.getProducerTreeSeal().equals(observed.getFieldRows(0).getTreeSeal()))) {
            throw invalid();
        }
    }

    private static Header decodeHeader(Witness witness, AcceptedSourceSnapshot reference,
            byte[] rawInventory, byte[] rawObservation) {
        try {
            if (rawInventory == null || rawInventory.length == 0 || rawInventory.length > MAX_INVENTORY_BYTES
                    || rawObservation == null || rawObservation.length == 0
                    || rawObservation.length > MAX_OBSERVATION_BYTES) throw invalid();
            var inventory = LanceBlobStageInventory.parseFrom(rawInventory);
            var observation = LanceBlobCandidateObserveResult.parseFrom(rawObservation);
            requireInventoryIdentity(witness, reference, rawInventory, inventory);
            requireObservationIdentity(witness, rawObservation, inventory, observation);
            return new Header(witness, inventory, observation, inventory.getBlobFieldIds(0));
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Malformed original accepted Blob extent evidence", malformed);
        }
    }

    private static void requireInventoryIdentity(Witness witness, AcceptedSourceSnapshot reference,
            byte[] rawInventory, LanceBlobStageInventory inventory) {
        if (!Arrays.equals(rawInventory, inventory.toByteArray()) || !inventory.getUnknownFields().asMap().isEmpty()
                || inventory.getMembersCount() != witness.memberCount()
                || inventory.getBlobFieldIdsCount() != 1
                || inventory.getBlobFieldIds(0) < 0 || inventory.getVersion() != reference.version()
                || inventory.getRows() != witness.rows()
                || !inventory.getPublicationIntentSha256().equals(
                        ByteString.copyFrom(HEX.parseHex(reference.membershipId())))
                || !inventory.getPhysicalSchemaSha256().equals(ByteString.copyFrom(reference.schemaSha256()))
                || inventory.getSemanticSchemaSha256().size() != 32 || inventory.getInventorySha256().size() != 32) {
            throw invalid();
        }
    }

    private static void requireObservationIdentity(Witness witness, byte[] rawObservation,
            LanceBlobStageInventory inventory, LanceBlobCandidateObserveResult observation) {
        if (!Arrays.equals(rawObservation, observation.toByteArray())
                || !observation.getUnknownFields().asMap().isEmpty()
                || !observation.getSdkJoined()
                || !observation.getInventorySha256().equals(inventory.getInventorySha256())
                || !observation.getPhysicalSchemaSha256().equals(inventory.getPhysicalSchemaSha256())
                || !observation.getSemanticSchemaSha256().equals(inventory.getSemanticSchemaSha256())
                || observation.getRows() != inventory.getRows() || observation.getFieldRowsCount() != 1
                || !observation.getFieldRows(0).getUnknownFields().asMap().isEmpty()
                || !observation.getFieldRows(0).hasFieldId()
                || observation.getFieldRows(0).getFieldId() != inventory.getBlobFieldIds(0)
                || observation.getSelectionSha256().size() != 32
                || !observation.getSelectionSha256().equals(
                        witness.selection())
                || !observation.hasOriginalObserver()
                || !observation.getOriginalObserver().getInvocationId().equals(witness.observer())
                || !observation.getOriginalObserver().getRequestSha256().equals(
                        witness.request())) {
            throw invalid();
        }
    }

    private static IllegalStateException invalid() {
        return new IllegalStateException("Original accepted Blob extent parent evidence is unavailable or differs");
    }
}
