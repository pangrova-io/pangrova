package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority.SelectedMembers;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.Hydrated;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.Requirements;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LancePartitionReadReceipts;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.ScanPartitionDetail;

import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Objects;

/**
 * Canonical private retained read transport. The existing exact closure
 * authority hydrates the receipt set. Decoding verifies wire consistency
 * against the format-selected requirements; it is not admission or a new seal.
 */
public final class NativeDatasetReadReceiptCodec {
    private static final HexFormat HEX = HexFormat.of();

    private NativeDatasetReadReceiptCodec() {}

    /** Serialize only the original exact selected cohort, shared by typed index readers. */
    static LancePartitionReadReceipts encodeSelected(AcceptedSourceSnapshot source,
            SelectedMembers selected, List<Required> required) {
        Objects.requireNonNull(selected);
        var closure = selected.closure();
        var scope = new CatalogObjectMembership.Scope(source.exactRevisionScopeSha256(), source.datasetUri());
        var actual = CatalogObjectMembership.verifyExact(scope, required.iterator(), selected.receipts().iterator());
        if (!closure.publication().equals(SourceRetentionIdentity.from(source))
                || !Sha256Digests.equalSha256(actual.digest(scope), selected.selectedMembershipSha256())) {
            throw new IllegalArgumentException("Selected receipt differs from its original accepted authority");
        }
        var wire = LancePartitionReadReceipts.newBuilder()
                .setManifest(NativeDatasetReadReceiptCodec.encodeObject(source.datasetUri(), closure.manifest()))
                .setSelectedMembershipSha256(
                        NativeDatasetReadReceiptCodec.checksum(selected.selectedMembershipSha256()))
                .setCompleteDataObjects(closure.dataObjects())
                .setCompleteMembershipSha256(NativeDatasetReadReceiptCodec.checksum(closure.dataMembershipSha256()));
        selected.receipts().forEach(receipt -> wire.addObjects(
                NativeDatasetReadReceiptCodec.encodeObject(source.datasetUri(), receipt)));
        var result = wire.build();
        NativeDatasetReadReceiptCodec.decodeSelection(result, source, Optional.of(required));
        return result;
    }

    /** Bind exact original selected receipts to an already resolved partition. */
    public static ScanPartitionDetail bind(ScanPartitionDetail partition, Hydrated hydrated) {
        var snapshot = hydrated.snapshot();
        requirePartition(partition, snapshot, hydrated.requirements());
        if (partition.hasExactReadReceipts()) {
            throw new IllegalArgumentException("Partition already carries exact read receipts");
        }
        var selected = hydrated.selected();
        var closure = selected.closure();
        if (closure.dataObjects() == selected.receipts().size()
                && !Sha256Digests.equalSha256(closure.dataMembershipSha256(), selected.selectedMembershipSha256())) {
            throw new IllegalArgumentException("Complete read selection differs from its original seal");
        }
        var wire = LancePartitionReadReceipts.newBuilder()
                .setManifest(encodeObject(snapshot.datasetUri(), closure.manifest()))
                .setSelectedMembershipSha256(checksum(selected.selectedMembershipSha256()))
                .setCompleteDataObjects(closure.dataObjects())
                .setCompleteMembershipSha256(checksum(closure.dataMembershipSha256()));
        for (var receipt : selected.receipts()) {
            wire.addObjects(encodeObject(snapshot.datasetUri(), receipt));
        }
        return partition.toBuilder().setExactReadReceipts(wire).build();
    }

    /** Verified consistency of received data, not evidence of authority to execute. */
    public record SelectedReadReceipts(ExactReceipt manifest, List<ExactReceipt> objects,
            String selectedMembershipSha256, long completeDataObjects, String completeMembershipSha256) {
        public SelectedReadReceipts {
            objects = List.copyOf(objects);
        }
    }

    /** Recheck the outer accepted source, exact format requirements and bounded subset. */
    public static SelectedReadReceipts decode(ScanPartitionDetail partition, Requirements requirements) {
        var snapshot = decodeSnapshot(partition);
        var required = requireFormatRequirements(partition, snapshot, requirements);
        return decodeSelection(partition, snapshot, Optional.of(required));
    }

    /**
     * The authenticated Worker rechecks the original wire evidence before
     * passing it to Native. This proves consistency, never required physical
     * coverage: the SDK must independently derive the selected partition's
     * projection requirements before reading any data carrier.
     */
    public static SelectedReadReceipts decodeOriginalSelection(ScanPartitionDetail partition) {
        return decodeSelection(partition, decodeSnapshot(partition), Optional.empty());
    }

    private static AcceptedSourceSnapshot decodeSnapshot(ScanPartitionDetail partition) {
        if (!partition.hasAcceptedSnapshot() || !partition.hasExactReadReceipts()) {
            throw new IllegalArgumentException("Partition lacks original exact read receipts");
        }
        var reference = partition.getAcceptedSnapshot();
        var snapshot = SourceSnapshotCodec.decode(reference, reference.getCatalog());
        requireSnapshotPartition(partition, snapshot);
        return snapshot;
    }

    private static SelectedReadReceipts decodeSelection(ScanPartitionDetail partition,
            AcceptedSourceSnapshot snapshot, Optional<List<Required>> required) {
        return decodeSelection(partition.getExactReadReceipts(), snapshot, required);
    }

    static SelectedReadReceipts decodeSelection(LancePartitionReadReceipts wire,
            AcceptedSourceSnapshot snapshot, Optional<List<Required>> required) {
        LanceBlobExtentProfile.requireLegacyReceipts(wire);
        if (!wire.getUnknownFields().asMap().isEmpty() || !wire.hasManifest()
                || wire.getObjectsCount() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS
                || wire.getCompleteDataObjects() < wire.getObjectsCount()
                || wire.getCompleteDataObjects() > SourceExactClosureAck.MAX_DATA_OBJECTS) {
            throw new IllegalArgumentException("Invalid bounded selected receipt set");
        }
        if (wire.getPhysicalProjectionCount() != 0) {
            NativeDatasetReadPlanCodec.requireProjection(wire.getPhysicalProjectionList());
        }
        var scope = new CatalogObjectMembership.Scope(snapshot.exactRevisionScopeSha256(), snapshot.datasetUri());
        var manifest = decodeManifest(snapshot, scope, wire.getManifest());
        var objects = decodeObjects(snapshot, manifest, wire.getObjectsList());
        var selected = required.isPresent()
                ? CatalogObjectMembership.verifyExact(scope, required.orElseThrow().iterator(), objects.iterator())
                : CatalogObjectMembership.retained(scope,
                        objects.stream().map(object -> object.toMembershipReceipt(scope)).iterator());
        String selectedDigest = digest(wire.getSelectedMembershipSha256());
        String completeDigest = digest(wire.getCompleteMembershipSha256());
        if (!Sha256Digests.equalSha256(selectedDigest, selected.digest(scope))
                || (wire.getCompleteDataObjects() == objects.size()
                    && !Sha256Digests.equalSha256(selectedDigest, completeDigest))) {
            throw new IllegalArgumentException("Read subset digest differs from its original selected members");
        }
        return new SelectedReadReceipts(manifest, objects, selectedDigest, wire.getCompleteDataObjects(),
                completeDigest);
    }

    private static ExactReceipt decodeManifest(AcceptedSourceSnapshot snapshot,
            CatalogObjectMembership.Scope scope, LanceReadObjectReceipt wire) {
        var manifest = decodeObject(snapshot.datasetUri(), wire);
        var member = manifest.toMembershipReceipt(scope);
        if (!manifest.uri().equals(snapshot.datasetUri() + "/" + snapshot.manifestRelativePath())
                || member.bytes() != snapshot.manifestSize()
                || !Sha256Digests.equalSha256(member.sha256(), HEX.formatHex(snapshot.manifestSha256()))) {
            throw new IllegalArgumentException("Read manifest differs from original accepted snapshot");
        }
        return manifest;
    }

    private static List<ExactReceipt> decodeObjects(AcceptedSourceSnapshot snapshot,
            ExactReceipt manifest, List<LanceReadObjectReceipt> wire) {
        var objects = new ArrayList<ExactReceipt>(wire.size());
        int pathBytes = 0;
        for (var receipt : wire) {
            // The source-relative path has canonical ASCII identity.
            var object = decodeObject(snapshot.datasetUri(), receipt);
            pathBytes = Math.addExact(pathBytes, receipt.getRelativePath().length());
            if (pathBytes > SourceExactClosureAuthority.MAX_SELECTED_PATH_BYTES
                    || object.uri().equals(manifest.uri())) {
                throw new IllegalArgumentException("Selected data receipts exceed their original bounds");
            }
            objects.add(object);
        }
        return objects;
    }

    static void requirePartition(ScanPartitionDetail partition, AcceptedSourceSnapshot snapshot,
            Requirements requirements) {
        requireSnapshotPartition(partition, snapshot);
        requireFormatRequirements(partition, snapshot, requirements);
    }

    private static List<Required> requireFormatRequirements(ScanPartitionDetail partition,
            AcceptedSourceSnapshot snapshot, Requirements requirements) {
        if (partition.getPartitionId() != requirements.partitionId()
                || partition.getPhysicalRows() != requirements.physicalRows()) {
            throw new IllegalArgumentException("Exact read receipts belong to another accepted partition");
        }
        return requirements.required(snapshot);
    }

    private static void requireSnapshotPartition(ScanPartitionDetail partition, AcceptedSourceSnapshot snapshot) {
        var reference = partition.getAcceptedSnapshot();
        if (!partition.getUnknownFields().asMap().isEmpty() || !partition.hasAcceptedSnapshot()
                || snapshot.exactRevisionScopeSha256().isEmpty()
                || !SourceSnapshotCodec.encode(snapshot, reference.getCatalog()).equals(reference)
                || partition.getPartitionId() < 0
                || partition.getPartitionId() >= NativeDatasetReadReceiptPort.PARTITION_ID_LIMIT
                || partition.getPhysicalRows() < 0
                || partition.getPhysicalRows() > NativeDatasetReadReceiptPort.MAX_PARTITION_ROWS
                || !partition.getManifestSha256().equals(reference.getManifestSha256())
                || !partition.getPhysicalSchemaSha256().equals(reference.getPhysicalSchemaSha256())) {
            throw new IllegalArgumentException("Exact read receipts belong to another accepted partition");
        }
    }

    public static LanceReadObjectReceipt encodeObject(String root, ExactReceipt receipt) {
        String prefix = root + "/";
        if (!receipt.uri().startsWith(prefix)) {
            throw new IllegalArgumentException("Read receipt lies outside its original source root");
        }
        String relative = receipt.uri().substring(prefix.length());
        AcceptedSourceSnapshot.requireRelativePath(relative);
        return LanceReadObjectReceipt.newBuilder().setRelativePath(relative)
                .setRevision(ObjectRevisionCodec.encode(receipt.revision()))
                .setContentSha256(checksum(receipt.sha256())).build();
    }

    static ExactReceipt decodeObject(String root, LanceReadObjectReceipt receipt) {
        if (!receipt.getUnknownFields().asMap().isEmpty() || !receipt.hasRevision()) {
            throw new IllegalArgumentException("Read receipt lacks its original exact revision");
        }
        AcceptedSourceSnapshot.requireRelativePath(receipt.getRelativePath());
        return new ExactReceipt(root + "/" + receipt.getRelativePath(),
                ObjectRevisionCodec.decode(receipt.getRevision()), digest(receipt.getContentSha256()));
    }

    static Checksum checksum(String sha256) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(HEX.parseHex(sha256))).build();
    }

    static String digest(Checksum checksum) {
        if (!checksum.getUnknownFields().asMap().isEmpty()
                || checksum.getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || checksum.getDigest().size() != 32) {
            throw new IllegalArgumentException("Exact read receipt requires SHA-256 evidence");
        }
        return HEX.formatHex(checksum.getDigest().toByteArray());
    }
}
