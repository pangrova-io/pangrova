package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.Hydrated;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.Requirements;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LancePartitionReadReceipts;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.ScanPartitionDetail;

import java.util.HexFormat;
import java.util.List;

/**
 * Canonical private retained read transport. The existing exact closure
 * authority hydrates the receipt set. Decoding verifies wire consistency
 * against the format-selected requirements; it is not admission or a new seal.
 */
public final class NativeDatasetReadReceiptCodec {
    private static final HexFormat HEX = HexFormat.of();

    private NativeDatasetReadReceiptCodec() {}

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

    /** Recheck the outer accepted source, exact requirements and bounded subset. */
    public static SelectedReadReceipts decode(ScanPartitionDetail partition, Requirements requirements) {
        if (!partition.hasAcceptedSnapshot() || !partition.hasExactReadReceipts()) {
            throw new IllegalArgumentException("Partition lacks original exact read receipts");
        }
        var reference = partition.getAcceptedSnapshot();
        var snapshot = SourceSnapshotCodec.decode(reference, reference.getCatalog());
        requirePartition(partition, snapshot, requirements);
        var wire = partition.getExactReadReceipts();
        if (!wire.getUnknownFields().asMap().isEmpty() || !wire.hasManifest()
                || wire.getObjectsCount() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS
                || wire.getCompleteDataObjects() < wire.getObjectsCount()
                || wire.getCompleteDataObjects() > SourceExactClosureAck.MAX_DATA_OBJECTS) {
            throw new IllegalArgumentException("Invalid bounded selected receipt set");
        }
        var scope = new CatalogObjectMembership.Scope(snapshot.exactRevisionScopeSha256(), snapshot.datasetUri());
        var manifest = decodeObject(snapshot.datasetUri(), wire.getManifest());
        var member = manifest.toMembershipReceipt(scope);
        if (!manifest.uri().equals(snapshot.datasetUri() + "/" + snapshot.manifestRelativePath())
                || member.bytes() != snapshot.manifestSize()
                || !Sha256Digests.equalSha256(member.sha256(), requirements.publication().manifestSha256())) {
            throw new IllegalArgumentException("Read manifest differs from original accepted snapshot");
        }
        var objects = wire.getObjectsList().stream()
                .map(receipt -> decodeObject(snapshot.datasetUri(), receipt)).toList();
        var required = requirements.required(snapshot);
        var selected = CatalogObjectMembership.verifyExact(scope, required.iterator(), objects.iterator());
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

    static void requirePartition(ScanPartitionDetail partition, AcceptedSourceSnapshot snapshot,
            Requirements requirements) {
        var reference = partition.getAcceptedSnapshot();
        if (!partition.getUnknownFields().asMap().isEmpty() || !partition.hasAcceptedSnapshot()
                || !SourceSnapshotCodec.encode(snapshot, reference.getCatalog()).equals(reference)
                || partition.getPartitionId() != requirements.partitionId()
                || partition.getPhysicalRows() != requirements.physicalRows()
                || !partition.getManifestSha256().equals(reference.getManifestSha256())
                || !partition.getPhysicalSchemaSha256().equals(reference.getPhysicalSchemaSha256())) {
            throw new IllegalArgumentException("Exact read receipts belong to another accepted partition");
        }
        requirements.required(snapshot);
    }

    private static LanceReadObjectReceipt encodeObject(String root, ExactReceipt receipt) {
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

    private static ExactReceipt decodeObject(String root, LanceReadObjectReceipt receipt) {
        if (!receipt.getUnknownFields().asMap().isEmpty() || !receipt.hasRevision()) {
            throw new IllegalArgumentException("Read receipt lacks its original exact revision");
        }
        AcceptedSourceSnapshot.requireRelativePath(receipt.getRelativePath());
        return new ExactReceipt(root + "/" + receipt.getRelativePath(),
                ObjectRevisionCodec.decode(receipt.getRevision()), digest(receipt.getContentSha256()));
    }

    private static Checksum checksum(String sha256) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(HEX.parseHex(sha256))).build();
    }

    private static String digest(Checksum checksum) {
        if (!checksum.getUnknownFields().asMap().isEmpty()
                || checksum.getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || checksum.getDigest().size() != 32) {
            throw new IllegalArgumentException("Exact read receipt requires SHA-256 evidence");
        }
        return HEX.formatHex(checksum.getDigest().toByteArray());
    }
}
