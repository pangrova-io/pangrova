package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceBlobAppendBase;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.LancePartitionReadReceipts;
import org.pangrova.protocol.v2.WriteOutputBinding;

import java.security.MessageDigest;
import java.util.List;
import java.util.Optional;

/** Immutable parent of a private, exact managed Blob APPEND. No new read or write authority. */
public final class LanceBlobAppendParent {
    public static final int MAX_ROWS = 4096;
    public static final int MAX_MEMBERS = 256;

    private final LanceBlobAppendBase wire;
    private final AcceptedSourceSnapshot snapshot;
    private final NativeDatasetReadReceiptCodec.SelectedReadReceipts receipts;

    private LanceBlobAppendParent(LanceBlobAppendBase wire, AcceptedSourceSnapshot snapshot,
            NativeDatasetReadReceiptCodec.SelectedReadReceipts receipts) {
        this.wire = wire;
        this.snapshot = snapshot;
        this.receipts = receipts;
    }

    public LanceBlobAppendBase wire() { return wire; }

    public AcceptedSourceSnapshot snapshot() { return snapshot; }

    public long rows() { return wire.getRows(); }

    public List<ExactReceipt> members() { return receipts.objects(); }

    public long memberBytes() {
        return members().stream().mapToLong(member -> member.revision().sizeBytes()).reduce(0L, Math::addExact);
    }

    /** Rebuild only from the prior original durable V289 inventory, observation and accepted seal. */
    public static LanceBlobAppendParent original(SourcePublicationReservation reservation,
            AcceptedSourceClosure closure, List<ExactReceipt> members, byte[] originalBinding,
            byte[] originalInventory, byte[] originalObservation) {
        return original(reservation, closure, members, originalBinding, originalInventory, originalObservation,
                Optional.empty());
    }

    /** Rebuild the original accepted parent, including its separately retained version metadata when present. */
    public static LanceBlobAppendParent original(SourcePublicationReservation reservation,
            AcceptedSourceClosure closure, List<ExactReceipt> members, byte[] originalBinding,
            byte[] originalInventory, byte[] originalObservation, Optional<ExactReceipt> segmentManifest) {
        var accepted = reservation.baseSnapshot().orElseThrow();
        if (!SourceRetentionIdentity.from(accepted).equals(closure.publication())
                || reservation.base().version() != accepted.version()
                || closure.dataObjects() != members.size()) {
            throw new IllegalArgumentException("Blob APPEND parent differs from its original accepted closure");
        }
        try {
            var output = WriteOutputBinding.parseFrom(originalBinding);
            if (!output.hasLance() || !MessageDigest.isEqual(originalBinding, output.toByteArray())) {
                throw new IllegalArgumentException("Blob APPEND lacks its original canonical binding");
            }
            var binding = output.getLance();
            var catalog = binding.getCatalog();
            var snapshot = SourceSnapshotCodec.encode(accepted, catalog);
            if (binding.getOperation() != LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND
                    || binding.getExpectedReadVersion() != accepted.version()
                    || !binding.hasBaseSnapshot() || !binding.getBaseSnapshot().equals(snapshot)) {
                throw new IllegalArgumentException("Blob APPEND parent differs from original write binding");
            }
            var inventory = LanceBlobStageInventory.parseFrom(originalInventory);
            var observation = LanceBlobCandidateObserveResult.parseFrom(originalObservation);
            if (!MessageDigest.isEqual(originalInventory, inventory.toByteArray())
                    || !MessageDigest.isEqual(originalObservation, observation.toByteArray())
                    || !inventory.getUnknownFields().asMap().isEmpty()
                    || !observation.getUnknownFields().asMap().isEmpty()
                    || !observation.getSdkJoined()
                    || inventory.getVersion() != accepted.version()
                    || !inventory.getPublicationIntentSha256().equals(ByteString.copyFrom(
                            java.util.HexFormat.of().parseHex(accepted.membershipId())))
                    || inventory.getRows() != reservation.base().rows()
                    || observation.getRows() != inventory.getRows()
                    || observation.getSelectionSha256().size() != 32
                    || !observation.getInventorySha256().equals(inventory.getInventorySha256())
                    || !observation.getSemanticSchemaSha256().equals(inventory.getSemanticSchemaSha256())
                    || !observation.getPhysicalSchemaSha256().equals(inventory.getPhysicalSchemaSha256())
                    || !inventory.getPhysicalSchemaSha256().equals(ByteString.copyFrom(accepted.schemaSha256()))) {
                throw new IllegalArgumentException("Blob APPEND requires the original observed V289 parent");
            }
            LanceBlobCandidateCodec.requireOriginalFieldRows(inventory, observation);
            var retained = LancePartitionReadReceipts.newBuilder()
                    .setManifest(NativeDatasetReadReceiptCodec.encodeObject(accepted.datasetUri(), closure.manifest()))
                    .setSelectedMembershipSha256(NativeDatasetReadReceiptCodec.checksum(
                            closure.dataMembershipSha256()))
                    .setCompleteMembershipSha256(NativeDatasetReadReceiptCodec.checksum(
                            closure.dataMembershipSha256())).setCompleteDataObjects(closure.dataObjects());
            for (var member : members) {
                retained.addObjects(NativeDatasetReadReceiptCodec.encodeObject(accepted.datasetUri(), member));
            }
            var wire = LanceBlobAppendBase.newBuilder().setSnapshot(snapshot).setReceipts(retained)
                    .setRows(inventory.getRows()).setSemanticSchemaSha256(inventory.getSemanticSchemaSha256())
                    .setBlobFieldId(inventory.getBlobFieldIds(0))
                    .setFieldRowsSha256(observation.getFieldRows(0).getRowsSha256());
            if (observation.getFieldRows(0).hasSegmentSeal()) {
                wire.setFieldSegmentSeal(observation.getFieldRows(0).getSegmentSeal());
            }
            if (observation.getFieldRows(0).hasTreeSeal()) {
                if (segmentManifest.isEmpty()) {
                    throw new IllegalArgumentException(
                            "Blob parent tree proof requires its original V2 metadata receipt");
                }
                wire.setFieldTreeSeal(observation.getFieldRows(0).getTreeSeal());
            }
            var segmentMembers = inventory.getMembersList().stream()
                    .filter(member -> member.getRole() == LanceBlobStageInventory.Member.Role.SEGMENT_MANIFEST)
                    .toList();
            if (segmentMembers.size() != (segmentManifest.isPresent() ? 1 : 0)) {
                throw new IllegalArgumentException("Original retained Blob segment manifest receipt is missing");
            }
            if (segmentManifest.isPresent()) {
                var receipt = segmentManifest.orElseThrow();
                var member = segmentMembers.get(0);
                if (!inventory.hasProducerSegmentSeal()
                        || !receipt.uri().equals(accepted.datasetUri() + "/" + member.getRelativePath())
                        || receipt.revision().sizeBytes() != member.getSizeBytes()
                        || !MessageDigest.isEqual(java.util.HexFormat.of().parseHex(receipt.sha256()),
                                member.getSha256().toByteArray())) {
                    throw new IllegalArgumentException("Blob parent segment manifest differs from the original member");
                }
                wire.setSegmentManifest(NativeDatasetReadReceiptCodec.encodeObject(accepted.datasetUri(), receipt));
            }
            return decode(wire.build(), catalog, accepted.datasetUri(), accepted.exactRevisionScopeSha256());
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original Blob APPEND parent", malformed);
        }
    }

    /** Pure canonical original same-source private OSS APPEND allocation; no new read grant. */
    public static boolean isOriginalOssAppend(byte[] writeBinding) {
        try {
            var output = WriteOutputBinding.parseFrom(writeBinding);
            if (!MessageDigest.isEqual(writeBinding, output.toByteArray())
                    || !output.getUnknownFields().asMap().isEmpty() || !output.hasLance()) return false;
            var lance = output.getLance();
            if (!lance.getDatasetUri().startsWith("oss://") || !lance.getUnknownFields().asMap().isEmpty()
                    || !lance.hasOriginalInputAllocation()
                    || lance.hasOriginalInputTask() || lance.hasOrdinaryFile()
                    || lance.getOriginalInputAllocation().hasRetainedFile()
                    || lance.getOperation() != LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND
                    || lance.getExpectedReadVersion() <= 0 || !lance.hasBaseSnapshot()) return false;
            if (lance.getOriginalInputAllocation().hasRetainedMedia()) {
                NativeLanceBlobCodec.requireOriginalInput(lance.getOriginalInputAllocation().getRetainedMedia(), lance);
            }
            var accepted = SourceSnapshotCodec.decode(lance.getBaseSnapshot(), lance.getCatalog());
            return accepted.datasetUri().equals(lance.getDatasetUri())
                    && accepted.version() == lance.getExpectedReadVersion()
                    && accepted.exactRevisionScopeSha256().length() == 64
                    && MessageDigest.isEqual(accepted.schemaSha256(), lance.getSchemaFenceSha256()
                            .getDigest().toByteArray());
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original Lance write binding", malformed);
        }
    }

    /** Revalidate the exact canonical parent; the caller must already hold the original authority. */
    public static LanceBlobAppendParent decode(LanceBlobAppendBase wire, CatalogExecutionBinding catalog,
            String datasetUri, String scopeSha256) {
        LanceBlobExtentProfile.requireLegacyAppend(wire);
        if (!wire.getUnknownFields().asMap().isEmpty() || !wire.hasSnapshot() || !wire.hasReceipts()
                || wire.getRows() <= 0 || wire.getRows() >= MAX_ROWS || !wire.hasBlobFieldId()
                || wire.getBlobFieldId() < 0 || wire.getSemanticSchemaSha256().size() != 32
                || wire.getFieldRowsSha256().size() != 32
                || wire.getReceipts().getPhysicalProjectionCount() != 0
                || wire.getReceipts().getObjectsCount() <= 0
                || wire.getReceipts().getObjectsCount() >= MAX_MEMBERS) {
            throw new IllegalArgumentException("Invalid bounded managed Blob APPEND parent");
        }
        if (wire.hasFieldSegmentSeal()) {
            LanceBlobCandidateCodec.requireSegmentSeal(wire.getRows(), wire.getFieldSegmentSeal());
        }
        if (wire.hasFieldTreeSeal()) {
            LanceBlobCandidateCodec.requireTreeSeal(wire.getRows(), wire.getFieldTreeSeal());
            if (!wire.hasFieldSegmentSeal() || !wire.hasSegmentManifest()) {
                throw new IllegalArgumentException(
                            "Blob parent tree proof requires its original V2 metadata receipt");
            }
        }
        var snapshot = SourceSnapshotCodec.decode(wire.getSnapshot(), catalog);
        if (!SourceSnapshotCodec.encode(snapshot, catalog).equals(wire.getSnapshot())
                || !snapshot.datasetUri().equals(datasetUri)
                || !Sha256Digests.equalSha256(snapshot.exactRevisionScopeSha256(), scopeSha256)
                || (!datasetUri.startsWith("s3://") && !datasetUri.startsWith("oss://"))) {
            throw new IllegalArgumentException("Blob APPEND parent differs from the original deployment");
        }
        if (wire.hasSegmentManifest()) {
            var manifest = NativeDatasetReadReceiptCodec.decodeObject(datasetUri, wire.getSegmentManifest());
            String path = LanceBlobStageEvidence.segmentManifestPath(snapshot.membershipId(), manifest.sha256());
            if (!wire.hasFieldSegmentSeal() || !manifest.uri().equals(datasetUri + "/" + path)
                    || !Sha256Digests.equalSha256(manifest.revision().scopeSha256(), scopeSha256)
                    || manifest.revision().sizeBytes() <= 0 || manifest.revision().sizeBytes() > 1024
                    || !manifest.revision().provider().name()
                            .equalsIgnoreCase(java.net.URI.create(datasetUri).getScheme())) {
                throw new IllegalArgumentException(
                        "Original Blob parent segment manifest is outside its retained scope");
            }
        }
        var receipts = NativeDatasetReadReceiptCodec.decodeSelection(wire.getReceipts(), snapshot,
                Optional.empty());
        if (receipts.completeDataObjects() != receipts.objects().size()
                || !Sha256Digests.equalSha256(receipts.selectedMembershipSha256(),
                        receipts.completeMembershipSha256())) {
            throw new IllegalArgumentException("Blob APPEND requires the complete original retained parent");
        }
        if (datasetUri.startsWith("oss://") && (receipts.manifest().revision().provider()
                != org.pangrova.common.enums.StorageType.OSS || receipts.objects().stream().anyMatch(member ->
                        member.revision().provider() != org.pangrova.common.enums.StorageType.OSS))) {
            throw new IllegalArgumentException("Original OSS Blob APPEND cannot inherit another provider");
        }
        String prefix = datasetUri + "/";
        for (var member : receipts.objects()) {
            String path = member.uri().substring(prefix.length());
            if (!path.startsWith("data/") && !path.startsWith("_blobs/")) {
                throw new IllegalArgumentException("Blob APPEND parent requires ordinary data and managed media only");
            }
        }
        var parent = new LanceBlobAppendParent(wire, snapshot, receipts);
        long bytes = parent.memberBytes();
        if (bytes <= 0 || bytes >= LanceBlobCandidateCodec.MAX_STAGE_BYTES) {
            throw new IllegalArgumentException("Blob APPEND parent exceeds its original complete byte bound");
        }
        return parent;
    }
}
