package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.Requirements;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority.ExtentReadSnapshot;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority.ExtentSelectedMembers;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.LanceBlobExtentPackReference;
import org.pangrova.protocol.v2.LancePartitionReadReceipts;
import org.pangrova.protocol.v2.ScanPartitionDetail;

import java.util.ArrayList;
import java.util.List;

/** The exact typed subset of an original accepted partition; not a provider grant or a legacy complete seal. */
public final class NativeLanceExtentPartitionCodec {
    private NativeLanceExtentPartitionCodec() {}

    /** An explicit typed source can never be interpreted as an old flat receipt. */
    public static boolean isCandidate(org.pangrova.protocol.v2.DataSplit split) {
        return split.hasFileDetail() && split.getFileDetail().hasScanPartition()
                && split.getFileDetail().getScanPartition().getAcceptedSnapshot().getClosureProfileValue() == 2;
    }

    /** Metadata-only selection uses the original held manifest, pack and independently signed role. */
    public static ScanPartitionDetail manifestOnly(ScanPartitionDetail partition, ExtentReadSnapshot held,
            ByteString role) {
        var snapshot = held.snapshot().reference();
        if (partition.hasExactReadReceipts()
                || !partition.getAcceptedSnapshot().equals(SourceSnapshotCodec.encodeExtent(
                        snapshot, partition.getAcceptedSnapshot().getCatalog()))) {
            throw invalid();
        }
        var reference = NativeLanceBlobCodec.extentPackReference(held, partition.getAcceptedSnapshot().getCatalog(),
                true);
        var receipts = LancePartitionReadReceipts.newBuilder().setClosureProfileValue(2)
                .setManifest(NativeLanceBlobCodec.extentManifestReceipt(held)).setExtentRoot(reference.getRoot())
                .setExtentPack(reference.getPack()).setExtentRoleSha256(role).build();
        var result = partition.toBuilder().setExactReadReceipts(receipts).build();
        requireManifest(result);
        return result;
    }

    /** Recheck exact structural identity before the SDK derives its physical projection requirements. */
    public static AcceptedSourceSnapshot requireManifest(ScanPartitionDetail partition) {
        var snapshot = requireHeader(partition);
        var receipts = partition.getExactReadReceipts();
        if (receipts.getObjectsCount() != 0 || receipts.getMemberProofsCount() != 0
                || receipts.getPhysicalProjectionCount() != 0 || receipts.hasSelectedMembershipSha256()) {
            throw invalid();
        }
        return snapshot;
    }

    /** The original Query authority must have selected exactly the actual SDK requirements. */
    public static ScanPartitionDetail bindSelected(ScanPartitionDetail manifestOnly, Requirements requirements,
            ExtentSelectedMembers selected, List<String> projection) {
        var snapshot = requireManifest(manifestOnly);
        var receipts = manifestOnly.getExactReadReceipts();
        // Rebuild the immutable header from the same authoritative selection, not caller supplied fields.
        var expected = manifestOnly(manifestOnly.toBuilder().clearExactReadReceipts().build(), selected.held(),
                receipts.getExtentRoleSha256());
        if (!expected.equals(manifestOnly) || requirements.partitionId() != manifestOnly.getPartitionId()
                || requirements.physicalRows() != manifestOnly.getPhysicalRows()) {
            throw invalid();
        }
        var bound = manifestOnly.toBuilder().setExactReadReceipts(receipts.toBuilder()
                .addAllObjects(selected.receipts()).addAllMemberProofs(selected.proofs())
                .setSelectedMembershipSha256(NativeDatasetReadReceiptCodec.checksum(
                        selected.selectedMembershipSha256())).addAllPhysicalProjection(projection)).build();
        var actual = requireSelected(bound);
        var scope = scope(snapshot);
        var exact = CatalogObjectMembership.verifyExact(scope, requirements.required(snapshot).iterator(),
                actual.objects().iterator());
        if (!Sha256Digests.equalSha256(exact.digest(scope), actual.selectedMembershipSha256())) {
            throw invalid();
        }
        return bound;
    }

    /** Canonical selected physical receipts and exact projection, never evidence of admission by themselves. */
    public record Selection(AcceptedSourceSnapshot snapshot, ExactReceipt manifest, List<ExactReceipt> objects,
            String selectedMembershipSha256) {
        public Selection {
            objects = List.copyOf(objects);
        }
    }

    /** Worker and native transport check sparse membership before accessing any selected data object. */
    public static Selection requireSelected(ScanPartitionDetail partition) {
        var snapshot = requireHeader(partition);
        var receipts = partition.getExactReadReceipts();
        NativeDatasetReadPlanCodec.requireProjection(receipts.getPhysicalProjectionList());
        if (receipts.getObjectsCount() != receipts.getMemberProofsCount()
                || receipts.getObjectsCount() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS
                || receipts.getObjectsCount() > receipts.getExtentRoot().getDataObjects()) {
            throw invalid();
        }
        var selected = new ArrayList<ExactReceipt>(receipts.getObjectsCount());
        String previous = "";
        int pathBytes = 0;
        for (int index = 0; index < receipts.getObjectsCount(); index++) {
            var wire = receipts.getObjects(index);
            var proof = receipts.getMemberProofs(index);
            String path = wire.getRelativePath();
            pathBytes = Math.addExact(pathBytes, path.length());
            if (!path.startsWith("data/") || proof.getRole() != 3 || path.compareTo(previous) <= 0
                    || pathBytes > SourceExactClosureAuthority.MAX_SELECTED_PATH_BYTES) {
                throw invalid();
            }
            var exact = NativeDatasetReadReceiptCodec.decodeObject(snapshot.datasetUri(), wire);
            if (!LanceBlobMemberProofVerifier.requireExact(snapshot, receipts.getExtentRoot(), proof, exact)
                    .equals(wire)) {
                throw invalid();
            }
            selected.add(exact);
            previous = path;
        }
        var scope = scope(snapshot);
        var exact = CatalogObjectMembership.retained(scope,
                selected.stream().map(object -> object.toMembershipReceipt(scope)).iterator());
        String digest = NativeDatasetReadReceiptCodec.digest(receipts.getSelectedMembershipSha256());
        if (!Sha256Digests.equalSha256(digest, exact.digest(scope))) throw invalid();
        return new Selection(snapshot,
                NativeDatasetReadReceiptCodec.decodeObject(snapshot.datasetUri(), receipts.getManifest()),
                selected, digest);
    }

    /** Original ordinary live selected task; its exact roster shares one signed source and read budget. */
    public static AcceptedSourceSnapshot requireTask(org.pangrova.protocol.v2.TaskRequest task) {
        if (task.getTaskKind() != org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ
                || task.getSplitsCount() == 0 || task.getSplitsCount() > 128
                || task.getExecutionOptions().hasWrite() || task.getOperatorBindingsCount() != 0
                || task.hasLanceOssTensorSnapshot() || task.hasWorkerLocalCopyInput()
                || task.hasWorkerLocalRetainedFile() || task.hasWorkerLocalGeneratedInputWitnessRead()
                || task.hasCopySourceStagingCommandSha256() || task.getWorkerLocalStorageBindingsCount() != 0
                || task.hasCompactionStage() || task.hasCdcIngest()
                || task.getResourceGrant().getNativeMemoryBytes() <= 0
                || task.getResourceGrant().getObjectStoreReadBytes() <= 0
                || task.getResourceGrant().getObjectStoreWriteBytes() != 0
                || task.getDeadlineEpochMs() <= 0 || task.getSubstraitPlan().isEmpty()
                || task.getSecurity().getPrincipal().isBlank()) {
            throw invalid();
        }
        final NativeDatasetReadPlanCodec.PhysicalProjection projection;
        try {
            projection = NativeDatasetReadPlanCodec.physicalProjection(
                    org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(task.getSubstraitPlan()));
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original extent selected task plan", malformed);
        }
        var first = task.getSplits(0);
        var firstPartition = first.getFileDetail().getScanPartition();
        var header = firstPartition.getExactReadReceipts();
        var partitions = new java.util.HashSet<Long>();
        long bytes = 0;
        AcceptedSourceSnapshot snapshot = null;
        for (var split : task.getSplitsList()) {
            var partition = split.getFileDetail().getScanPartition();
            var selected = requireSelected(partition);
            requireSameTaskSource(task, split, first, firstPartition, header, selected,
                    projection.requireSplit(split));
            if (!partitions.add(partition.getPartitionId())) throw invalid();
            bytes = Math.addExact(bytes, selected.manifest().revision().sizeBytes());
            for (var object : selected.objects()) bytes = Math.addExact(bytes, object.revision().sizeBytes());
            snapshot = selected.snapshot();
        }
        if (bytes > task.getResourceGrant().getObjectStoreReadBytes()) throw invalid();
        return java.util.Objects.requireNonNull(snapshot);
    }

    private static void requireSameTaskSource(org.pangrova.protocol.v2.TaskRequest task,
            org.pangrova.protocol.v2.DataSplit split, org.pangrova.protocol.v2.DataSplit first,
            ScanPartitionDetail parent, LancePartitionReadReceipts header,
            Selection selected, List<String> projection) {
        var partition = split.getFileDetail().getScanPartition();
        var wire = partition.getExactReadReceipts();
        var source = selected.snapshot();
        if (!isCandidate(split) || !split.hasCatalog() || !"lance".equals(split.getConnectorId())
                || split.getFileDetail().getFileFormat() != org.pangrova.protocol.v2.FileFormat.FILE_FORMAT_LANCE
                || !first.getCatalog().equals(split.getCatalog()) || !first.getSourceId().equals(split.getSourceId())
                || !partition.getAcceptedSnapshot().equals(parent.getAcceptedSnapshot())
                || !wire.getManifest().equals(header.getManifest())
                || !wire.getExtentPack().equals(header.getExtentPack())
                || !wire.getExtentRoot().equals(header.getExtentRoot())
                || !wire.getExtentRoleSha256().equals(header.getExtentRoleSha256())
                || !wire.getPhysicalProjectionList().equals(header.getPhysicalProjectionList())
                || !projection.equals(wire.getPhysicalProjectionList())
                || projection.contains(org.pangrova.connector.api.metadata.table.ConnectorTableHandle.STABLE_ROW_ID)
                || !source.tenant().equals(task.getSecurity().getTenantId())
                || !source.datasetUri().equals(split.getOpaqueLocation())
                || !Long.toString(source.version()).equals(split.getSourceSnapshot())
                || !split.getDataObjectId().equals(source.tableId() + ":" + source.version() + ":"
                        + partition.getPartitionId()) || split.getStartOffset() != 0 || split.getLength() != 0) {
            throw invalid();
        }
        org.pangrova.protocol.source.DataSplitProtoCodec.requireStableSplitId(split);
    }

    /** Exactly one original accepted immutable header, never legacy flat fields or an external source. */
    private static AcceptedSourceSnapshot requireHeader(ScanPartitionDetail partition) {
        var receipts = partition.getExactReadReceipts();
        var accepted = partition.getAcceptedSnapshot();
        if (!partition.getUnknownFields().asMap().isEmpty() || !partition.hasAcceptedSnapshot()
                || !partition.hasExactReadReceipts() || partition.hasExternalLance()
                || receipts.getClosureProfileValue() != 2 || !receipts.hasExtentRoot() || !receipts.hasExtentPack()
                || !receipts.hasManifest() || receipts.getExtentRoleSha256().size() != 32
                || !receipts.getUnknownFields().asMap().isEmpty() || receipts.getCompleteDataObjects() != 0
                || receipts.hasCompleteMembershipSha256() || partition.getPartitionId() < 0
                || partition.getPartitionId() >= NativeDatasetReadReceiptPort.PARTITION_ID_LIMIT
                || partition.getPhysicalRows() < 0
                || partition.getPhysicalRows() > NativeDatasetReadReceiptPort.MAX_PARTITION_ROWS
                || !partition.getManifestSha256().equals(accepted.getManifestSha256())
                || !partition.getPhysicalSchemaSha256().equals(accepted.getPhysicalSchemaSha256())) {
            throw invalid();
        }
        var reference = LanceBlobExtentPackReference.newBuilder().setSnapshot(accepted)
                .setRoot(receipts.getExtentRoot()).setPack(receipts.getExtentPack()).build();
        var snapshot = NativeLanceBlobCodec.requirePackReference(reference, accepted.getCatalog(),
                accepted.getDatasetUri().startsWith("oss://"));
        if (!SourceSnapshotCodec.encodeExtent(snapshot, accepted.getCatalog()).equals(accepted)) throw invalid();
        requireManifestReceipt(snapshot, receipts);
        return snapshot;
    }

    private static void requireManifestReceipt(AcceptedSourceSnapshot snapshot, LancePartitionReadReceipts receipts) {
        var wire = receipts.getManifest();
        var exact = NativeDatasetReadReceiptCodec.decodeObject(snapshot.datasetUri(), wire);
        var member = exact.toMembershipReceipt(scope(snapshot));
        if (!member.uri().equals(snapshot.datasetUri() + "/" + snapshot.manifestRelativePath())
                || member.bytes() != snapshot.manifestSize()
                || !Sha256Digests.equalSha256(member.sha256(),
                        java.util.HexFormat.of().formatHex(snapshot.manifestSha256()))
                || !NativeDatasetReadReceiptCodec.encodeObject(snapshot.datasetUri(), exact).equals(wire)) {
            throw invalid();
        }
    }

    private static CatalogObjectMembership.Scope scope(AcceptedSourceSnapshot snapshot) {
        return new CatalogObjectMembership.Scope(snapshot.exactRevisionScopeSha256(), snapshot.datasetUri());
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Typed extent partition differs from its original exact selected owner");
    }
}
