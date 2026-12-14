package org.pangrova.protocol.source;

import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.UUID;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.SystemTableSplitDetail;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

/** Bounded task-local metadata from one original Paimon publication. This is not a storage locator. */
public final class PaimonAcceptedSnapshotReadContract {
    private PaimonAcceptedSnapshotReadContract() {}

    /** Detect either half of the metadata split so malformed mixed kinds cannot use an ordinary reader. */
    public static boolean isCandidate(DataSplit split) {
        var metadata = split.getFileDetail().getSystemTable();
        return metadata.hasPaimonAcceptedSnapshot()
                || metadata.getKind() == SystemTableSplitDetail.Kind.PAIMON_ACCEPTED_SNAPSHOT;
    }

    /** Enforce the original READ role and one aggregate metadata byte limit before leasing storage. */
    public static void requireTask(TaskRequest task) {
        int bytes = 0;
        for (var split : task.getSplitsList()) {
            if (!isCandidate(split)) continue;
            if (task.getTaskKind() != TaskKind.TASK_KIND_READ || task.getSecurity().getPrincipal().isBlank()) {
                throw new IllegalArgumentException("Accepted Paimon metadata requires an original READ task");
            }
            int payload = split.getFileDetail().getSystemTable().getPaimonAcceptedSnapshot().getSnapshotJson().size();
            if (payload > PaimonCatalogProposal.MAX_WIRE_BYTES - bytes) {
                throw new IllegalArgumentException("Accepted Paimon metadata exceeds the task inventory bound");
            }
            bytes += payload;
            requireRoot(split, task.getSecurity().getTenantId());
        }
    }

    /** Stable placement scope; each split continues to prove its own immutable publication separately. */
    public record PlacementSource(CatalogExecutionBinding catalog, String tenant, String tableRoot,
            String relation) {}

    public static PlacementSource placementSource(DataSplit split, String tenant) {
        return new PlacementSource(split.getCatalog(), tenant, requireRoot(split, tenant), split.getSourceId());
    }

    /** Return the original table root for lease validation, never the virtual read-unit locator. */
    public static String requireRoot(DataSplit split, String tenant) {
        var file = split.getFileDetail();
        var system = file.getSystemTable();
        var metadata = system.getPaimonAcceptedSnapshot();
        requireSource(split, tenant);
        requireReadUnit(split);
        String revision = metadata.getPublicationRevision();
        if (!UUID.fromString(revision).toString().equals(revision)
                || !split.getSourceSnapshot().equals("paimon-publication-v1:" + revision + ":"
                        + metadata.getPublicationFingerprint())) {
            throw new IllegalArgumentException("Paimon metadata changed its original publication identity");
        }
        var digest = Sha256Digests.sha256();
        digest.update(metadata.getSnapshotJson().asReadOnlyByteBuffer());
        byte[] actual = digest.digest();
        String locator = "paimon-receipt:" + HexFormat.of().formatHex(actual);
        if (!MessageDigest.isEqual(system.getObjectSha256().toByteArray(), actual)
                || !locator.equals(split.getOpaqueLocation()) || !locator.equals(split.getDataObjectId())) {
            throw new IllegalArgumentException("Paimon metadata differs from the original receipt payload");
        }
        DataSplitProtoCodec.requireStableSplitId(split);
        StorageObjectScope.requireRemoteProvider(metadata.getTableRoot());
        return metadata.getTableRoot();
    }
    private static void requireSource(DataSplit split, String tenant) {
        var catalog = split.getCatalog();
        var metadata = split.getFileDetail().getSystemTable().getPaimonAcceptedSnapshot();
        var checksum = catalog.getConfigurationFingerprint();
        if (!split.hasCatalog() || catalog.getCatalogName().isBlank()
                || catalog.getCatalogIncarnationId().isBlank() || catalog.getCatalogRevision() <= 0
                || checksum.getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || checksum.getDigest().size() != 32
                || !"paimon".equals(catalog.getConnectorProvider()) || !"paimon".equals(split.getConnectorId())
                || !split.getSourceId().startsWith(catalog.getCatalogName() + ".")
                || !split.getSourceId().endsWith("$snapshots")
                || tenant.isBlank() || !tenant.equals(metadata.getTenantId())) {
            throw new IllegalArgumentException("Invalid catalog for receipt-bound Paimon metadata");
        }
    }

    private static void requireReadUnit(DataSplit split) {
        var file = split.getFileDetail();
        var system = file.getSystemTable();
        var metadata = system.getPaimonAcceptedSnapshot();
        if (system.getKind() != SystemTableSplitDetail.Kind.PAIMON_ACCEPTED_SNAPSHOT
                || !system.hasPaimonAcceptedSnapshot() || !metadata.getUnknownFields().asMap().isEmpty()
                || file.getFileFormat() != FileFormat.FILE_FORMAT_METADATA_JSON
                || system.getSnapshotId() <= 0 || system.getSchemaId() < 0 || !system.getTagName().isEmpty()
                || metadata.getSnapshotJson().isEmpty()
                || metadata.getSnapshotJson().size() > PaimonCatalogProposal.MAX_WIRE_BYTES
                || split.getLength() != metadata.getSnapshotJson().size()
                || !Sha256Digests.isSha256Hex(metadata.getPublicationFingerprint())) {
            throw new IllegalArgumentException("Invalid receipt-bound Paimon metadata split");
        }
        if (split.getStartOffset() != 0 || split.getPartitionValuesCount() != 0
                || split.hasExactSourceRevision() || split.hasPaimonExactTableRoot()
                || split.hasIcebergExactTableRoot() || file.hasPaimon() || file.hasIceberg()
                || file.hasPhysicalFileScan()) {
            throw new IllegalArgumentException("Accepted Paimon metadata cannot contain a physical read path");
        }
    }

}
