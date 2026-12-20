package org.pangrova.protocol.catalog;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.common.enums.StorageType;

import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.UUID;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.SystemTableSplitDetail;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

/** Validates virtual snapshot receipts and independently selected exact S3 manifest versions. */
public final class PaimonAcceptedSnapshotReadContract {
    private PaimonAcceptedSnapshotReadContract() {}

    /** Detect either half of the metadata split so malformed mixed kinds cannot use an ordinary reader. */
    public static boolean isCandidate(DataSplit split) {
        var metadata = split.getFileDetail().getSystemTable();
        return split.getDataObjectId().startsWith("paimon-manifest:") || metadata.hasPaimonAcceptedSnapshot()
                || metadata.getKind() == SystemTableSplitDetail.Kind.PAIMON_ACCEPTED_SNAPSHOT
                || metadata.getKind() == SystemTableSplitDetail.Kind.PAIMON_ACCEPTED_FILES;
    }

    /** Enforce the original READ role and one aggregate metadata byte limit before leasing storage. */
    public static void requireTask(TaskRequest task) {
        int bytes = 0;
        var versions = new java.util.HashMap<String, String>();
        for (var split : task.getSplitsList()) {
            if (!isCandidate(split)) continue;
            if (task.getTaskKind() != TaskKind.TASK_KIND_READ || task.getSecurity().getPrincipal().isBlank()) {
                throw new IllegalArgumentException("Accepted Paimon metadata requires an original READ task");
            }
            var system = split.getFileDetail().getSystemTable();
            boolean files = system.getKind() == SystemTableSplitDetail.Kind.PAIMON_ACCEPTED_FILES;
            if (files) {
                var prior = versions.putIfAbsent(split.getSourceId(), split.getSourceSnapshot());
                if (prior != null && !prior.equals(split.getSourceSnapshot())) {
                    throw new IllegalArgumentException("Paimon manifest task mixes original publications");
                }
            }
            int payload = files ? split.getSerializedSize()
                    : system.getPaimonAcceptedSnapshot().getSnapshotJson().size();
            if (payload > PaimonCatalogProposal.MAX_WIRE_BYTES - bytes) {
                throw new IllegalArgumentException("Accepted Paimon metadata exceeds the task inventory bound");
            }
            bytes += payload;
            requireRoot(split, task.getSecurity().getTenantId());
        }
    }

    public static PaimonAcceptedSnapshotPlacementSource placementSource(DataSplit split, String tenant) {
        return new PaimonAcceptedSnapshotPlacementSource(split.getCatalog(), tenant, requireRoot(split, tenant),
                split.getSourceId());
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
        if (system.getKind() == SystemTableSplitDetail.Kind.PAIMON_ACCEPTED_FILES) {
            requireManifest(split, locator, actual);
        } else if (!MessageDigest.isEqual(system.getObjectSha256().toByteArray(), actual)
                || !locator.equals(split.getOpaqueLocation()) || !locator.equals(split.getDataObjectId())) {
            throw new IllegalArgumentException("Paimon metadata differs from the original receipt payload");
        }
        DataSplitProtoCodec.requireStableSplitId(split);
        StorageObjectScope.requireRemoteProvider(metadata.getTableRoot());
        return metadata.getTableRoot();
    }
    /** The stable split ID covers the exact version, original snapshot and SDK file selection. */
    public static String manifestIdentity(SystemTableSplitDetail metadata) {
        return "paimon-manifest:" + Sha256Digests.sha256Hex(metadata.toByteArray());
    }

    private static void requireManifest(DataSplit split, String locator, byte[] digest) {
        var system = split.getFileDetail().getSystemTable();
        var accepted = system.getPaimonAcceptedSnapshot();
        var context = system.getPaimonFiles();
        var receipt = context.getSnapshot();
        var exact = ObjectRevisionCodec.decode(accepted.getManifestRevision());
        var uri = StorageObjectScope.object("s3", accepted.getTableRoot(), split.getOpaqueLocation());
        String prefix = accepted.getTableRoot() + "/manifest/";
        boolean index = context.hasPartitionIndex();
        if (exact.provider() != StorageType.S3 || exact.sizeBytes() != split.getLength()
                || !system.getUnknownFields().asMap().isEmpty() || !context.getUnknownFields().asMap().isEmpty()
                || !uri.equals(split.getOpaqueLocation())
                || exact.sizeBytes() <= 0 || exact.sizeBytes() > 64L * 1024 * 1024
                || !("/" + exact.objectKey()).equals(java.net.URI.create(uri).getRawPath())
                || !manifestIdentity(system).equals(split.getDataObjectId()) || !uri.startsWith(prefix)
                || !uri.substring(prefix.length()).matches((index ? "index-" : "") + "manifest-[a-zA-Z0-9_-]+")
                || system.getObjectSha256().size() != 32 || !receipt.getUri().equals(locator)
                || !MessageDigest.isEqual(receipt.getSha256().toByteArray(), digest)
                || receipt.getLength() != accepted.getSnapshotJson().size()
                || context.getReadSchemaId() != system.getSchemaId() || context.getSchemasCount() != 1
                || context.getSchemas(0).getSchemaId() != system.getSchemaId()
                || index != (context.getFilesCount() == 0)
                || context.getFilesCount() > PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS) {
            throw new IllegalArgumentException("Paimon manifest differs from the selected original publication");
        }
        if (index) {
            var proof = context.getPartitionIndex();
            var manifest = proof.getManifest();
            if (!split.getSourceId().endsWith("$partitions") || proof.getSnapshotSchemaId() != system.getSchemaId()
                    || !manifest.getUri().equals(uri) || manifest.getLength() != split.getLength()
                    || !manifest.getSha256().equals(system.getObjectSha256())) {
                throw new IllegalArgumentException("Unexpected accepted Paimon deletion index");
            }
        }
        for (var file : context.getFilesList()) {
            StorageObjectScope.object("s3", accepted.getTableRoot(), file.getFileUri());
            if (file.getIdentifierSha256().size() != 32) {
                throw new IllegalArgumentException("Unbound accepted Paimon data file");
            }
        }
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
                || (metadata.hasManifestRevision()
                        ? !split.getSourceId().endsWith("$files") && !split.getSourceId().endsWith("$partitions")
                        : !split.getSourceId().endsWith("$snapshots"))
                || tenant.isBlank() || !tenant.equals(metadata.getTenantId())) {
            throw new IllegalArgumentException("Invalid catalog for receipt-bound Paimon metadata");
        }
    }

    private static void requireReadUnit(DataSplit split) {
        var file = split.getFileDetail();
        var system = file.getSystemTable();
        var metadata = system.getPaimonAcceptedSnapshot();
        boolean files = system.getKind() == SystemTableSplitDetail.Kind.PAIMON_ACCEPTED_FILES;
        if ((!files && system.getKind() != SystemTableSplitDetail.Kind.PAIMON_ACCEPTED_SNAPSHOT)
                || !system.hasPaimonAcceptedSnapshot() || !metadata.getUnknownFields().asMap().isEmpty()
                || files != metadata.hasManifestRevision() || files != system.hasPaimonFiles()
                || file.getFileFormat() != (files ? FileFormat.FILE_FORMAT_METADATA_AVRO
                        : FileFormat.FILE_FORMAT_METADATA_JSON)
                || system.getSnapshotId() <= 0 || system.getSchemaId() < 0 || !system.getTagName().isEmpty()
                || metadata.getSnapshotJson().isEmpty()
                || metadata.getSnapshotJson().size() > PaimonCatalogProposal.MAX_WIRE_BYTES
                || (!files && split.getLength() != metadata.getSnapshotJson().size())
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
