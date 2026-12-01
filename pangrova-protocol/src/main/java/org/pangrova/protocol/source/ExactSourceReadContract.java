package org.pangrova.protocol.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IcebergSplitDetail;
import org.pangrova.protocol.v2.IcebergReadMode;

import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Locale;

/** The immutable ordinary source-file receipt is separate from a storage path and a table snapshot. */
public final class ExactSourceReadContract {
    /** Shared filesystem route name, rooted at the exact catalog warehouse, not a per-object latest route. */
    public static final String REVISION_PROFILE = "ordinary-source-file-v1";
    /** Reserved marker prevents a stripped additive receipt falling back to an ordinary reader. */
    public static final String ID_PREFIX = "exact-source-v1:";

    private ExactSourceReadContract() {}

    /** Attaches only a receipt already supplied by the trusted retained source authority. Never performs I/O. */
    public static DataSplit attach(DataSplit split, ExactObjectRevision revision) {
        if (split.hasExactSourceRevision()) {
            if (!require(split).equals(revision)) {
                throw new IllegalArgumentException("An exact source-file receipt cannot be replaced");
            }
            return split;
        }
        DataSplitProtoCodec.requireStableSplitId(split);
        var candidate = split.toBuilder().setExactSourceRevision(ObjectRevisionCodec.encode(revision)).build();
        requireShape(candidate, revision);
        return candidate.toBuilder().setSplitId(ID_PREFIX + identity(candidate, revision)).build();
    }

    /** Returns the admitted shape and version identity, without claiming the catalog retains that object. */
    public static ExactObjectRevision require(DataSplit split) {
        if (!split.hasExactSourceRevision()) {
            throw new IllegalArgumentException("Source split lacks its exact immutable object revision");
        }
        var receipt = ObjectRevisionCodec.decode(split.getExactSourceRevision());
        requireShape(split, receipt);
        if (!split.getSplitId().startsWith(ID_PREFIX) || !Sha256Digests.equalSha256(identity(split, receipt),
                split.getSplitId().substring(ID_PREFIX.length()))) {
            throw new IllegalArgumentException("Exact source-file split identity differs from its original version");
        }
        return receipt;
    }

    /** Existing unqualified split identities remain byte-for-byte unchanged. */
    static String requireIdentity(DataSplit split) {
        require(split);
        return split.getSplitId();
    }

    /** Current ordinary Native scans and path-only prefetch cannot execute a provided exact version. */
    public static void requireOrdinaryReaderSupported(DataSplit split) {
        if (split.hasExactSourceRevision() || split.getSplitId().startsWith(ID_PREFIX)) {
            require(split);
            throw new IllegalArgumentException(
                    "Exact source-file revision requires a qualified version-aware Native reader");
        }
    }

    private static void requireShape(DataSplit split, ExactObjectRevision revision) {
        var catalog = split.getCatalog();
        if (!split.hasCatalog() || (!"iceberg".equals(split.getConnectorId())
                && !"paimon".equals(split.getConnectorId()))
                || !split.getConnectorId().equals(catalog.getConnectorProvider()) || catalog.getCatalogName().isBlank()
                || catalog.getCatalogIncarnationId().isBlank() || catalog.getCatalogRevision() <= 0
                || catalog.getConfigurationFingerprint().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || catalog.getConfigurationFingerprint().getDigest().size() != 32
                || !catalog.getConfigurationFingerprint().getUnknownFields().asMap().isEmpty()
                || split.getSourceId().isBlank() || !split.getUnknownFields().asMap().isEmpty()
                || !catalog.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Exact source-file receipt requires its matching catalog deployment");
        }
        if ("paimon".equals(split.getConnectorId())) {
            PaimonExactSourceFileContract.requireShape(split, revision);
        } else {
            requireWholeParquet(split, revision);
        }
        requireCanonicalUri(split.getOpaqueLocation(), revision);
    }

    private static void requireWholeParquet(DataSplit split, ExactObjectRevision revision) {
        if (!split.hasFileDetail()) {
            throw new IllegalArgumentException("Exact source-file receipt requires its typed whole-file detail");
        }
        var detail = split.getFileDetail();
        requireSupportedFileDetail(detail);
        var iceberg = detail.getIceberg();
        requireSingleSnapshot(split, iceberg);
        if (!split.getDataObjectId().equals(split.getOpaqueLocation()) || split.getStartOffset() != 0
                || split.getLength() <= 0 || split.getLength() != iceberg.getDataFileSizeBytes()
                || split.getLength() != revision.sizeBytes()) {
            throw new IllegalArgumentException(
                    "Exact source-file receipt differs from whole object identity or length");
        }
    }

    private static void requireSupportedFileDetail(FileSplitDetail detail) {
        if (!detail.hasIceberg() || detail.hasScanPartition() || detail.hasPhysicalFileScan()
                || detail.hasSchemaDescriptorRef() || detail.getIndexEvalHintsCount() != 0
                || detail.getFileFormat() != FileFormat.FILE_FORMAT_PARQUET
                || detail.getIceberg().getDeleteFilesCount() != 0 || !detail.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException(
                    "Exact ordinary source receipt requires whole Parquet without unproved dependent files");
        }
    }

    private static void requireSingleSnapshot(DataSplit split, IcebergSplitDetail iceberg) {
        var mode = iceberg.getReadMode();
        if (!iceberg.getUnknownFields().asMap().isEmpty()
                || (mode != IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT
                    && mode != IcebergReadMode.ICEBERG_READ_MODE_TIME_TRAVEL)
                || iceberg.getSnapshotId() <= 0 || iceberg.getContent() != 0
                || iceberg.getFromSnapshotId() != 0 || iceberg.getToSnapshotId() != 0
                || !Long.toString(iceberg.getSnapshotId()).equals(split.getSourceSnapshot())) {
            throw new IllegalArgumentException("Exact ordinary source receipt requires one Iceberg snapshot");
        }
    }

    private static void requireCanonicalUri(String location, ExactObjectRevision revision) {
        var uri = URI.create(location);
        if (!revision.provider().name().toLowerCase(Locale.ROOT).equals(uri.getScheme())
                || uri.getHost() == null || !uri.getHost().equals(uri.getRawAuthority())
                || uri.getRawUserInfo() != null || uri.getPort() != -1 || uri.getRawQuery() != null
                || uri.getRawFragment() != null || !uri.normalize().equals(uri)
                || !("/" + revision.objectKey()).equals(uri.getRawPath())) {
            throw new IllegalArgumentException("Exact source-file receipt differs from canonical provider URI");
        }
    }

    private static String identity(DataSplit split, ExactObjectRevision revision) {
        var digest = Sha256Digests.sha256();
        field(digest, "pangrova-data-split-exact-v1");
        field(digest, split.getConnectorId());
        field(digest, split.getSourceId());
        field(digest, split.getSourceSnapshot());
        field(digest, split.getDataObjectId());
        field(digest, split.getOpaqueLocation());
        field(digest, Long.toString(split.getStartOffset()));
        field(digest, Long.toString(split.getLength()));
        field(digest, split.getCatalog().toByteArray());
        field(digest, revision.provider().name());
        field(digest, revision.scopeSha256());
        field(digest, revision.objectKey());
        field(digest, revision.versionId());
        field(digest, Long.toString(revision.sizeBytes()));
        if ("paimon".equals(split.getConnectorId())) {
            // Preserve the already committed Iceberg v1 identity. Paimon's new private
            // cohort also commits its exact physical schema/row/partition declaration.
            field(digest, "paimon-append-whole-file-v1");
            field(digest, split.getFileDetail().toByteArray());
            field(digest, Integer.toString(split.getPartitionValuesCount()));
            split.getPartitionValuesList().forEach(value -> field(digest, value.toByteArray()));
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void field(MessageDigest digest, String value) {
        field(digest, value.getBytes(StandardCharsets.UTF_8));
    }

    private static void field(MessageDigest digest, byte[] value) {
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(value.length).array());
        digest.update(value);
    }
}
