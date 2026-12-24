package org.pangrova.protocol.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IndexEvalHintDetail;
import org.pangrova.protocol.v2.IndexPredicate;
import org.pangrova.protocol.v2.PaimonReadMode;

import java.net.URI;
import java.util.Set;
import java.util.UUID;

/** Structural admission only. The task reader must independently prove the catalog route and object scope. */
final class ExactScalarIndexHints {
    private static final int MIN_ENVELOPE_BYTES = 20;
    private static final long MAX_ARTIFACT_BYTES = 50L * 1024 * 1024;
    private static final int UUID_LENGTH = 36;
    private static final Set<String> TYPES = Set.of(
            "BLOOM_FILTER", "BTREE", "NGRAM_BLOOM_FILTER", "BITMAP", "HASH", "R_TREE");

    private ExactScalarIndexHints() {}

    static boolean eligible(DataSplit split) {
        var detail = split.getFileDetail();
        if (!split.hasExactSourceRevision() || split.hasExternalIcebergRead() || split.hasExternalPaimonRead()
                || split.hasLanceExactTableRoot() || split.hasIcebergExactTableRoot() == split.hasPaimonExactTableRoot()
                || (split.getExactSourceRevision().getProvider() != ExactObjectRevisionRef.Provider.PROVIDER_S3
                        && split.getExactSourceRevision().getProvider() != ExactObjectRevisionRef.Provider.PROVIDER_OSS)
                || detail.getFileFormat() != FileFormat.FILE_FORMAT_PARQUET) return false;
        if (split.hasIcebergExactTableRoot()) {
            return detail.hasIceberg() && detail.getIceberg().getDeleteFilesCount() == 0
                    && detail.getReadUnitCase() == FileSplitDetail.ReadUnitCase.READUNIT_NOT_SET;
        }
        return detail.hasPaimon() && detail.getPaimon().getReadMode() == PaimonReadMode.PAIMON_READ_MODE_APPEND
                && !ExactSourceReadContract.isPaimonLogicalRead(split);
    }

    /** The descriptor that existed before evaluation is the only input to the data split identity. */
    static DataSplit original(DataSplit split) {
        var detail = split.getFileDetail();
        if (detail.getIndexEvalHintsCount() == 0) return split;
        if (!eligible(split)) throw unsupported();
        var table = split.getSourceId().split("\\.", -1);
        if (table.length != 3 || !table[0].equals(split.getCatalog().getCatalogName())) throw unsupported();
        for (var name : table) {
            if (name.isBlank() || name.indexOf('/') >= 0) throw unsupported();
        }
        var root = detail.getIndexEvalHints(0).getIndexRootUri();
        var provider = ObjectRevisionCodec.decode(split.getExactSourceRevision()).provider();
        var directory = StorageObjectScope.canonical(provider.name().toLowerCase(java.util.Locale.ROOT), root);
        if (root.endsWith("/") || !directory.getHost().equals(directory.getRawAuthority())
                || !directory.getHost().equals(URI.create(split.getOpaqueLocation()).getRawAuthority())) {
            throw unsupported();
        }
        var prefix = root + "/v3/" + String.join("/", table) + "/";
        var file = Sha256Digests.sha256Hex(split.getOpaqueLocation()).substring(0, 32) + ".idx";
        for (var hint : detail.getIndexEvalHintsList()) {
            requireArtifact(split, hint, root, prefix, file, provider);
        }
        return split.toBuilder().setFileDetail(detail.toBuilder().clearIndexEvalHints()).build();
    }

    private static void requireArtifact(DataSplit split, IndexEvalHintDetail hint, String root, String prefix,
            String file, StorageType provider) {
        var predicate = hint.getPredicate();
        if (!hint.hasOriginalRevision() || !root.equals(hint.getIndexRootUri())
                || !hint.getUnknownFields().asMap().isEmpty() || !TYPES.contains(hint.getIndexType())
                || ("R_TREE".equals(hint.getIndexType()) && !closedSpatialBox(predicate))
                || predicate.getColumn().isBlank() || !predicate.getUnknownFields().asMap().isEmpty()
                || predicate.getPredicateCase() == IndexPredicate.PredicateCase.PREDICATE_NOT_SET
                || !hint.getDataFilePath().equals(split.getOpaqueLocation())
                || hint.getIndexSha256().size() != 32 || hint.getIndexSizeBytes() < MIN_ENVELOPE_BYTES
                || hint.getIndexSizeBytes() > MAX_ARTIFACT_BYTES || hint.getGeneration() < 0) throw unsupported();
        var revision = ObjectRevisionCodec.decode(hint.getOriginalRevision());
        var path = hint.getIndexFilePath();
        String index = hint.getIndexId();
        String base = prefix + index + "/g";
        if (revision.provider() != provider || revision.sizeBytes() != hint.getIndexSizeBytes()
                || hint.getOriginalRevision().getScopeSha256().equals(split.getExactSourceRevision().getScopeSha256())
                || !hint.getOriginalRevision().getScopeSha256().equals(
                        split.getFileDetail().getIndexEvalHints(0).getOriginalRevision().getScopeSha256())
                || !path.startsWith(base) || !canonicalUuid(index)) throw unsupported();
        ExactSourceReadContract.requireCanonicalUri(path, revision);
        StorageObjectScope.object(provider.name().toLowerCase(java.util.Locale.ROOT), root, path);
        String[] parts = path.substring(base.length()).split("/", -1);
        if (parts.length != 3 || !canonicalUuid(parts[1]) || !parts[2].equals(file)) throw unsupported();
        int physical = Integer.parseInt(parts[0]);
        if (physical < 0 || physical > hint.getGeneration() || !Integer.toString(physical).equals(parts[0])) {
            throw unsupported();
        }
    }

    /** Only an exact closed 2D search rectangle can prune numeric-point R-tree leaves. */
    private static boolean closedSpatialBox(IndexPredicate predicate) {
        if (!predicate.hasSpatialQuery()) return false;
        var box = predicate.getSpatialQuery();
        return box.getUnknownFields().asMap().isEmpty() && "INTERSECTS".equals(box.getOp())
                && Double.isFinite(box.getMinX()) && Double.isFinite(box.getMinY())
                && Double.isFinite(box.getMaxX()) && Double.isFinite(box.getMaxY())
                && box.getMinX() <= box.getMaxX() && box.getMinY() <= box.getMaxY();
    }

    private static boolean canonicalUuid(String value) {
        return value.length() == UUID_LENGTH && UUID.fromString(value).toString().equals(value);
    }

    private static IllegalArgumentException unsupported() {
        return new IllegalArgumentException("Expected a scalar index revision on its exact managed data file");
    }
}
