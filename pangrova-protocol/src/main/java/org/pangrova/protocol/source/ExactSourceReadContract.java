package org.pangrova.protocol.source;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.DeleteFileDetail;
import org.pangrova.protocol.v2.DeleteFileType;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IcebergSplitDetail;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.TaskKind;

import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.function.BiConsumer;
import org.pangrova.protocol.source.enums.ExactSourceLocatorKind;
import org.pangrova.protocol.source.enums.PhysicalLocatorDomain;

/** The immutable ordinary source-file receipt is separate from a storage path and a table snapshot. */
public final class ExactSourceReadContract {
    /** Shared filesystem route name, rooted at the exact catalog warehouse, not a per-object latest route. */
    public static final String REVISION_PROFILE = "ordinary-source-file-v1";
    public static final String ICEBERG_REVISION_PROFILE = "iceberg-warehouse";
    private static final String EXTERNAL_ICEBERG_READ_DOMAIN = "iceberg-external-v161-read-v1";
    public static final String PAIMON_REVISION_PROFILE = "paimon-retained-source-v1";
    /** Reserved descriptor namespace; logical Lance partitions are not provider object revisions. */
    public static final String LANCE_REVISION_PROFILE = "lance-manifest-partition-v1";
    /** Reserved marker prevents a stripped additive receipt falling back to an ordinary reader. */
    public static final String ID_PREFIX = "exact-source-v1:";

    private ExactSourceReadContract() {}

    /** Attaches only a receipt already supplied by the trusted retained source authority. Never performs I/O. */
    public static DataSplit attach(DataSplit split, ExactObjectRevision revision) {
        return attach(split, revision, Optional.empty());
    }

    /** Keeps the original object namespace of an accepted Iceberg catalog publication. */
    public static DataSplit attachIceberg(DataSplit split, ExactObjectRevision revision, String tableRoot) {
        if (!ConnectorFormat.ICEBERG.connectorId().equals(split.getConnectorId())) {
            throw new IllegalArgumentException("Expected Iceberg split");
        }
        return attach(split, revision, Optional.of(tableRoot));
    }

    /**
     * Seals privately verified, exact equality dependencies onto an existing exact Iceberg source.
     * This is a candidate descriptor, not a read grant. The ordinary verifier still denies it.
     */
    @Internal
    public static DataSplit sealIcebergEqualityCandidate(DataSplit base, List<DeleteFileDetail> deletes) {
        var receipt = require(base);
        if (!base.hasIcebergExactTableRoot()) throw unsupportedIcebergEquality();
        var builder = base.toBuilder();
        builder.getFileDetailBuilder().getIcebergBuilder().addAllDeleteFiles(deletes);
        var candidate = builder.build();
        requireIcebergEqualityDependencies(candidate, receipt);
        return candidate.toBuilder().setSplitId(ID_PREFIX + identity(candidate, receipt)).build();
    }

    /** Inspects a sealed candidate for later same-task admission; never opens a reader. */
    @Internal
    public static ExactObjectRevision inspectIcebergEqualityCandidate(DataSplit candidate) {
        if (candidate.hasExternalIcebergRead()) {
            throw new IllegalArgumentException("External Iceberg binding requires its independently qualified reader");
        }
        if (!candidate.hasExactSourceRevision() || !candidate.hasIcebergExactTableRoot()) {
            throw unsupportedIcebergEquality();
        }
        var receipt = ObjectRevisionCodec.decode(candidate.getExactSourceRevision());
        requireIcebergEqualityDependencies(candidate, receipt);
        if (!candidate.getSplitId().startsWith(ID_PREFIX)
                || !Sha256Digests.equalSha256(identity(candidate, receipt),
                        candidate.getSplitId().substring(ID_PREFIX.length()))) {
            throw unsupportedIcebergEquality();
        }
        return receipt;
    }

    /** Seals only a private v2 mixed candidate; existing equality and ordinary admission still reject it. */
    @Internal
    public static DataSplit sealIcebergMixedCandidate(DataSplit base, List<DeleteFileDetail> deletes) {
        var receipt = require(base);
        if (!base.hasIcebergExactTableRoot()) throw unsupportedIcebergMixed();
        var candidate = mixedShape(base, deletes);
        requireIcebergMixedDependencies(candidate, receipt);
        return candidate.toBuilder().setSplitId(ID_PREFIX + identity(candidate, receipt)).build();
    }

    /** Verifies the exact original mixed dependency enrollment without opening any provider. */
    @Internal
    public static ExactObjectRevision inspectIcebergMixedCandidate(DataSplit candidate) {
        if (candidate.hasExternalIcebergRead()) {
            throw new IllegalArgumentException("External Iceberg binding requires its independently qualified reader");
        }
        if (!candidate.hasExactSourceRevision() || !candidate.hasIcebergExactTableRoot()) {
            throw unsupportedIcebergMixed();
        }
        var receipt = ObjectRevisionCodec.decode(candidate.getExactSourceRevision());
        requireIcebergMixedDependencies(candidate, receipt);
        if (!candidate.getSplitId().startsWith(ID_PREFIX)
                || !Sha256Digests.equalSha256(identity(candidate, receipt),
                        candidate.getSplitId().substring(ID_PREFIX.length()))) {
            throw unsupportedIcebergMixed();
        }
        return receipt;
    }

    /** Seals the typed read-only external shape without constructing a managed mixed candidate. */
    @Internal
    public static DataSplit sealExternalIcebergMixedCandidate(DataSplit base, List<DeleteFileDetail> deletes,
            org.pangrova.protocol.v2.ExternalIcebergReadRegistration external) {
        var receipt = require(base);
        var mixed = mixedShape(base, deletes);
        requireIcebergMixedDependencies(mixed, receipt);
        var candidate = mixed.toBuilder().setExternalIcebergRead(external).build();
        requireExternalBinding(candidate, receipt);
        return candidate.toBuilder().setSplitId(ID_PREFIX + identity(candidate, receipt)).build();
    }

    private static DataSplit mixedShape(DataSplit base, List<DeleteFileDetail> deletes) {
        var builder = base.toBuilder();
        builder.getFileDetailBuilder().getIcebergBuilder().addAllDeleteFiles(deletes);
        return builder.build();
    }

    /** Shape and identity only. The original enrolled Worker and read lease are required separately. */
    @Internal
    public static ExactObjectRevision inspectExternalIcebergMixedCandidate(DataSplit candidate) {
        var receipt = ObjectRevisionCodec.decode(candidate.getExactSourceRevision());
        requireExternalBinding(candidate, receipt);
        requireIcebergMixedDependencies(candidate, receipt);
        if (!candidate.getSplitId().startsWith(ID_PREFIX)
                || !Sha256Digests.equalSha256(identity(candidate, receipt),
                        candidate.getSplitId().substring(ID_PREFIX.length()))) {
            throw unsupportedIcebergMixed();
        }
        var unmarked = candidate.toBuilder().clearExternalIcebergRead().build();
        inspectIcebergMixedCandidate(unmarked.toBuilder().setSplitId(ID_PREFIX + identity(unmarked, receipt)).build());
        return receipt;
    }

    private static void requireExternalBinding(DataSplit candidate, ExactObjectRevision receipt) {
        var external = candidate.getExternalIcebergRead();
        if (candidate.hasExternalPaimonRead() || !candidate.hasExternalIcebergRead()
                || !candidate.hasIcebergExactTableRoot()
                || !ConnectorFormat.ICEBERG.connectorId().equals(candidate.getConnectorId())
                || external.getRegistrationId().isBlank() || external.getRegistrationId().length() > 128
                || !external.getRegistrationId().matches("[A-Za-z0-9_-]+")
                || external.getRegistrationSha256().size() != 32 || !external.getUnknownFields().asMap().isEmpty()) {
            throw unsupportedIcebergMixed();
        }
        String provider = receipt.provider().name().toLowerCase(Locale.ROOT);
        if (StorageObjectScope.canonical(provider, external.getExternalRoot()).getPath().length() <= 1) {
            throw unsupportedIcebergMixed();
        }
        StorageObjectScope.contained(provider, external.getExternalRoot(), candidate.getIcebergExactTableRoot());
    }

    private static void requireIcebergMixedDependencies(DataSplit candidate, ExactObjectRevision data) {
        var iceberg = candidate.getFileDetail().getIceberg();
        var equalityOnly = candidate.toBuilder();
        var equality = equalityOnly.getFileDetailBuilder().getIcebergBuilder().clearDeleteFiles();
        String previous = null;
        Long dataRecords = null;
        for (var file : iceberg.getDeleteFilesList()) {
            String location = file.getOpaqueLocation();
            if (previous != null && Utf8Order.compareUnsigned(previous, location) >= 0) {
                throw unsupportedIcebergMixed();
            }
            previous = location;
            if (file.getDeleteType() == DeleteFileType.DELETE_FILE_TYPE_EQUALITY) {
                equality.addDeleteFiles(file);
                continue;
            }
            long rows = requireIcebergPositionDependency(candidate, data, file);
            if (dataRecords != null && dataRecords != rows) throw unsupportedIcebergMixed();
            dataRecords = rows;
        }
        if (dataRecords == null) throw unsupportedIcebergMixed();
        requireIcebergEqualityDependencies(equalityOnly.build(), data);
    }

    private static long requireIcebergPositionDependency(DataSplit candidate, ExactObjectRevision data,
            DeleteFileDetail file) {
        var evidence = file.getPositionDependency();
        if (file.getDeleteType() != DeleteFileType.DELETE_FILE_TYPE_POSITION || file.hasEqualityDependency()
                || !file.hasPositionDependency() || !evidence.hasOriginalRevision()
                || !evidence.hasDataRecordCount() || evidence.getDataRecordCount() < 0
                || !file.getUnknownFields().asMap().isEmpty() || !evidence.getUnknownFields().asMap().isEmpty()
                || file.getEqualityFieldsCount() != 0 || file.getEqualityFieldIdsCount() != 0
                || !file.getDeletionVectorLocation().isEmpty() || evidence.getContentSha256().size() != 32
                || file.getOpaqueLocation().equals(candidate.getOpaqueLocation()) || file.getFileSize() <= 0
                || file.getRecordCount() < 0
                || file.getDataSequenceNumber() < candidate.getFileDetail().getIceberg().getDataSequenceNumber()) {
            throw unsupportedIcebergMixed();
        }
        var original = ObjectRevisionCodec.decode(evidence.getOriginalRevision());
        if (original.provider() != data.provider() || !original.scopeSha256().equals(data.scopeSha256())
                || original.sizeBytes() != file.getFileSize()) {
            throw unsupportedIcebergMixed();
        }
        StorageObjectScope.object(data.provider().name().toLowerCase(Locale.ROOT),
                candidate.getIcebergExactTableRoot(), file.getOpaqueLocation());
        requireCanonicalUri(file.getOpaqueLocation(), original);
        return evidence.getDataRecordCount();
    }

    private static IllegalArgumentException unsupportedIcebergMixed() {
        return new IllegalArgumentException("Expected original exact Iceberg mixed delete dependency evidence");
    }

    private static void requireIcebergEqualityDependencies(DataSplit candidate, ExactObjectRevision data) {
        var detail = candidate.getFileDetail();
        var iceberg = detail.getIceberg();
        var base = candidate.toBuilder().setFileDetail(
                detail.toBuilder().setIceberg(iceberg.toBuilder().clearDeleteFiles())).build();
        requireShape(base, data);
        String root = candidate.getIcebergExactTableRoot();
        String provider = data.provider().name().toLowerCase(Locale.ROOT);
        if (iceberg.getDeleteFilesCount() == 0 || iceberg.getDataSequenceNumber() < 0) {
            throw unsupportedIcebergEquality();
        }
        String previous = null;
        for (var file : iceberg.getDeleteFilesList()) {
            String location = file.getOpaqueLocation();
            var evidence = file.getEqualityDependency();
            int arity = evidence.getFieldsCount();
            if (file.getDeleteType() != DeleteFileType.DELETE_FILE_TYPE_EQUALITY
                    || !file.hasEqualityDependency() || file.hasPositionDependency() || !evidence.hasOriginalRevision()
                    || !file.getUnknownFields().asMap().isEmpty() || !evidence.getUnknownFields().asMap().isEmpty()
                    || file.getRecordCount() < 0 || file.getFileSize() <= 0
                    || file.getDataSequenceNumber() <= iceberg.getDataSequenceNumber()
                    || !file.getDeletionVectorLocation().isEmpty() || evidence.getContentSha256().size() != 32
                    || location.equals(candidate.getOpaqueLocation())
                    || (previous != null && Utf8Order.compareUnsigned(previous, location) >= 0)
                    || arity == 0 || arity != file.getEqualityFieldIdsCount()
                    || arity != file.getEqualityFieldsCount()) {
                throw unsupportedIcebergEquality();
            }
            var original = ObjectRevisionCodec.decode(evidence.getOriginalRevision());
            if (original.provider() != data.provider() || !original.scopeSha256().equals(data.scopeSha256())
                    || original.sizeBytes() != file.getFileSize()) {
                throw unsupportedIcebergEquality();
            }
            StorageObjectScope.object(provider, root, location);
            requireCanonicalUri(location, original);
            var ids = new HashSet<Integer>();
            var dataColumns = new HashSet<String>();
            var deleteColumns = new HashSet<String>();
            for (int index = 0; index < arity; ++index) {
                var field = evidence.getFields(index);
                if (!field.getUnknownFields().asMap().isEmpty()
                        || field.getFieldId() <= 0 || !ids.add(field.getFieldId())
                        || field.getFieldId() != file.getEqualityFieldIds(index)
                        || !field.getDataColumn().equals(file.getEqualityFields(index))
                        || !validIcebergEqualityColumn(field.getDataColumn()) || !dataColumns.add(field.getDataColumn())
                        || !validIcebergEqualityColumn(field.getDeleteColumn())
                        || !deleteColumns.add(field.getDeleteColumn())) {
                    throw unsupportedIcebergEquality();
                }
            }
            previous = location;
        }
    }

    private static boolean validIcebergEqualityColumn(String name) {
        return !name.isBlank() && name.length() <= 1024 && name.getBytes(StandardCharsets.UTF_8).length <= 1024
                && name.codePoints().noneMatch(Character::isISOControl);
    }

    private static IllegalArgumentException unsupportedIcebergEquality() {
        return new IllegalArgumentException("Expected original exact Iceberg equality dependency evidence");
    }

    /** Attaches the table-scoped namespace from an independently accepted Paimon publication. */
    public static DataSplit attachPaimon(DataSplit split, ExactObjectRevision revision, String tableRoot) {
        if (!ConnectorFormat.PAIMON.connectorId().equals(split.getConnectorId())) {
            throw new IllegalArgumentException("Expected Paimon split");
        }
        return attach(split, revision, Optional.of(tableRoot));
    }

    private static DataSplit attach(DataSplit split, ExactObjectRevision revision,
            Optional<String> tableRoot) {
        if (split.hasExactSourceRevision()) {
            if (!require(split).equals(revision) || !publicationRoot(split).equals(tableRoot)) {
                throw new IllegalArgumentException("An exact source-file receipt cannot be replaced");
            }
            return split;
        }
        if (isPaimonLogicalRead(split)) {
            String ordinary = DataSplitProtoCodec.stableSplitId(split.getConnectorId(), split.getSourceId(),
                    split.getSourceSnapshot(), split.getDataObjectId(), split.getOpaqueLocation(),
                    split.getStartOffset(), split.getLength());
            if (!ordinary.equals(split.getSplitId()) || publicationRoot(split).isPresent()) {
                throw new IllegalArgumentException("Paimon logical candidate must have its original unbound identity");
            }
        } else {
            DataSplitProtoCodec.requireStableSplitId(split);
        }
        var builder = split.toBuilder().setExactSourceRevision(ObjectRevisionCodec.encode(revision));
        if (tableRoot.isPresent()) {
            switch (org.pangrova.connector.api.enums.ConnectorFormat.fromConnectorId(split.getConnectorId())) {
                case PAIMON -> builder.setPaimonExactTableRoot(tableRoot.get());
                case ICEBERG -> builder.setIcebergExactTableRoot(tableRoot.get());
                default -> throw new IllegalArgumentException(
                        "Unsupported connector format: " + split.getConnectorId());
            }
        }
        var candidate = builder.build();
        requireShape(candidate, revision);
        return candidate.toBuilder().setSplitId(ID_PREFIX + identity(candidate, revision)).build();
    }

    /** Bind an external append file to both its original registration and its separate read inventory. */
    @Internal
    public static DataSplit sealExternalPaimon(DataSplit base,
            org.pangrova.protocol.v2.ExternalPaimonReadRegistration registration) {
        var revision = require(base);
        var marked = base.toBuilder().setExternalPaimonRead(registration).build();
        var sealed = marked.toBuilder().setSplitId(ID_PREFIX + identity(marked, revision)).build();
        inspectExternalPaimon(sealed);
        return sealed;
    }

    /** Verifies a descriptor only. The current task and signed Worker read owner remain mandatory. */
    @Internal
    public static ExactObjectRevision inspectExternalPaimon(DataSplit split) {
        var marker = split.getExternalPaimonRead();
        if (!split.hasExternalPaimonRead() || split.hasExternalIcebergRead() || !split.hasPaimonExactTableRoot()
                || !split.hasExactSourceRevision() || isPaimonLogicalRead(split)
                || !marker.getRegistrationId().matches("[A-Za-z0-9_-]{1,128}")
                || !marker.getUnknownFields().asMap().isEmpty() || marker.getRegistrationSha256().size() != 32
                || marker.getClosureSha256().size() != 32 || split.getPartitionValuesCount() != 0) {
            throw new IllegalArgumentException("Invalid external Paimon read marker");
        }
        var revision = ObjectRevisionCodec.decode(split.getExactSourceRevision());
        StorageObjectScope.contained("oss", marker.getExternalRoot(), split.getPaimonExactTableRoot());
        requireShape(split, revision);
        if (revision.provider() != StorageType.OSS
                || !(ID_PREFIX + identity(split, revision)).equals(split.getSplitId())) {
            throw new IllegalArgumentException("External Paimon split differs from its original receipt");
        }
        return revision;
    }

    /** Only managed, independently visible whole-file reads can supply an exact scalar pruning key. */
    public static List<String> indexPruningFilePaths(DataSplit split) {
        if (!ExactScalarIndexHints.eligible(split)) return List.of();
        require(split);
        return List.of(split.getOpaqueLocation());
    }

    /** Returns the admitted shape and version identity, without claiming the catalog retains that object. */
    public static ExactObjectRevision require(DataSplit split) {
        if (split.hasExternalPaimonRead()) {
            throw new IllegalArgumentException("External Paimon requires its independently qualified reader");
        }
        if (split.hasExternalIcebergRead()) {
            throw new IllegalArgumentException("External Iceberg binding requires its independently qualified reader");
        }
        if (!split.hasExactSourceRevision()) {
            throw new IllegalArgumentException("Source split lacks its exact immutable object revision");
        }
        var receipt = ObjectRevisionCodec.decode(split.getExactSourceRevision());
        var original = ExactScalarIndexHints.original(split);
        requireShape(original, receipt);
        if (!split.getSplitId().startsWith(ID_PREFIX) || !Sha256Digests.equalSha256(identity(original, receipt),
                split.getSplitId().substring(ID_PREFIX.length()))) {
            throw new IllegalArgumentException("Exact source-file split identity differs from its original version");
        }
        return receipt;
    }

    /**
     * Original, format-tagged publication namespace. This only interprets the
     * typed descriptor; it neither proves retained membership nor qualifies a
     * storage provider or a particular Native reader.
     */
    public record PublicationScope(ConnectorFormat format, String tableRoot) {
        /** Canonical filesystem profile for this exact publication namespace. */
        public String scopeProfile() {
            return switch (format) {
                case ICEBERG -> ICEBERG_REVISION_PROFILE;
                case PAIMON -> PAIMON_REVISION_PROFILE;
                case LANCE -> LANCE_REVISION_PROFILE;
            };
        }
    }

    /** Decode only the original typed publication field, if present. */
    public static Optional<PublicationScope> publicationScope(DataSplit split) {
        int roots = (split.hasIcebergExactTableRoot() ? 1 : 0)
                + (split.hasPaimonExactTableRoot() ? 1 : 0)
                + (split.hasLanceExactTableRoot() ? 1 : 0);
        if (roots > 1) {
            throw new IllegalArgumentException("Exact publication has conflicting table roots");
        }
        if (split.hasPaimonExactTableRoot()) {
            return Optional.of(new PublicationScope(ConnectorFormat.PAIMON, split.getPaimonExactTableRoot()));
        }
        if (split.hasLanceExactTableRoot()) {
            return Optional.of(new PublicationScope(ConnectorFormat.LANCE, split.getLanceExactTableRoot()));
        }
        return split.hasIcebergExactTableRoot()
                ? Optional.of(new PublicationScope(ConnectorFormat.ICEBERG, split.getIcebergExactTableRoot()))
                : Optional.empty();
    }

    /** Returns the original format-specific publication root carried by a serving split. */
    public static Optional<String> publicationRoot(DataSplit split) {
        return publicationScope(split).map(PublicationScope::tableRoot);
    }

    /** Interpret the canonical selected format at the protocol boundary. */
    public static ExactSourceLocatorKind locatorKind(String format) {
        return switch (ConnectorFormat.fromFormatName(format)) {
            case ICEBERG, PAIMON -> ExactSourceLocatorKind.OBJECT_REVISION;
            case LANCE -> ExactSourceLocatorKind.MANIFEST_PARTITION;
        };
    }

    /**
     * Private physical-locator planning cohort, bound to the original immutable whole-object
     * receipt. A version-aware reader alone does not establish a stable physical row locator.
     * No public Dataset capability or Native execution authority follows from this record.
     */
    public record PhysicalLocatorPublication(ConnectorFormat format, StorageType provider, String scopeProfile,
            String tableRoot, String scopeSha256) {
        public PhysicalLocatorPublication {
            var domain = PhysicalLocatorDomain.forFormat(format);
            var scope = new PublicationScope(domain.format(), tableRoot);
            if (provider != StorageType.S3 || !scope.scopeProfile().equals(scopeProfile)
                    || !Sha256Digests.isSha256Hex(scopeSha256)) {
                throw new IllegalArgumentException("Unsupported physical-locator publication cohort");
            }
            URI root = StorageObjectScope.canonical(provider.name().toLowerCase(Locale.ROOT), tableRoot);
            if (root.getPath().length() <= 1 || tableRoot.endsWith("/")) {
                throw new IllegalArgumentException("Physical locator requires the exact publication table root");
            }
        }

        /** Restore the same private physical-locator cohort from an immutable retained logical source. */
        public static PhysicalLocatorPublication forSelectedSource(String format, String tableRoot,
                String scopeSha256) {
            var typedFormat = ConnectorFormat.fromFormatName(format);
            var scope = new PublicationScope(typedFormat, tableRoot);
            return new PhysicalLocatorPublication(typedFormat, StorageType.S3, scope.scopeProfile(),
                    tableRoot, scopeSha256);
        }

        /** Resolve the original immutable revision and whole-object row domain before committing a member. */
        public ExactObjectRevision requireReceipt(DataSplit split) {
            var revision = require(split);
            var domain = PhysicalLocatorDomain.forFormat(format);
            if (split.getFileDetail().getIndexEvalHintsCount() != 0
                    || revision.provider() != provider || !scopeSha256.equals(revision.scopeSha256())
                    || !publicationScope(split).filter(
                            new PublicationScope(domain.format(), tableRoot)::equals).isPresent()) {
                throw new IllegalArgumentException("Physical split differs from its qualified publication");
            }
            if (isPaimonLogicalRead(split)) {
                throw new IllegalArgumentException("Paimon logical merge has no stable physical row locator");
            }
            // require() already validated the domain's canonical whole-file shape.
            return revision;
        }
    }

    /** Existing unqualified split identities remain byte-for-byte unchanged. */
    static String requireIdentity(DataSplit split) {
        if (split.hasExternalPaimonRead()) inspectExternalPaimon(split);
        else require(split);
        return split.getSplitId();
    }

    /** Logical MOR uses complete, canonical immutable members, not a physical row locator. */
    public static boolean isPaimonMerge(DataSplit split) {
        return PaimonMergeExactSourceFileContract.isMerge(split);
    }

    /** A retained MOW file is logically filtered and is not an independently exportable physical locator. */
    public static boolean isPaimonMow(DataSplit split) {
        return PaimonMowExactSourceFileContract.isMow(split);
    }

    public static boolean isPaimonLogicalRead(DataSplit split) {
        return isPaimonMerge(split) || isPaimonMow(split);
    }

    /** Exact member receipts in the original canonical order; ordinary whole-file receipts remain singletons. */
    public static java.util.List<ExactObjectRevision> memberRevisions(DataSplit split) {
        var primary = require(split);
        if (isPaimonMow(split)) {
            var scan = split.getFileDetail().getPhysicalFileScan();
            return scan.hasDeletionVector() ? java.util.List.of(primary,
                    ObjectRevisionCodec.decode(scan.getDeletionVector().getExactRevision()))
                    : java.util.List.of(primary);
        }
        if (!isPaimonMerge(split)) return java.util.List.of(primary);
        var data = split.getFileDetail().getPaimon().getLsmLevelsList().stream()
                .flatMap(level -> level.getFilesList().stream())
                .map(file -> ObjectRevisionCodec.decode(file.getExactRevision()));
        return java.util.stream.Stream.concat(data,
                PaimonMergeExactSourceFileContract.sidecars(split).values().stream()).toList();
    }

    /** The same original order as memberRevisions, including a retained MOW dependent sidecar when present. */
    public static java.util.List<String> memberLocations(DataSplit split) {
        require(split);
        if (isPaimonMow(split)) {
            var scan = split.getFileDetail().getPhysicalFileScan();
            return scan.hasDeletionVector() ? java.util.List.of(split.getOpaqueLocation(),
                    scan.getDeletionVector().getOpaqueLocation()) : java.util.List.of(split.getOpaqueLocation());
        }
        if (isPaimonMerge(split)) {
            var data = split.getFileDetail().getPaimon().getLsmLevelsList().stream()
                    .flatMap(level -> level.getFilesList().stream())
                    .map(org.pangrova.protocol.v2.PhysicalFileReference::getOpaqueLocation);
            return java.util.stream.Stream.concat(data,
                    PaimonMergeExactSourceFileContract.sidecars(split).keySet().stream()).toList();
        }
        return java.util.List.of(split.getOpaqueLocation());
    }

    /** Recognize managed OSS independently of task admission or local credential resolution. */
    public static boolean isManagedOssParquetRead(DataSplit split) {
        return ExactScalarIndexHints.eligible(split) && split.getExactSourceRevision().getProvider()
                == org.pangrova.protocol.v2.ExactObjectRevisionRef.Provider.PROVIDER_OSS;
    }

    /** A Worker-local OSS lease can serve only one exact catalog, table, snapshot and object scope. */
    public static void requireManagedOssReadCohort(List<DataSplit> splits) {
        if (splits.isEmpty()) {
            throw new IllegalArgumentException("Managed OSS read requires an original file");
        }
        var first = splits.get(0);
        var seen = new HashSet<String>();
        for (var split : splits) {
            if (!isManagedOssParquetRead(split) || !split.getCatalog().equals(first.getCatalog())
                    || !split.getSourceId().equals(first.getSourceId())
                    || !split.getSourceSnapshot().equals(first.getSourceSnapshot())
                    || !publicationScope(split).equals(publicationScope(first))
                    || !split.getExactSourceRevision().getScopeSha256()
                            .equals(first.getExactSourceRevision().getScopeSha256())
                    || !seen.add(split.getOpaqueLocation())) {
                throw new IllegalArgumentException("Managed OSS read requires distinct files from one publication");
            }
            require(split);
        }
    }

    /** The qualified S3 whole-file read consumes its original publication receipt under a local Worker lease. */
    public static void requireTaskReaderSupported(DataSplit split, TaskKind kind) {
        if (kind == TaskKind.TASK_KIND_READ && publicationScope(split)
                .filter(scope -> scope.format() != ConnectorFormat.LANCE).isPresent()) {
            if (require(split).provider() == StorageType.S3) return;
        }
        requireOrdinaryReaderSupported(split);
    }

    /** Whether the selected descriptor requires an original immutable file reader. */
    public static boolean requiresExactFileReader(DataSplit split) {
        return split.hasExternalPaimonRead() || split.hasExternalIcebergRead()
                || publicationRoot(split).isPresent() || split.hasExactSourceRevision()
                || split.getSplitId().startsWith(ID_PREFIX)
                || PaimonMergeExactSourceFileContract.hasMemberRevisions(split)
                || PaimonMowExactSourceFileContract.hasSidecarRevision(split)
                || split.getFileDetail().getIndexEvalHintsList().stream()
                        .anyMatch(hint -> hint.hasOriginalRevision() || !hint.getIndexRootUri().isEmpty());
    }

    /** Exact selected partition metadata remains distinct from an ordinary unqualified Lance scan. */
    public static boolean requiresRetainedPartitionReader(DataSplit split) {
        if (!split.hasFileDetail() || !split.getFileDetail().hasScanPartition()) return false;
        var partition = split.getFileDetail().getScanPartition();
        return partition.hasExactReadReceipts() || (partition.hasAcceptedSnapshot()
                && !partition.getAcceptedSnapshot().getExactRevisionScopeSha256().isEmpty());
    }

    /** Path-only readers, including prefetch, must never open an exact split. */
    public static void requireOrdinaryReaderSupported(DataSplit split) {
        if (requiresExactFileReader(split)) {
            require(split);
            throw new IllegalArgumentException(
                    "Exact source-file revision requires a qualified version-aware Native reader");
        }
    }

    private static void requireShape(DataSplit split, ExactObjectRevision revision) {
        var domain = requireMatchingCatalog(split);
        var publication = publicationScope(split);
        if (publication.isPresent()) {
            var scope = publication.orElseThrow();
            String root = scope.tableRoot();
            if (!scope.format().connectorId().equals(split.getConnectorId()) || root.endsWith("/")) {
                throw new IllegalArgumentException("Exact publication requires its original table root");
            }
            StorageObjectScope.object(revision.provider().name().toLowerCase(Locale.ROOT), root,
                    split.getOpaqueLocation());
        }
        requireWholeObject(domain, split, revision);
        requireCanonicalUri(split.getOpaqueLocation(), revision);
    }

    private static PhysicalLocatorDomain requireMatchingCatalog(DataSplit split) {
        var catalog = split.getCatalog();
        if (!split.hasCatalog() || !split.getConnectorId().equals(catalog.getConnectorProvider())
                || catalog.getCatalogName().isBlank()
                || catalog.getCatalogIncarnationId().isBlank() || catalog.getCatalogRevision() <= 0
                || catalog.getConfigurationFingerprint().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || catalog.getConfigurationFingerprint().getDigest().size() != 32
                || !catalog.getConfigurationFingerprint().getUnknownFields().asMap().isEmpty()
                || split.getSourceId().isBlank() || !split.getUnknownFields().asMap().isEmpty()
                || !catalog.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Exact source-file receipt requires its matching catalog deployment");
        }
        return PhysicalLocatorDomain.forFormat(ConnectorFormat.fromConnectorId(split.getConnectorId()));
    }

    // Metadata uses the version-aware byte reader but never a Parquet reader or cache.
    private static void requireWholeObject(
            PhysicalLocatorDomain domain, DataSplit split, ExactObjectRevision revision) {
        BiConsumer<DataSplit, ExactObjectRevision> validator = switch (domain) {
            case ICEBERG_SNAPSHOT -> ExactSourceReadContract::requireIcebergObject;
            case PAIMON_APPEND -> PaimonExactSourceFileContract::requireShape;
        };
        validator.accept(split, revision);
    }

    private static void requireIcebergObject(DataSplit split, ExactObjectRevision revision) {
        if (!split.hasFileDetail()) {
            throw new IllegalArgumentException("Exact source-file receipt requires its typed whole-file detail");
        }
        var detail = split.getFileDetail();
        if (detail.hasSystemTable()) {
            var kind = detail.getSystemTable().getKind();
            String suffix = switch (kind) {
                case ICEBERG_SNAPSHOTS -> "$snapshots";
                case ICEBERG_REFS -> "$refs";
                case ICEBERG_HISTORY -> "$history";
                default -> throw new IllegalArgumentException("Unsupported exact Iceberg metadata table");
            };
            var expected = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_METADATA_JSON);
            expected.getSystemTableBuilder().setKind(kind);
            if (!split.hasIcebergExactTableRoot() || revision.provider() != StorageType.S3
                    || !split.getSourceId().endsWith(suffix) || !detail.equals(expected.build())
                    || !split.getOpaqueLocation().equals(split.getDataObjectId())
                    || !split.getOpaqueLocation().equals(split.getSourceSnapshot())
                    || split.getPartitionValuesCount() != 0 || split.getStartOffset() != 0
                    || split.getLength() <= 0 || split.getLength() != revision.sizeBytes()) {
                throw new IllegalArgumentException("Exact Iceberg metadata requires the complete accepted JSON object");
            }
            return;
        }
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

    static void requireCanonicalUri(String location, ExactObjectRevision revision) {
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
        if (split.hasPaimonExactTableRoot()) {
            field(digest, PAIMON_REVISION_PROFILE);
            field(digest, split.getPaimonExactTableRoot());
        }
        if (split.hasIcebergExactTableRoot()) {
            field(digest, ICEBERG_REVISION_PROFILE);
            field(digest, split.getIcebergExactTableRoot());
            if (split.getFileDetail().hasSystemTable()) {
                field(digest, "iceberg-metadata-json-v1");
                field(digest, split.getFileDetail().toByteArray());
            } else {
                field(digest, split.getFileDetail().getIceberg().toByteArray());
                field(digest, split.getFileDetail().getSchemaEvolution().toByteArray());
            }
        }
        if (split.hasExternalIcebergRead()) {
            var external = split.getExternalIcebergRead();
            field(digest, EXTERNAL_ICEBERG_READ_DOMAIN);
            field(digest, external.getExternalRoot());
            field(digest, external.getRegistrationId());
            field(digest, external.getRegistrationSha256().toByteArray());
        }
        if (split.hasExternalPaimonRead()) {
            var external = split.getExternalPaimonRead();
            field(digest, "paimon-external-v161-read-v1");
            field(digest, external.getExternalRoot());
            field(digest, external.getRegistrationId());
            field(digest, external.getRegistrationSha256().toByteArray());
            field(digest, external.getClosureSha256().toByteArray());
        }
        boolean paimon = ConnectorFormat.PAIMON.connectorId().equals(split.getConnectorId());
        if (paimon) {
            // Preserve the already committed Iceberg v1 identity. Paimon's new private
            // cohort also commits its exact physical schema/row/partition declaration.
            field(digest, isPaimonMerge(split) ? "paimon-primary-key-mor-v1"
                    : isPaimonMow(split) ? "paimon-primary-key-mow-v1" : "paimon-append-whole-file-v1");
            field(digest, split.getFileDetail().toByteArray());
        }
        if (paimon || split.hasIcebergExactTableRoot()) {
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
