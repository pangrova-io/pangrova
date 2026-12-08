package org.pangrova.ai.control.feature;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.Objects;

/**
 * Internal immutable physical member identity. A manifest partition is not a provider object:
 * carrier objects are independently selected by the real format SDK at read time.
 */
@Internal
public sealed interface DatasetPhysicalLocator {
    enum Domain { OBJECT_REVISION, MANIFEST_PARTITION }

    /** The currently qualified physical descriptor domain, not a public serving capability. */
    static Domain domainFor(ConnectorFormat format) {
        return switch (format) {
            case ICEBERG, PAIMON -> Domain.OBJECT_REVISION;
            case LANCE -> Domain.MANIFEST_PARTITION;
        };
    }

    /** Exact uniqueness key inside one already-enrolled source publication. */
    record Identity(Domain domain, String key, String revision) {}

    Identity identity();

    String memberId(String datasetManifest, GenerationSplit split);

    /** Conservative retained descriptor and typed uniqueness-key cost. */
    default long retainedBytes(GenerationSplit split) {
        var identity = identity();
        return 2L * split.canonicalSplitBase64().length()
                + identity.key().getBytes(StandardCharsets.UTF_8).length
                + identity.revision().getBytes(StandardCharsets.UTF_8).length;
    }

    record WholeObject(ExactObjectRevision revision) implements DatasetPhysicalLocator {
        public WholeObject {
            Objects.requireNonNull(revision);
        }

        @Override
        public Identity identity() {
            return new Identity(Domain.OBJECT_REVISION, revision.objectKey(), revision.versionId());
        }

        @Override
        public String memberId(String datasetManifest, GenerationSplit split) {
            // Whole-object commitments remain identical across locator-domain expansion.
            return DatasetPhysicalManifest.memberId(datasetManifest, revision, split);
        }
    }

    /** The accepted manifest fixes the complete partition membership and row domain, not the projection. */
    record ManifestPartition(SourceRetentionIdentity publication, long partitionId, long physicalRows)
            implements DatasetPhysicalLocator {
        public ManifestPartition {
            Objects.requireNonNull(publication);
            if (partitionId < 0 || partitionId >= NativeDatasetReadReceiptPort.PARTITION_ID_LIMIT
                    || physicalRows < 0 || physicalRows > NativeDatasetReadReceiptPort.MAX_PARTITION_ROWS) {
                throw new IllegalArgumentException("Invalid immutable manifest partition extent");
            }
        }

        @Override
        public Identity identity() {
            // A single frozen manifest may contain multiple partitions in a shared carrier object.
            return new Identity(Domain.MANIFEST_PARTITION, publication.membershipId() + ":" + partitionId,
                    publication.manifestSha256());
        }

        @Override
        public String memberId(String datasetManifest, GenerationSplit split) {
            var hash = Sha256Digests.sha256();
            var key = identity();
            for (String field : new String[] {"dataset-physical-partition-v1", datasetManifest,
                    key.key(), key.revision(), publication.schemaSha256(), Long.toString(publication.version()),
                    Long.toString(physicalRows)}) {
                Sha256Digests.updateUtf8Frame(hash, field);
            }
            byte[] bytes = split.canonicalSplitBytes();
            hash.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
            hash.update(bytes);
            return HexFormat.of().formatHex(hash.digest());
        }
    }

    /** Bind only canonical source-selection metadata. No receipt hydration or read grant occurs here. */
    @FunctionalInterface
    interface Publication {
        DatasetPhysicalLocator require(DataSplit split);
    }

    /** Select the private, format-specific row domain once per enrolled source. */
    static Publication forVersion(TrainingDatasetLifecycleStore.Version version, String scopeSha256) {
        var source = version.definition().source();
        return switch (domainFor(ConnectorFormat.fromFormatName(source.format()))) {
            case OBJECT_REVISION -> {
                var publication = ExactSourceReadContract.PhysicalLocatorPublication.forSelectedSource(
                        source.format(), source.location(), scopeSha256);
                yield split -> new WholeObject(publication.requireReceipt(split));
            }
            case MANIFEST_PARTITION -> {
                var root = StorageObjectScope.canonical("s3", source.location());
                if (root.getPath().length() <= 1 || source.location().endsWith("/")
                        || !Sha256Digests.isSha256Hex(scopeSha256)) {
                    throw new IllegalArgumentException("Partition locator requires an exact managed source scope");
                }
                yield split -> requirePartition(version, scopeSha256, split);
            }
        };
    }

    private static ManifestPartition requirePartition(TrainingDatasetLifecycleStore.Version version,
            String scopeSha256, DataSplit split) {
        var source = version.definition().source();
        var detail = split.getFileDetail();
        var partition = detail.getScanPartition();
        requirePartitionShape(split);
        DataSplitProtoCodec.requireStableSplitId(split);
        var ref = partition.getAcceptedSnapshot();
        var accepted = SourceSnapshotCodec.decode(ref, split.getCatalog());
        var publication = SourceRetentionIdentity.from(accepted);
        requireAcceptedPublication(version, scopeSha256, accepted);
        if (!accepted.datasetUri().equals(split.getOpaqueLocation())
                || !partition.getManifestSha256().equals(ref.getManifestSha256())
                || !partition.getPhysicalSchemaSha256().equals(ref.getPhysicalSchemaSha256())
                || !split.getDataObjectId().equals(source.uuid() + ":" + source.snapshot() + ":"
                        + partition.getPartitionId())) {
            throw new IllegalArgumentException("Partition locator differs from its immutable partition identity");
        }
        return new ManifestPartition(publication, partition.getPartitionId(), partition.getPhysicalRows());
    }

    private static void requirePartitionShape(DataSplit split) {
        var detail = split.getFileDetail();
        var partition = detail.getScanPartition();
        requireLogicalRange(split);
        if (!split.hasFileDetail() || !detail.hasScanPartition()
                || detail.getFileFormat() != FileFormat.FILE_FORMAT_LANCE || partition.hasExactReadReceipts()
                || !partition.hasAcceptedSnapshot() || detail.hasSchemaEvolution()
                || detail.hasSchemaDescriptorRef() || detail.hasPhysicalFileScan()
                || detail.getRequiredSubfieldsCount() != 0 || detail.getIndexEvalHintsCount() != 0) {
            throw new IllegalArgumentException("Expected frozen unhydrated Native partition metadata");
        }
    }

    private static void requireLogicalRange(DataSplit split) {
        if (!split.hasCatalog() || split.hasExactSourceRevision()
                || ExactSourceReadContract.publicationScope(split).isPresent()
                || split.getStartOffset() != 0 || split.getLength() != 0 || split.getPartitionValuesCount() != 0) {
            throw new IllegalArgumentException("Manifest partition cannot represent a byte-range object receipt");
        }
    }

    /** Verify the original accepted scope independently of a member, including a zero-partition publication. */
    static void requireAcceptedPublication(TrainingDatasetLifecycleStore.Version version,
            String scopeSha256, org.pangrova.connector.api.metadata.AcceptedSourceSnapshot accepted) {
        var source = version.definition().source();
        var publication = SourceRetentionIdentity.from(accepted);
        String readIdentity = "lance-v1:" + publication.membershipId() + ":" + publication.manifestSha256();
        if (!accepted.tenant().equals(version.definition().key().id().tenantId())
                || !accepted.tableId().equals(source.uuid()) || !accepted.datasetUri().equals(source.location())
                || !Long.toString(accepted.version()).equals(source.snapshot())
                || !publication.schemaSha256().equals(source.schemaFingerprint())
                || !scopeSha256.equals(accepted.exactRevisionScopeSha256())
                || !readIdentity.equals(version.snapshot().orElseThrow().sourceReadIdentity())) {
            throw new IllegalArgumentException("Partition locator differs from selected retained publication");
        }
    }
}
