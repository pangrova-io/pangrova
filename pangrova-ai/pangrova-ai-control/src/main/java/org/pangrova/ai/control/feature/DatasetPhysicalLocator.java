package org.pangrova.ai.control.feature;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.catalog.NativeRealtimeHistoryReadCodec;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.Objects;
import org.pangrova.ai.control.enums.DatasetPhysicalLocatorDomain;

/**
 * Internal immutable physical member identity. A manifest partition is not a provider object:
 * carrier objects are independently selected by the real format SDK at read time.
 */
@Internal
public sealed interface DatasetPhysicalLocator {
    /** Exact uniqueness key inside one already-enrolled source publication. */
    record Identity(DatasetPhysicalLocatorDomain domain, String key, String revision) {}

    Identity identity();

    /** Hashes the already canonical descriptor bytes from the current member verification. */
    String memberId(String datasetManifest, byte[] canonicalSplit);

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
            return new Identity(DatasetPhysicalLocatorDomain.OBJECT_REVISION, revision.objectKey(),
                    revision.versionId());
        }

        @Override
        public String memberId(String datasetManifest, byte[] canonicalSplit) {
            // Whole-object commitments remain identical across locator-domain expansion.
            return DatasetPhysicalManifest.memberId(datasetManifest, revision, canonicalSplit);
        }
    }

    /** The accepted manifest fixes the complete partition membership and row domain, not the projection. */
    record ManifestPartition(SourceSnapshotCodec.PublicationIdentity publication, long partitionId, long physicalRows)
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
            return new Identity(DatasetPhysicalLocatorDomain.MANIFEST_PARTITION,
                    publication.membershipId() + ":" + partitionId, publication.manifestSha256());
        }

        @Override
        public String memberId(String datasetManifest, byte[] canonicalSplit) {
            var hash = Sha256Digests.sha256();
            var key = identity();
            for (String field : new String[] {"dataset-physical-partition-v1", datasetManifest,
                    key.key(), key.revision(), publication.schemaSha256(), Long.toString(publication.version()),
                    Long.toString(physicalRows)}) {
                Sha256Digests.updateUtf8Frame(hash, field);
            }
            hash.update(ByteBuffer.allocate(Integer.BYTES).putInt(canonicalSplit.length).array());
            hash.update(canonicalSplit);
            return HexFormat.of().formatHex(hash.digest());
        }
    }

    /** The original committed stage is one indivisible fixed history member, not a row locator. */
    record RealtimeHistoryStage(String commitSha256, String stageSha256, String revisionSha256)
            implements DatasetPhysicalLocator {
        public RealtimeHistoryStage {
            if (!Sha256Digests.isSha256Hex(commitSha256) || !Sha256Digests.isSha256Hex(stageSha256)
                    || !Sha256Digests.isSha256Hex(revisionSha256)) {
                throw new IllegalArgumentException("Incomplete committed history stage identity");
            }
        }

        @Override
        public Identity identity() {
            return new Identity(DatasetPhysicalLocatorDomain.REALTIME_HISTORY_STAGE,
                    commitSha256 + ":" + stageSha256, revisionSha256);
        }

        @Override
        public String memberId(String datasetManifest, byte[] canonicalSplit) {
            var hash = Sha256Digests.sha256();
            for (String value : new String[] {"dataset-realtime-history-stage-v1", datasetManifest,
                    commitSha256, stageSha256, revisionSha256}) {
                Sha256Digests.updateUtf8Frame(hash, value);
            }
            hash.update(ByteBuffer.allocate(Integer.BYTES).putInt(canonicalSplit.length).array());
            hash.update(canonicalSplit);
            return HexFormat.of().formatHex(hash.digest());
        }
    }

    /** Bind the original complete event-stage physical cohort to the existing immutable Dataset owner. */
    static Publication forRealtimeHistory(DatasetRealtimeHistorySelector selector, DatasetSourceHold hold,
            String scopeSha256) {
        selector.requireHold(hold);
        if (!Sha256Digests.equalSha256(selector.exactScopeSha256(), scopeSha256)) {
            throw new IllegalArgumentException("History stage differs from its held physical scope");
        }
        return split -> {
            if (!split.hasFileDetail() || !split.getFileDetail().hasLanceRealtimeHistory() || !split.hasCatalog()) {
                throw new IllegalArgumentException("Expected a complete retained history stage descriptor");
            }
            var selection = split.getFileDetail().getLanceRealtimeHistory();
            NativeRealtimeHistoryReadCodec.requireSelection(selection, split.getCatalog());
            var original = SourceSnapshotCodec.publication(selection.getStage().getAcceptedBase(), split.getCatalog());
            var stage = selection.getStage();
            var hex = HexFormat.of();
            var commit = hex.formatHex(stage.getCommitFingerprint().toByteArray());
            if (!selector.base().equals(original.identity())
                    || !Sha256Digests.equalSha256(scopeSha256, original.exactRevisionScopeSha256())
                    || !hold.source().uuid().equals(original.tableId())
                    || !hold.source().location().equals(original.datasetUri())
                    || !Sha256Digests.equalSha256(commit, selector.commitFingerprint())
                    || !selector.source().provider().equals(stage.getSourceProvider())
                    || !selector.source().incarnation().equals(stage.getSourceIncarnation())
                    || !NativeRealtimeHistoryReadCodec.split(selector.sourceId(), selection, split.getCatalog())
                            .equals(split)) {
                throw new IllegalArgumentException("History stage differs from its immutable retained selection");
            }
            return new RealtimeHistoryStage(commit, hex.formatHex(stage.getStageSha256().toByteArray()),
                    NativeRealtimeHistoryReadCodec.selectionSha256(
                            selection.toBuilder().clearPhysicalProjection()
                                    .clearImmutableRetentionUntilEpochMs().build()));
        };
    }

    /** Bind only canonical source-selection metadata. No receipt hydration or read grant occurs here. */
    @FunctionalInterface
    interface Publication {
        DatasetPhysicalLocator require(DataSplit split);
    }

    /** Select the private, format-specific row domain once per enrolled source. */
    static Publication forVersion(TrainingDatasetLifecycleStore.Version version, String scopeSha256) {
        var source = version.definition().source();
        return publication(version.definition().key().id().tenantId(), source,
                version.snapshot().orElseThrow().sourceReadIdentity(), scopeSha256);
    }

    static Publication forOccurrence(String tenant, DatasetPhysicalSourceVector.Occurrence occurrence) {
        return publication(tenant, occurrence.hold().source(), occurrence.hold().readIdentity(),
                occurrence.scopeSha256());
    }

    private static Publication publication(String tenant, TrainingDatasetLifecycleStore.Source source,
            String readIdentity, String scopeSha256) {
        return switch (ExactSourceReadContract.locatorKind(source.format())) {
            case OBJECT_REVISION -> {
                var publication = ExactSourceReadContract.PhysicalLocatorPublication.forSelectedSource(
                        source.format(), source.location(), scopeSha256);
                yield split -> new WholeObject(publication.requireReceipt(split));
            }
            case MANIFEST_PARTITION -> {
                var scheme = StorageObjectScope.requireRemoteProvider(source.location()).name()
                        .toLowerCase(java.util.Locale.ROOT);
                var root = StorageObjectScope.canonical(scheme, source.location());
                if (root.getPath().length() <= 1 || source.location().endsWith("/")
                        || !Sha256Digests.isSha256Hex(scopeSha256)) {
                    throw new IllegalArgumentException("Partition locator requires an exact managed source scope");
                }
                yield split -> requirePartition(tenant, source, readIdentity, scopeSha256, split);
            }
        };
    }

    /** Verify one enrolled source of an immutable vector without replacing the original member identity. */
    static ManifestPartition requireHeldPartition(String tenant, DatasetSourceHold hold,
            String scopeSha256, DataSplit split) {
        var source = hold.source();
        if (!source.id().equals(split.getSourceId()) || !source.snapshot().equals(split.getSourceSnapshot())
                || !split.hasCatalog() || !Sha256Digests.matchesSha256(
                        split.getCatalog().toByteArray(), hold.catalogSha256())) {
            throw new IllegalArgumentException("Partition differs from its enrolled retained source");
        }
        return requirePartition(tenant, source, hold.readIdentity(), scopeSha256, split);
    }

    private static ManifestPartition requirePartition(String tenant, TrainingDatasetLifecycleStore.Source source,
            String readIdentity, String scopeSha256, DataSplit split) {
        var detail = split.getFileDetail();
        var partition = detail.getScanPartition();
        requirePartitionShape(split);
        DataSplitProtoCodec.requireStableSplitId(split);
        var ref = partition.getAcceptedSnapshot();
        var accepted = SourceSnapshotCodec.publication(ref, split.getCatalog());
        requireAcceptedPublication(tenant, source, readIdentity, scopeSha256, accepted);
        if (!accepted.datasetUri().equals(split.getOpaqueLocation())
                || !partition.getManifestSha256().equals(ref.getManifestSha256())
                || !partition.getPhysicalSchemaSha256().equals(ref.getPhysicalSchemaSha256())
                || !split.getDataObjectId().equals(source.uuid() + ":" + source.snapshot() + ":"
                        + partition.getPartitionId())) {
            throw new IllegalArgumentException("Partition locator differs from its immutable partition identity");
        }
        return new ManifestPartition(accepted.identity(), partition.getPartitionId(), partition.getPhysicalRows());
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
            String scopeSha256, SourceSnapshotCodec.AcceptedPublication accepted) {
        requireAcceptedPublication(version.definition().key().id().tenantId(), version.definition().source(),
                version.snapshot().orElseThrow().sourceReadIdentity(), scopeSha256, accepted);
    }

    /** Checks the originally accepted source independently, including an empty occurrence. */
    static void requireAcceptedPublication(String tenant, TrainingDatasetLifecycleStore.Source source,
            String expectedIdentity, String scopeSha256, SourceSnapshotCodec.AcceptedPublication accepted) {
        var publication = accepted.identity();
        String readIdentity = "lance-v1:" + publication.membershipId() + ":" + publication.manifestSha256();
        if (!accepted.tenant().equals(tenant)
                || !accepted.tableId().equals(source.uuid()) || !accepted.datasetUri().equals(source.location())
                || !Long.toString(publication.version()).equals(source.snapshot())
                || !Sha256Digests.equalSha256(publication.schemaSha256(), source.schemaFingerprint())
                || !Sha256Digests.equalSha256(scopeSha256, accepted.exactRevisionScopeSha256())
                || !readIdentity.equals(expectedIdentity)) {
            throw new IllegalArgumentException("Partition locator differs from selected retained publication");
        }
    }
}
