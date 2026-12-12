package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.io.DataFileMeta;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.LsmLevelDetail;
import org.pangrova.protocol.v2.PaimonChangelogProducer;
import org.pangrova.protocol.v2.PaimonMergeEngine;
import org.pangrova.protocol.v2.PaimonMergePolicy;
import org.pangrova.protocol.v2.PaimonReadMode;
import org.pangrova.protocol.v2.PaimonSplitDetail;
import org.pangrova.protocol.v2.PhysicalFileReference;
import org.pangrova.protocol.v2.PhysicalFileScanDetail;
import org.pangrova.protocol.v2.SchemaEvolution;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Logical fixed-bucket PK serving splits from the original immutable SDK manifest and membership. */
final class PaimonRetainedMergeScan {
    private PaimonRetainedMergeScan() {}

    static ConnectorReadSelection inspect(PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> originalMembers, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, SourceCatalogDeclaration declaration,
            boolean qualifiedOss, Consumer<PaimonRetainedPublication> owner, Runnable checkpoint,
            Consumer<List<PaimonRetainedFileRead.Candidate>> visitor) throws IOException {
        // Original S3 or the independent qualified OSS logical Native reader. Protected physical
        // locators remain closed until their own full qualification.
        if (location.profile().type() != StorageType.S3
                && !(qualifiedOss && location.profile().type() == StorageType.OSS)) {
            throw new IllegalArgumentException("Paimon merge requires its qualified original exact reader");
        }
        var publication = accepted.accepted();
        PaimonCatalogAppendSession.requireRetainedRoute(publication.root().scope(), location);
        owner.accept(publication);
        try (var input = PaimonCatalogAppendSession.openAccepted(
                accepted, originalMembers, location, stores, checkpoint)) {
            var snapshot = input.loader().load().orElseThrow();
            var bound = PaimonRetainedSchema.open(input.head(), publication.root().schemaFingerprint(), snapshot,
                    input.io(), PaimonManifestClosure.Budget.maximum());
            var verified = verify(accepted, input, snapshot, bound, checkpoint);
            var groups = groups(verified, input, checkpoint);
            long bytes = 0;
            for (var entry : groups.entrySet()) {
                checkpoint.run();
                owner.accept(publication);
                for (var member : entry.getValue()) {
                    bytes = Math.addExact(bytes, member.file().fileSize());
                }
                visitor.accept(List.of(candidate(publication, verified, declaration, entry.getKey(),
                        entry.getValue())));
            }
            owner.accept(publication);
            checkpoint.run();
            // A bucket is indivisible. Overlapping versions and retracts prevent a physical row sum.
            var statistics = new TableStatistics(groups.isEmpty() ? 0 : -1, bytes, groups.size(), Map.of());
            return PaimonRetainedReadSelection.from(publication, verified.table(), statistics);
        }
    }

    /** Existing protected SDK row read: one complete accepted bucket, never an arbitrary file range. */
    static void readAcceptedRows(PaimonAcceptedRequest accepted, PaimonCatalogAppendSession.AcceptedInput input,
            Snapshot snapshot, PaimonRetainedSchema.Bound bound, Consumer<PaimonRetainedPublication> owner,
            Consumer<InternalRow> consumer) throws IOException {
        var publication = accepted.accepted();
        owner.accept(publication);
        var verified = verify(accepted, input, snapshot, bound, () -> {});
        for (var entry : groups(verified, input, () -> {}).entrySet()) {
            owner.accept(publication);
            var files = entry.getValue().stream().map(Member::file).toList();
            int bucket = entry.getKey();
            var partition = BinaryRow.EMPTY_ROW;
            var path = verified.table().store().pathFactory().createDataFilePathFactory(partition, bucket);
            var split = DataSplit.builder().withSnapshot(snapshot.id()).withPartition(partition).withBucket(bucket)
                    .withTotalBuckets(verified.table().coreOptions().bucket()).withBucketPath(path.parent().toString())
                    .withDataFiles(files).rawConvertible(false).isStreaming(false).build();
            long physical = files.stream().map(DataFileMeta::rowCount).reduce(0L, Math::addExact);
            readLogicalRows(verified, split, physical, consumer);
        }
        owner.accept(publication);
    }

    private static void readLogicalRows(PaimonSnapshotCommitPolicy.FixedKeyVerified verified, DataSplit split,
            long physical, Consumer<InternalRow> consumer) throws IOException {
        long logical = 0;
        try (var reader = verified.table().newReadBuilder().newRead().createReader(split)) {
            for (var batch = reader.readBatch(); batch != null; batch = reader.readBatch()) {
                try {
                    for (var row = batch.next(); row != null; row = batch.next()) {
                        // A bounded snapshot read includes the official visible add row kinds
                        // INSERT and UPDATE_AFTER, never UPDATE_BEFORE or DELETE.
                        if (logical == physical || !row.getRowKind().isAdd()) {
                            throw new IOException("Retained Paimon logical group differs from its physical bound");
                        }
                        consumer.accept(row);
                        logical++;
                    }
                } finally {
                    batch.releaseBatch();
                }
            }
        }
    }

    private static PaimonSnapshotCommitPolicy.FixedKeyVerified verify(PaimonAcceptedRequest accepted,
            PaimonCatalogAppendSession.AcceptedInput input, Snapshot snapshot, PaimonRetainedSchema.Bound bound,
            Runnable checkpoint) throws IOException {
        var publication = accepted.accepted();
        var expectedKind = switch (accepted.kind()) {
            case APPEND -> Snapshot.CommitKind.APPEND;
            case COMPACT -> Snapshot.CommitKind.COMPACT;
        };
        if (snapshot.id() != publication.snapshot() || snapshot.commitKind() != expectedKind) {
            throw new IOException("Original Paimon merge snapshot differs from its accepted publication");
        }
        var verified = PaimonSnapshotCommitPolicy.fixedPrimaryKeyReadMembership(
                input.head(), snapshot, bound, input.io(), checkpoint);
        var scope = publication.root().scope();
        String actual = CatalogObjectMembership.retained(scope,
                PaimonCatalogAppendSession.checkpointed(verified.sealed().receipts().iterator(), checkpoint))
                .digest(scope);
        if (!Sha256Digests.equalSha256(actual, publication.membershipSha256())) {
            throw new IOException("Paimon merge differs from its original accepted manifest closure");
        }
        return verified;
    }

    private record Member(long ordinal, String uri, DataFileMeta file, ExactObjectRevision revision) {}

    private static Map<Integer, List<Member>> groups(PaimonSnapshotCommitPolicy.FixedKeyVerified verified,
            PaimonCatalogAppendSession.AcceptedInput input, Runnable checkpoint) throws IOException {
        var sdk = verified.inventory().sdkFiles();
        var groups = new TreeMap<Integer, List<Member>>();
        long ordinal = 0;
        for (var receipt : verified.sealed().receipts()) {
            checkpoint.run();
            var meta = sdk.get(receipt.uri());
            if (meta != null) {
                var physical = verified.inventory().physical().dataFiles().get(receipt.uri());
                // The retained maintenance closure can contain SDK-aligned sidecars.
                // Ordinary Native MOR qualifies only whole Parquet without dependent inputs.
                if (!meta.extraFiles().isEmpty() || physical.alignedObjects().size() != 1
                        || !physical.alignedObjects().get(0).uri().equals(receipt.uri())) {
                    throw new IOException("Paimon Native merge has dependent SDK sidecars outside its original cohort");
                }
                int bucket = physical.bucket();
                var group = groups.computeIfAbsent(bucket, key -> new ArrayList<>());
                if (group.size() >= PaimonRetainedFileRead.MAX_BATCH) {
                    throw new IOException("Paimon logical bucket exceeds its original membership batch limit");
                }
                group.add(new Member(ordinal, receipt.uri(), meta,
                        input.io().admittedMember(receipt.uri()).revision()));
            }
            ordinal++;
        }
        if (groups.values().stream().mapToLong(List::size).sum() != sdk.size()
                || !groups.keySet().equals(verified.inventory().bucketIds())) {
            throw new IOException("Paimon merge does not contain every original bucket member");
        }
        groups.replaceAll((bucket, files) -> files.stream().sorted(Comparator
                .comparingInt((Member member) -> member.file().level()).reversed()
                .thenComparingLong(member -> member.file().minSequenceNumber())
                .thenComparingLong(member -> member.file().maxSequenceNumber())
                .thenComparing(Member::uri, Utf8Order::compareUnsigned)).toList());
        return groups;
    }

    private static PaimonRetainedFileRead.Candidate candidate(PaimonRetainedPublication publication,
            PaimonSnapshotCommitPolicy.FixedKeyVerified verified, SourceCatalogDeclaration declaration,
            int bucket, List<Member> members) {
        var first = members.get(0);
        var root = publication.root();
        var group = PaimonSplitDetail.newBuilder().setReadMode(PaimonReadMode.PAIMON_READ_MODE_PRIMARY_KEY)
                .setBucketId(bucket).setSnapshotId(publication.snapshot()).setNeedsMerge(true)
                .addAllPrimaryKeys(verified.table().primaryKeys())
                .setMergeEngine(PaimonMergeEngine.PAIMON_MERGE_ENGINE_DEDUPLICATE)
                .setChangelogProducer(PaimonChangelogProducer.PAIMON_CHANGELOG_PRODUCER_NONE)
                .setMergePolicy(PaimonMergePolicy.getDefaultInstance());
        var levels = new TreeMap<Integer, LsmLevelDetail.Builder>(Comparator.reverseOrder());
        for (var member : members) {
            var ref = file(member);
            var level = levels.computeIfAbsent(member.file().level(), id ->
                    LsmLevelDetail.newBuilder().setLevel(id));
            level.setTotalRecordCount(Math.addExact(level.getTotalRecordCount(), ref.getScan().getPhysicalRows()));
            level.addFiles(ref);
        }
        levels.values().forEach(group::addLsmLevels);
        var detail = FileSplitDetail.newBuilder().setPaimon(group).setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                .setPhysicalFileScan(file(first).getScan()).build();
        var source = new QualifiedTableName(root.deployment().catalog(), root.schema(), root.table()).toString();
        var split = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput("paimon", source,
                Long.toString(publication.snapshot()), first.uri(), first.uri(), 0, first.file().fileSize(),
                Map.of(), detail)).toBuilder().setCatalog(PaimonRetainedNativeSplit.catalog(root, declaration)).build();
        return new PaimonRetainedFileRead.Candidate(members.stream().map(Member::ordinal).toList(),
                ExactSourceReadContract.attach(split, first.revision()));
    }

    private static PhysicalFileReference file(Member member) {
        var file = member.file();
        return PhysicalFileReference.newBuilder().setOpaqueLocation(member.uri())
                .setFileFormat(FileFormat.FILE_FORMAT_PARQUET).setFileSize(file.fileSize())
                .setMinSequenceNumber(file.minSequenceNumber()).setMaxSequenceNumber(file.maxSequenceNumber())
                .setScan(PhysicalFileScanDetail.newBuilder().setFileSchemaId(file.schemaId())
                        .setPhysicalRows(file.rowCount()).setRowEnd(file.rowCount())
                        .setSchemaEvolution(SchemaEvolution.getDefaultInstance()))
                .setExactRevision(ObjectRevisionCodec.encode(member.revision())).build();
    }
}
