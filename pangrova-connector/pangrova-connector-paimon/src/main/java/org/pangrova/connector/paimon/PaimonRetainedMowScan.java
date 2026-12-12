package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.ReadBuilder;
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
import org.pangrova.protocol.catalog.PaimonFixedIssuedOutputs;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.DeletionVectorReference;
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
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Exact accepted fixed-key MOW logical serving only; ordinary write and maintenance eligibility is unchanged. */
final class PaimonRetainedMowScan {
    private PaimonRetainedMowScan() {}

    static boolean supports(TableSchema schema) {
        org.apache.paimon.schema.SchemaValidation.validateTableSchema(schema);
        var options = new CoreOptions(Options.fromMap(schema.options()));
        return schema.id() == 0 && options.bucket() > 0 && options.bucket() <= PaimonFixedIssuedOutputs.MAX_SLOTS
                && schema.partitionKeys().isEmpty() && !schema.primaryKeys().isEmpty()
                && supportsKeySemantics(options) && options.deletionVectorsEnabled()
                && !options.rowTrackingEnabled() && !options.dataEvolutionEnabled()
                && !options.deletionVectorsMergeOnRead() && options.batchScanSkipLevel0()
                && "parquet".equals(schema.options().getOrDefault("file.format", "parquet"))
                && PaimonManifestClosure.ordinaryStorage(options)
                && PaimonManifestClosure.ordinarySchema(schema.logicalRowType());
    }

    private static boolean supportsKeySemantics(CoreOptions options) {
        return options.mergeEngine() == CoreOptions.MergeEngine.DEDUPLICATE
                && options.sequenceField().isEmpty() && !options.snapshotSequenceOrdering() && !options.ignoreDelete()
                && options.changelogProducer() == CoreOptions.ChangelogProducer.NONE;
    }

    static boolean supports(FileStoreTable table) {
        return table.bucketMode() == BucketMode.HASH_FIXED && supports(table.schema());
    }

    static void requireDataFile(FileStoreTable table, BinaryRow partition, int bucket, int total, DataFileMeta file)
            throws IOException {
        if (partition.getFieldCount() != 0 || total != table.coreOptions().bucket()
                || bucket < 0 || bucket >= total || file.level() < 0 || file.schemaId() != table.schema().id()
                || file.fileSize() <= 0 || file.rowCount() <= 0 || file.minSequenceNumber() < 0
                || file.maxSequenceNumber() < file.minSequenceNumber() || !file.extraFiles().isEmpty()
                || file.externalPath().isPresent() || !"parquet".equalsIgnoreCase(file.fileFormat())) {
            throw new IOException("Paimon MOW data file differs from its admitted ordinary keyed layout");
        }
    }

    static ConnectorReadSelection inspect(PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> originalMembers, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, SourceCatalogDeclaration declaration,
            boolean qualifiedOss, Consumer<PaimonRetainedPublication> owner, Runnable checkpoint,
            Consumer<List<PaimonRetainedFileRead.Candidate>> visitor) throws IOException {
        if (location.profile().type() != StorageType.S3
                && !(qualifiedOss && location.profile().type() == StorageType.OSS)) {
            throw new IllegalArgumentException("Retained Paimon MOW requires its qualified original exact reader");
        }
        var publication = accepted.accepted();
        PaimonCatalogAppendSession.requireRetainedRoute(publication.root().scope(), location);
        owner.accept(publication);
        try (var input = PaimonCatalogAppendSession.openAccepted(
                accepted, originalMembers, location, stores, checkpoint)) {
            var snapshot = input.loader().load().orElseThrow();
            var bound = PaimonRetainedSchema.open(input.head(), publication.root().schemaFingerprint(), snapshot,
                    input.io(), PaimonManifestClosure.Budget.maximum());
            var prepared = prepare(accepted, input, snapshot, bound, checkpoint);
            long rows = 0;
            long bytes = 0;
            for (var entry : prepared.visible()) {
                checkpoint.run();
                owner.accept(publication);
                rows = addVisibleRows(rows, entry.file(), entry.deletion());
                bytes = Math.addExact(bytes, entry.file().fileSize());
                visitor.accept(List.of(candidate(publication, prepared.table(), declaration, entry)));
            }
            owner.accept(publication);
            checkpoint.run();
            var statistics = new TableStatistics(rows, bytes, prepared.visible().size(), Map.of());
            return PaimonRetainedReadSelection.from(publication, prepared.table(), statistics);
        }
    }

    /** Only visible SDK files with a reconciled vector contribute a known logical row count. */
    static long addVisibleRows(long rows, DataFileMeta file, DeletionFile deletion) {
        if (rows < 0 || (deletion != null && deletion.cardinality() == null)) return -1;
        long removed = deletion == null ? 0 : deletion.cardinality();
        return Math.addExact(rows, Math.subtractExact(file.rowCount(), removed));
    }

    /** The independent format SDK performs its normal snapshot read over the same exact retained objects. */
    static void readAcceptedRows(PaimonAcceptedRequest accepted, PaimonCatalogAppendSession.AcceptedInput input,
            Snapshot snapshot, PaimonRetainedSchema.Bound bound, Consumer<PaimonRetainedPublication> owner,
            Consumer<InternalRow> rows) throws IOException {
        var publication = accepted.accepted();
        owner.accept(publication);
        var prepared = prepare(accepted, input, snapshot, bound, () -> {});
        for (var split : prepared.splits()) {
            owner.accept(publication);
            readRows(prepared.builder(), split, rows);
        }
        owner.accept(publication);
    }

    private static void readRows(ReadBuilder builder, DataSplit split, Consumer<InternalRow> rows) throws IOException {
        long physical = split.dataFiles().stream().mapToLong(DataFileMeta::rowCount).reduce(0L, Math::addExact);
        long logical = 0;
        try (var reader = builder.newRead().createReader(split)) {
            for (var batch = reader.readBatch(); batch != null; batch = reader.readBatch()) {
                try {
                    for (var row = batch.next(); row != null; row = batch.next()) {
                        if (logical == physical || !row.getRowKind().isAdd()) {
                            throw new IOException("Retained Paimon visible MOW rows differ from the physical bound");
                        }
                        rows.accept(row);
                        logical++;
                    }
                } finally {
                    batch.releaseBatch();
                }
            }
        }
        var expected = split.mergedRowCount();
        if (expected.isPresent() && logical != expected.orElseThrow()) {
            throw new IOException("Retained Paimon MOW SDK result differs from its logical row count");
        }
    }

    private record Member(long ordinal, String uri, ExactObjectRevision revision) {}

    private record Visible(int bucket, DataFileMeta file, Member member, DeletionFile deletion, Member index) {}

    private record Prepared(FileStoreTable table, ReadBuilder builder, List<DataSplit> splits, List<Visible> visible) {}

    private static Prepared prepare(PaimonAcceptedRequest accepted, PaimonCatalogAppendSession.AcceptedInput input,
            Snapshot snapshot, PaimonRetainedSchema.Bound bound, Runnable checkpoint) throws IOException {
        var publication = accepted.accepted();
        var kind = switch (accepted.kind()) {
            case APPEND -> Snapshot.CommitKind.APPEND;
            case COMPACT -> Snapshot.CommitKind.COMPACT;
        };
        if (snapshot.id() != publication.snapshot() || snapshot.commitKind() != kind || !supports(bound.table())) {
            throw new IOException("No exact accepted fixed MOW SDK source");
        }
        var verified = PaimonSnapshotCommitPolicy.mowReadMembership(input.head(), snapshot, bound, input.io(),
                checkpoint);
        String membership = CatalogObjectMembership.retained(publication.root().scope(),
                PaimonCatalogAppendSession.checkpointed(verified.sealed().receipts().iterator(), checkpoint))
                .digest(publication.root().scope());
        if (!Sha256Digests.equalSha256(membership, publication.membershipSha256())
                || verified.sealed().receipts().size() != publication.memberCount()) {
            throw new IOException("Paimon MOW differs from the complete original accepted manifest and index closure");
        }
        var table = FileStoreTableFactory.create(input.io(), new Path(input.head().tableRoot()), bound.schema(),
                PaimonCatalogAppendSession.environment(input.loader(), null));
        var builder = table.newReadBuilder();
        checkpoint.run();
        var splits = builder.newScan().plan().splits();
        var prepared = reconcile(table, snapshot.id(), verified, input, builder, splits, checkpoint);
        checkpoint.run();
        return prepared;
    }

    private static Prepared reconcile(FileStoreTable table, long snapshot,
            PaimonSnapshotCommitPolicy.MowVerified verified, PaimonCatalogAppendSession.AcceptedInput input,
            ReadBuilder builder, List<org.apache.paimon.table.source.Split> sdk, Runnable checkpoint)
            throws IOException {
        var remaining = new HashMap<>(verified.inventory().sdkFiles());
        // The official default MOW reader excludes pending Level-0 files. They remain
        // in the retained closure for future reads and maintenance, never as visible raw files.
        remaining.values().removeIf(file -> file.level() == 0);
        var members = new HashMap<String, Member>();
        long ordinal = 0;
        for (var receipt : verified.sealed().receipts()) {
            checkpoint.run();
            members.put(receipt.uri(), new Member(ordinal++, receipt.uri(),
                    input.io().admittedMember(receipt.uri()).revision()));
        }
        var visible = new TreeMap<String, Visible>(Utf8Order::compareUnsigned);
        var selected = new ArrayList<DataSplit>();
        for (var rawSplit : sdk) {
            checkpoint.run();
            var data = requireVisibleSplit(rawSplit, snapshot);
            var raw = data.convertToRawFiles().orElseThrow();
            if (raw.size() != data.dataFiles().size() || raw.isEmpty()) {
                throw new IOException("Paimon MOW raw files differ from SDK selection");
            }
            var deletions = data.deletionFiles();
            if (deletions.isPresent() && deletions.orElseThrow().size() != raw.size()) {
                throw new IOException("Paimon MOW deletion vectors do not align with visible data files");
            }
            for (int i = 0; i < raw.size(); i++) {
                checkpoint.run();
                var file = data.dataFiles().get(i);
                var physical = raw.get(i);
                var original = remaining.remove(physical.path());
                var retained = members.get(physical.path());
                requireDataFile(table, data.partition(), data.bucket(), data.totalBuckets(), file);
                requireVisibleFile(file, physical, original, retained);
                requireBucket(verified.inventory().physical().dataFiles().get(physical.path()), data);
                var expected = verified.inventory().vectors().get(physical.path());
                var actual = deletions.isPresent() ? deletions.orElseThrow().get(i) : null;
                var index = vectorMember(expected, actual, members);
                visible.put(physical.path(), new Visible(data.bucket(), file, retained, actual, index));
            }
            selected.add(data);
        }
        if (!remaining.isEmpty()) throw new IOException("Paimon MOW SDK omitted accepted visible data files");
        return new Prepared(table, builder, List.copyOf(selected), List.copyOf(visible.values()));
    }

    private static DataSplit requireVisibleSplit(org.apache.paimon.table.source.Split raw, long snapshot)
            throws IOException {
        if (!(raw instanceof DataSplit data) || data.snapshotId() != snapshot || data.totalBuckets() == null
                || data.isStreaming() || !data.rawConvertible() || data.indexFiles().isPresent()) {
            throw new IOException("Official MOW SDK did not expose a complete visible raw split");
        }
        return data;
    }

    private static void requireVisibleFile(DataFileMeta file, org.apache.paimon.table.source.RawFile physical,
            DataFileMeta original, Member retained) throws IOException {
        if (original == null || retained == null || file.level() <= 0 || physical.offset() != 0
                || physical.length() != original.fileSize() || physical.fileSize() != original.fileSize()
                || physical.rowCount() != original.rowCount() || physical.schemaId() != original.schemaId()
                || !file.copyWithoutStats().equals(original)) {
            throw new IOException("Paimon MOW visible file differs from the original accepted metadata");
        }
    }

    private static void requireBucket(PaimonManifestClosure.DataFile declared, DataSplit data) throws IOException {
        if (declared == null || declared.bucket() != data.bucket() || declared.totalBuckets() != data.totalBuckets()
                || !declared.partition().equals(data.partition())) {
            throw new IOException("Paimon MOW SDK file differs from its original accepted bucket");
        }
    }

    private static Member vectorMember(DeletionFile expected, DeletionFile actual, Map<String, Member> members)
            throws IOException {
        if (!sameVector(expected, actual)) {
            throw new IOException("Paimon MOW SDK deletion vector differs from its accepted index manifest");
        }
        if (actual == null) return null;
        var member = members.get(actual.path());
        if (member == null) {
            throw new IOException("Paimon MOW deletion vector lacks its original immutable member");
        }
        return member;
    }

    private static boolean sameVector(DeletionFile expected, DeletionFile actual) {
        return expected == null ? actual == null : actual != null && expected.path().equals(actual.path())
                && expected.offset() == actual.offset() && expected.length() == actual.length()
                && Objects.equals(expected.cardinality(), actual.cardinality());
    }

    private static PaimonRetainedFileRead.Candidate candidate(PaimonRetainedPublication publication,
            FileStoreTable table, SourceCatalogDeclaration declaration, Visible visible) {
        var member = visible.member();
        var file = visible.file();
        var scan = PhysicalFileScanDetail.newBuilder().setFileSchemaId(file.schemaId())
                .setPhysicalRows(file.rowCount()).setRowEnd(file.rowCount())
                .setSchemaEvolution(SchemaEvolution.getDefaultInstance());
        var ordinals = new ArrayList<Long>();
        ordinals.add(member.ordinal());
        if (visible.deletion() != null) {
            var actual = visible.deletion();
            var index = visible.index();
            var vector = DeletionVectorReference.newBuilder().setOpaqueLocation(index.uri())
                    .setByteOffset(actual.offset()).setByteLength(actual.length()).setPhysicalRows(file.rowCount())
                    .setExactRevision(ObjectRevisionCodec.encode(index.revision()));
            if (actual.cardinality() != null) vector.setCardinality(actual.cardinality());
            scan.setDeletionVector(vector);
            ordinals.add(index.ordinal());
        }
        var ref = PhysicalFileReference.newBuilder().setOpaqueLocation(member.uri())
                .setFileFormat(FileFormat.FILE_FORMAT_PARQUET).setFileSize(file.fileSize())
                .setMinSequenceNumber(file.minSequenceNumber()).setMaxSequenceNumber(file.maxSequenceNumber())
                .setScan(scan).setExactRevision(ObjectRevisionCodec.encode(member.revision()));
        var level = LsmLevelDetail.newBuilder().setLevel(file.level()).setTotalRecordCount(file.rowCount())
                .addFiles(ref);
        var detail = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                .setPhysicalFileScan(scan).setPaimon(PaimonSplitDetail.newBuilder()
                        .setReadMode(PaimonReadMode.PAIMON_READ_MODE_PRIMARY_KEY)
                        .setBucketId(visible.bucket()).setSnapshotId(publication.snapshot())
                        .setDeletionVectorsEnabled(true).addAllPrimaryKeys(table.primaryKeys())
                        .addLsmLevels(level).setMergeEngine(PaimonMergeEngine.PAIMON_MERGE_ENGINE_DEDUPLICATE)
                        .setChangelogProducer(PaimonChangelogProducer.PAIMON_CHANGELOG_PRODUCER_NONE)
                        .setMergePolicy(PaimonMergePolicy.getDefaultInstance())).build();
        var root = publication.root();
        var source = new QualifiedTableName(root.deployment().catalog(), root.schema(), root.table()).toString();
        var split = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput("paimon", source,
                Long.toString(publication.snapshot()), member.uri(), member.uri(), 0, file.fileSize(),
                Map.of(), detail)).toBuilder().setCatalog(PaimonRetainedNativeSplit.catalog(root, declaration)).build();
        return new PaimonRetainedFileRead.Candidate(ordinals, ExactSourceReadContract.attach(split, member.revision()));
    }
}
