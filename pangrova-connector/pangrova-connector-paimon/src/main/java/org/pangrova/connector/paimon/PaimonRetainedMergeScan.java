package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.io.DataFileMeta;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.paimon.enums.PaimonMergeLayout;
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
import org.pangrova.protocol.catalog.PaimonServingCatalog;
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
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Logical PK serving splits from the original immutable SDK manifest and membership. */
final class PaimonRetainedMergeScan {
    private PaimonRetainedMergeScan() {}

    static ConnectorReadSelection inspectLookup(PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> originalMembers, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, SourceCatalogDeclaration declaration,
            Consumer<PaimonRetainedPublication> owner, Runnable checkpoint,
            Consumer<List<PaimonRetainedFileRead.Candidate>> visitor) throws IOException {
        return inspect(accepted, originalMembers, location, stores, declaration, false, owner, checkpoint,
                visitor, PaimonMergeLayout.LOOKUP, null);
    }

    static ConnectorReadSelection inspect(PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> originalMembers, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, SourceCatalogDeclaration declaration,
            boolean qualifiedOss, Consumer<PaimonRetainedPublication> owner, Runnable checkpoint,
            Consumer<List<PaimonRetainedFileRead.Candidate>> visitor) throws IOException {
        return inspect(accepted, originalMembers, location, stores, declaration, qualifiedOss, owner, checkpoint,
                visitor, PaimonMergeLayout.FIXED, null);
    }

    static ConnectorReadSelection inspectDynamicHash(PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> originalMembers, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, SourceCatalogDeclaration declaration,
            boolean qualifiedOss, Consumer<PaimonRetainedPublication> owner, Runnable checkpoint,
            Consumer<List<PaimonRetainedFileRead.Candidate>> visitor) throws IOException {
        return inspect(accepted, originalMembers, location, stores, declaration, qualifiedOss, owner, checkpoint,
                visitor, PaimonMergeLayout.DYNAMIC, null);
    }

    static ConnectorReadSelection inspectAddition(PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> originalMembers, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, PaimonServingCatalog.Selected selected,
            Consumer<PaimonRetainedPublication> owner, Runnable checkpoint,
            Consumer<List<PaimonRetainedFileRead.Candidate>> visitor) throws IOException {
        if (!selected.publication().equals(accepted.accepted()) || selected.pendingAddition().isEmpty()) {
            throw new IllegalArgumentException("Paimon ADD COLUMN requires its original publication");
        }
        return inspect(accepted, originalMembers, location, stores, selected.declaration(), false, owner, checkpoint,
                visitor, PaimonMergeLayout.FIXED, selected);
    }

    private static ConnectorReadSelection inspect(PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> originalMembers, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores, SourceCatalogDeclaration declaration,
            boolean qualifiedOss, Consumer<PaimonRetainedPublication> owner, Runnable checkpoint,
            Consumer<List<PaimonRetainedFileRead.Candidate>> visitor, PaimonMergeLayout layout,
            PaimonServingCatalog.Selected addition) throws IOException {
        // Original S3 or the independent qualified OSS logical Native reader. Protected physical
        // locators remain closed until their own full qualification.
        if (location.profile().type() != StorageType.S3
                && !(qualifiedOss && location.profile().type() == StorageType.OSS)) {
            throw new IllegalArgumentException("Paimon merge requires its qualified original exact reader");
        }
        var publication = accepted.accepted();
        PaimonCatalogAppendSession.requireRetainedRoute(publication.root().scope(), location);
        owner.accept(publication);
        try (var input = PaimonCatalogAppendSession.openOrderedAccepted(
                accepted, originalMembers, location, stores, checkpoint)) {
            var snapshot = input.loader().load().orElseThrow();
            var bound = PaimonRetainedSchema.open(input.head(), publication.root().schemaFingerprint(), snapshot,
                    input.io(), PaimonManifestClosure.Budget.maximum());
            var verified = verify(accepted, input, snapshot, bound, layout, checkpoint);
            var groups = groups(verified, input, checkpoint);
            var target = addition == null ? bound.schema() : PaimonPublishedAddition.declared(addition);
            if (addition != null) {
                PaimonPublishedAddition.require(input.head().tableRoot(), bound.schema(), target);
            }
            long bytes = 0;
            // Every logical split owns a complete original bucket. Index and change files are not data.
            long rows = 0;
            for (var entry : groups.entrySet()) {
                checkpoint.run();
                owner.accept(publication);
                if (rows >= 0) {
                    var files = entry.getValue().stream().map(Member::file).toList();
                    long known = verified.lookup() ? knownLookupRows(files) : knownRows(files);
                    rows = known < 0 ? -1 : Math.addExact(rows, known);
                }
                for (var member : entry.getValue()) {
                    bytes = Math.addExact(bytes, member.file().fileSize());
                    if (rows >= 0 && member.vector() != null) {
                        var dv = member.vector();
                        rows = dv.hasCardinality() ? Math.subtractExact(rows, dv.getCardinality()) : -1;
                    }
                }
                visitor.accept(List.of(candidate(publication, verified, declaration, entry.getKey(),
                        entry.getValue(), target)));
            }
            owner.accept(publication);
            checkpoint.run();
            var statistics = new TableStatistics(rows, bytes, groups.size(), Map.of());
            return addition == null ? PaimonRetainedReadSelection.from(publication, verified.table(), statistics)
                    : PaimonRetainedReadSelection.afterAddition(addition, statistics);
        }
    }

    /** Existing protected SDK row read: one complete accepted bucket, never an arbitrary file range. */
    static void readAcceptedRows(PaimonAcceptedRequest accepted, PaimonCatalogAppendSession.AcceptedInput input,
            Snapshot snapshot, PaimonRetainedSchema.Bound bound, Consumer<PaimonRetainedPublication> owner,
            Consumer<InternalRow> consumer) throws IOException {
        readAcceptedRows(accepted, input, snapshot, bound, owner, consumer, false);
    }

    static void readAcceptedDynamicHashRows(PaimonAcceptedRequest accepted,
            PaimonCatalogAppendSession.AcceptedInput input, Snapshot snapshot, PaimonRetainedSchema.Bound bound,
            Consumer<PaimonRetainedPublication> owner,
            Consumer<InternalRow> consumer) throws IOException {
        readAcceptedRows(accepted, input, snapshot, bound, owner, consumer, true);
    }

    private static void readAcceptedRows(PaimonAcceptedRequest accepted, PaimonCatalogAppendSession.AcceptedInput input,
            Snapshot snapshot, PaimonRetainedSchema.Bound bound, Consumer<PaimonRetainedPublication> owner,
            Consumer<InternalRow> consumer, boolean dynamic) throws IOException {
        var publication = accepted.accepted();
        owner.accept(publication);
        Runnable checkpoint = () -> owner.accept(publication);
        var verified = verify(accepted, input, snapshot, bound,
                dynamic ? PaimonMergeLayout.DYNAMIC : PaimonMergeLayout.FIXED, checkpoint);
        for (var entry : groups(verified, input, checkpoint).entrySet()) {
            checkpoint.run();
            var files = entry.getValue().stream().map(Member::file).toList();
            int bucket = entry.getKey();
            var partition = BinaryRow.EMPTY_ROW;
            var path = verified.table().store().pathFactory().createDataFilePathFactory(partition, bucket);
            var split = DataSplit.builder().withSnapshot(snapshot.id()).withPartition(partition).withBucket(bucket)
                    .withTotalBuckets(verified.table().coreOptions().bucket()).withBucketPath(path.parent().toString())
                    .withDataFiles(files).rawConvertible(false).isStreaming(false).build();
            long physical = files.stream().map(DataFileMeta::rowCount).reduce(0L, Math::addExact);
            try (var reader = verified.table().newReadBuilder().newRead().createReader(split)) {
                PaimonRetainedLogicalRows.consume(reader, physical, checkpoint, consumer);
            }
        }
        checkpoint.run();
    }

    // A single run without retracts is directly readable under MergeTreeSplitGenerator.
    // Multiple L0 files or different levels may overlap. Their physical counts cannot be added.
    static long knownRows(List<DataFileMeta> files) {
        return physicalRows(files, false);
    }

    // Only a verified LOOKUP bucket has the complete DV inventory. Paimon's MergeTreeSplitGenerator
    // permits raw reads across settled levels here. Both callers subtract the verified masks separately.
    static long knownLookupRows(List<DataFileMeta> files) {
        return physicalRows(files, true);
    }

    private static long physicalRows(List<DataFileMeta> files, boolean lookup) {
        if (files.isEmpty()) return 0;
        int firstLevel = files.get(0).level();
        if (firstLevel < 0 || (firstLevel == 0 && files.size() != 1)) return -1;
        long count = 0;
        for (var file : files) {
            if (file.level() != firstLevel && (!lookup || file.level() <= 0)) return -1;
            if (file.deleteRowCount().orElse(-1L) != 0) return -1;
            count = Math.addExact(count, file.rowCount());
        }
        return count;
    }

    private record MergeInput(FileStoreTable table, PaimonManifestClosure.Selection physical,
            Map<String, DataFileMeta> sdkFiles, Set<Integer> buckets, List<String> orderedMembers,
            Map<String, DeletionFile> vectors, boolean lookup) {}

    private static MergeInput verify(PaimonAcceptedRequest accepted, PaimonCatalogAppendSession.AcceptedInput input,
            Snapshot snapshot, PaimonRetainedSchema.Bound bound, PaimonMergeLayout layout, Runnable checkpoint)
            throws IOException {
        var publication = accepted.accepted();
        var expectedKind = switch (accepted.kind()) {
            case APPEND -> Snapshot.CommitKind.APPEND;
            case COMPACT -> Snapshot.CommitKind.COMPACT;
        };
        if (snapshot.id() != publication.snapshot() || snapshot.commitKind() != expectedKind) {
            throw new IOException("Original Paimon merge snapshot differs from its accepted publication");
        }
        if (layout == PaimonMergeLayout.LOOKUP) {
            var selected = PaimonSnapshotCommitPolicy.verifyLookupMorOriginal(
                    input.head(), snapshot, bound, input.io(), publication, checkpoint).selected();
            var data = selected.data();
            return new MergeInput(bound.table(), data.physical(), data.sdkFiles(), data.buckets().keySet(),
                    selected.completeObjects().stream().map(CatalogObjectMembership.Required::uri).toList(),
                    data.vectors(), true);
        }
        if (layout == PaimonMergeLayout.DYNAMIC) {
            var verified = PaimonSnapshotCommitPolicy.dynamicHashPlanningSelection(
                    input.head(), snapshot, bound, input.io(), publication, checkpoint);
            var selected = verified.selected();
            return new MergeInput(bound.table(), selected.physical(), selected.sdkFiles(),
                    selected.dataByBucket().keySet(),
                    selected.physical().objects().stream().map(CatalogObjectMembership.Required::uri).toList(),
                    Map.of(), false);
        }
        var verified = PaimonSnapshotCommitPolicy.fixedPrimaryKeyReadMembership(
                input.head(), snapshot, bound, input.io(), checkpoint);
        checkpoint.run();
        if (!verified.sealed().membership().matches(publication)) {
            throw new IOException("Paimon merge differs from its original accepted manifest closure");
        }
        return new MergeInput(verified.table(), verified.inventory().physical(), verified.inventory().sdkFiles(),
                verified.inventory().bucketIds(),
                verified.sealed().receipts().stream().map(CatalogObjectMembership.Receipt::uri).toList(),
                Map.of(), false);
    }

    private record Member(long ordinal, String uri, DataFileMeta file, ExactObjectRevision revision,
            DeletionVectorReference vector, long indexOrdinal) {}

    private static DeletionVectorReference vector(DeletionFile dv, DataFileMeta file,
            PaimonCatalogAppendSession.AcceptedInput input) throws IOException {
        var index = input.io().admittedMember(dv.path());
        var ref = DeletionVectorReference.newBuilder().setOpaqueLocation(dv.path())
                .setByteOffset(dv.offset()).setByteLength(dv.length()).setPhysicalRows(file.rowCount())
                .setExactRevision(ObjectRevisionCodec.encode(index.revision()));
        if (dv.cardinality() != null) ref.setCardinality(dv.cardinality());
        return ref.build();
    }

    private static Map<Integer, List<Member>> groups(MergeInput verified,
            PaimonCatalogAppendSession.AcceptedInput input, Runnable checkpoint) throws IOException {
        var sdk = verified.sdkFiles();
        var groups = new TreeMap<Integer, List<Member>>();
        var indexes = new java.util.HashMap<String, Long>();
        if (!verified.vectors().isEmpty()) {
            for (var vector : verified.vectors().values()) indexes.put(vector.path(), -1L);
            long position = 0;
            for (var uri : verified.orderedMembers()) {
                checkpoint.run();
                indexes.replace(uri, position++);
            }
            if (indexes.containsValue(-1L)) throw new IOException("Missing accepted LOOKUP index ordinal");
        }
        long ordinal = 0;
        for (var uri : verified.orderedMembers()) {
            checkpoint.run();
            var meta = sdk.get(uri);
            if (meta != null) {
                var physical = verified.physical().dataFiles().get(uri);
                // The retained maintenance closure can contain SDK-aligned sidecars.
                // Ordinary Native MOR qualifies only whole Parquet without dependent inputs.
                if (!meta.extraFiles().isEmpty() || physical.alignedObjects().size() != 1
                        || !physical.alignedObjects().get(0).uri().equals(uri)) {
                    throw new IOException("Paimon Native merge has dependent SDK sidecars outside its original cohort");
                }
                int bucket = physical.bucket();
                var group = groups.computeIfAbsent(bucket, key -> new ArrayList<>());
                if (group.size() >= PaimonRetainedFileRead.MAX_BATCH) {
                    throw new IOException("Paimon logical bucket exceeds its original membership batch limit");
                }
                var dv = verified.vectors().get(uri);
                group.add(new Member(ordinal, uri, meta, input.io().admittedMember(uri).revision(),
                        dv == null ? null : vector(dv, meta, input), dv == null ? -1 : indexes.get(dv.path())));
            }
            ordinal++;
        }
        if (groups.values().stream().mapToLong(List::size).sum() != sdk.size()
                || !groups.keySet().equals(verified.buckets())) {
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
            MergeInput verified, SourceCatalogDeclaration declaration,
            int bucket, List<Member> members, org.apache.paimon.schema.TableSchema target) {
        var first = members.get(0);
        var root = publication.root();
        var group = PaimonSplitDetail.newBuilder().setReadMode(PaimonReadMode.PAIMON_READ_MODE_PRIMARY_KEY)
                .setBucketId(bucket).setSnapshotId(publication.snapshot()).setNeedsMerge(true)
                .addAllPrimaryKeys(verified.table().primaryKeys())
                .setMergeEngine(PaimonMergeEngine.PAIMON_MERGE_ENGINE_DEDUPLICATE)
                .setDeletionVectorsEnabled(verified.lookup())
                .setChangelogProducer(verified.lookup() ? PaimonChangelogProducer.PAIMON_CHANGELOG_PRODUCER_LOOKUP
                        : PaimonChangelogProducer.PAIMON_CHANGELOG_PRODUCER_NONE)
                .setMergePolicy(PaimonMergePolicy.getDefaultInstance());
        var levels = new TreeMap<Integer, LsmLevelDetail.Builder>(Comparator.reverseOrder());
        var ordinals = new ArrayList<Long>();
        var indexes = new LinkedHashMap<String, Long>();
        for (var member : members) {
            ordinals.add(member.ordinal());
            if (member.vector() != null) indexes.put(member.vector().getOpaqueLocation(), member.indexOrdinal());
            var ref = file(member, target);
            var level = levels.computeIfAbsent(member.file().level(), id ->
                    LsmLevelDetail.newBuilder().setLevel(id));
            level.setTotalRecordCount(Math.addExact(level.getTotalRecordCount(), ref.getScan().getPhysicalRows()));
            level.addFiles(ref);
        }
        levels.values().forEach(group::addLsmLevels);
        var detail = FileSplitDetail.newBuilder().setPaimon(group).setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                .setPhysicalFileScan(file(first, target).getScan()).build();
        var source = new QualifiedTableName(root.deployment().catalog(), root.schema(), root.table()).toString();
        var split = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput("paimon", source,
                Long.toString(publication.snapshot()), first.uri(), first.uri(), 0, first.file().fileSize(),
                Map.of(), detail)).toBuilder().setCatalog(PaimonRetainedNativeSplit.catalog(root, declaration)).build();
        ordinals.addAll(indexes.values());
        return new PaimonRetainedFileRead.Candidate(ordinals,
                ExactSourceReadContract.attach(split, first.revision()));
    }

    private static PhysicalFileReference file(Member member, org.apache.paimon.schema.TableSchema target) {
        var file = member.file();
        var scan = PhysicalFileScanDetail.newBuilder().setFileSchemaId(file.schemaId())
                .setPhysicalRows(file.rowCount()).setRowEnd(file.rowCount())
                .setSchemaEvolution(target.id() == 1 && file.schemaId() == 0
                        ? PaimonPublishedAddition.projection(target) : SchemaEvolution.getDefaultInstance());
        if (member.vector() != null) scan.setDeletionVector(member.vector());
        return PhysicalFileReference.newBuilder().setOpaqueLocation(member.uri())
                .setFileFormat(FileFormat.FILE_FORMAT_PARQUET).setFileSize(file.fileSize())
                .setMinSequenceNumber(file.minSequenceNumber()).setMaxSequenceNumber(file.maxSequenceNumber())
                .setScan(scan)
                .setExactRevision(ObjectRevisionCodec.encode(member.revision())).build();
    }
}
