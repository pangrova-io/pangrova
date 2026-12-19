package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.Path;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.DeletionFile;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.protocol.catalog.CatalogObjectMembership;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/** Official fixed-key MOW maintenance effects, independent of reservation and publication authority. */
final class PaimonMowCompactionEffects {
    private PaimonMowCompactionEffects() {}

    record Group(String tableRoot, long snapshotId, long schemaId, int bucket, List<DataFileMeta> files,
            List<CatalogObjectMembership.Required> inputs, Map<String, DeletionFile> vectors, IndexFileMeta index) {
        Group {
            files = List.copyOf(files);
            inputs = List.copyOf(inputs);
            vectors = Map.copyOf(vectors);
        }
    }

    /** Metadata effects and physical writes remain distinct, including metadata-only level promotions. */
    record Effect(List<DataFileMeta> removed, List<DataFileMeta> added, List<DataFileMeta> reused,
            List<CatalogObjectMembership.Required> physicalOutputs, Map<String, DeletionFile> resultVectors,
            IndexFileMeta removedIndex, IndexFileMeta addedIndex) {
        Effect {
            removed = List.copyOf(removed);
            added = List.copyOf(added);
            reused = List.copyOf(reused);
            physicalOutputs = List.copyOf(physicalOutputs);
            resultVectors = Map.copyOf(resultVectors);
        }
    }

    record Verified(Effect effect, PaimonFixedPrimaryKeyCompaction.LogicalRows logicalRows) {}

    static Group group(FileStoreTable table, Snapshot parent, PaimonManifestClosure.MowSelection selected,
            int bucket, int maxObjects, long maxBytes, Runnable checkpoint) throws IOException {
        selected.requireOriginal(table, parent);
        if (!PaimonRetainedMowScan.supports(table) || bucket < 0 || bucket >= table.coreOptions().bucket()
                || maxObjects <= 0 || maxBytes <= 0 || !originalStageLayout(table, bucket)) {
            throw new IOException("MOW maintenance requires its bounded original fixed bucket");
        }
        var original = selected.objectsByUri();
        var inputs = new TreeMap<String, CatalogObjectMembership.Required>(Utf8Order::compareUnsigned);
        var files = new ArrayList<DataFileMeta>();
        var vectors = new HashMap<String, DeletionFile>();
        for (var entry : selected.bucketFiles(bucket)) {
            checkpoint.run();
            var file = selected.sdkFiles().get(entry.uri());
            PaimonRetainedMowScan.requireDataFile(table, entry.partition(), bucket, entry.totalBuckets(), file);
            files.add(file);
            for (var object : entry.alignedObjects()) addMember(inputs, original, object.uri());
            var vector = selected.vectors().get(entry.uri());
            if (vector != null) {
                vectors.put(entry.uri(), vector);
                addMember(inputs, original, vector.path());
            }
        }
        var index = selected.indexes().get(bucket);
        if (index != null) addMember(inputs, original, indexPath(table, bucket, index));
        requireGroupBudget(files.size(), inputs, maxObjects, maxBytes, checkpoint);
        return new Group(table.location().toString(), parent.id(), parent.schemaId(), bucket,
                files, new ArrayList<>(inputs.values()), vectors, index);
    }

    private static boolean originalStageLayout(FileStoreTable table, int bucket) {
        var paths = table.store().pathFactory();
        String root = table.location().toString();
        return !table.coreOptions().indexFileInDataFileDir()
                && paths.indexPath().toString().equals(root + "/index")
                && paths.bucketPath(BinaryRow.EMPTY_ROW, bucket).toString().equals(root + "/bucket-" + bucket);
    }

    private static void requireGroupBudget(int files, Map<String, CatalogObjectMembership.Required> inputs,
            int maxObjects, long maxBytes, Runnable checkpoint) throws IOException {
        if (files == 0 || files > PaimonCompactionStageMessage.MAX_FILES || inputs.size() > maxObjects) {
            throw new IOException("MOW complete bucket exceeds its object bound");
        }
        long bytes = 0;
        for (var member : inputs.values()) {
            checkpoint.run();
            if (member.expectedBytes() <= 0 || member.expectedBytes() > maxBytes - bytes) {
                throw new IOException("MOW complete bucket exceeds its original exact byte bound");
            }
            bytes += member.expectedBytes();
        }
    }

    private static void addMember(Map<String, CatalogObjectMembership.Required> inputs,
            Map<String, CatalogObjectMembership.Required> original, String uri) throws IOException {
        var member = original.get(uri);
        if (member == null) throw new IOException("MOW maintenance member lacks its complete original manifest");
        inputs.putIfAbsent(uri, member);
    }

    /** The SDK can retain a higher level and attach deletion vectors when all pending keys are promoted. */
    static boolean lookupPending(FileStoreTable table, Group group) {
        return PaimonFixedPrimaryKeyWriteEffect.writeOnlyMow(table.schema()) && group.index() == null
                && group.files().stream().anyMatch(file -> file.level() == 0)
                && group.files().stream().anyMatch(file -> file.level() > 1);
    }

    static Verified verify(FileStoreTable table, Snapshot parent, Group group, CommitMessage message,
            IOManager io, long maxRowBytes, Runnable checkpoint) throws IOException {
        var effect = inspect(table, parent, group, message, checkpoint);
        long rows = group.files().stream().mapToLong(DataFileMeta::rowCount).reduce(0L, Math::addExact);
        if (maxRowBytes <= 0) throw new IOException("MOW maintenance needs its original logical row bound");
        var before = logical(table, parent, group.bucket(), group.files(), group.vectors(), io, rows,
                maxRowBytes, checkpoint);
        var finalFiles = new ArrayList<>(effect.added());
        if (effect.removed().size() != group.files().size()) {
            var removed = effect.removed().stream().map(DataFileMeta::fileName)
                    .collect(java.util.stream.Collectors.toSet());
            group.files().stream().filter(file -> !removed.contains(file.fileName())).forEach(finalFiles::add);
            // A merge reader can collapse duplicate keys. A raw visible scan must agree independently.
            long visible = finalFiles.stream().mapToLong(DataFileMeta::rowCount).reduce(0L, Math::addExact);
            for (var range : effect.resultVectors().values()) {
                if (range.cardinality() == null) throw new IOException("MOW lookup lacks a deletion cardinality");
                visible = Math.subtractExact(visible, range.cardinality());
            }
            if (visible != before.count()) throw new IOException("MOW lookup left duplicate or missing visible rows");
        }
        var after = logical(table, parent, group.bucket(), finalFiles, effect.resultVectors(),
                io, rows, maxRowBytes, checkpoint);
        if (!before.equals(after)) throw new IOException("MOW compact changed the original complete logical bucket");
        checkpoint.run();
        return new Verified(effect, before);
    }

    static Effect inspect(FileStoreTable table, Snapshot parent, Group group, CommitMessage message,
            Runnable checkpoint) throws IOException {
        if (!group.tableRoot().equals(table.location().toString()) || group.snapshotId() != parent.id()
                || group.schemaId() != parent.schemaId()) {
            throw new IOException("MOW compact group differs from its original immutable snapshot");
        }
        var compact = requireMessage(table, parent, group.bucket(), message);
        var increment = compact.compactIncrement();
        var original = files(table, group.bucket(), group.files(), checkpoint);
        var before = files(table, group.bucket(), increment.compactBefore(), checkpoint);
        var retained = new HashMap<>(original);
        for (var entry : before.entrySet()) {
            if (!entry.getValue().equals(retained.remove(entry.getKey()))) {
                throw new IOException("MOW compact input differs from complete bucket");
            }
        }
        if (!retained.isEmpty() && (!lookupPending(table, group)
                || retained.values().stream().anyMatch(file -> file.level() <= 1))) {
            throw new IOException("MOW compact omitted an original pending file");
        }
        var after = files(table, group.bucket(), increment.compactAfter(), checkpoint);
        var reused = new ArrayList<DataFileMeta>();
        var writes = new TreeMap<String, CatalogObjectMembership.Required>(Utf8Order::compareUnsigned);
        for (var entry : after.entrySet()) {
            checkpoint.run();
            var file = entry.getValue();
            if (file.level() <= 0) throw new IOException("MOW compact must settle every original pending file");
            var old = original.get(entry.getKey());
            if (old == null) {
                writes.put(entry.getKey(), new CatalogObjectMembership.Required(entry.getKey(), file.fileSize()));
            } else {
                if (file.level() < old.level()) throw new IOException("MOW reused object cannot regress its level");
                var expected = file.level() == old.level() ? old : old.upgrade(file.level());
                if (!expected.copyWithoutStats().equals(file)) {
                    throw new IOException("MOW reused object has different original immutable metadata");
                }
                reused.add(file);
            }
        }
        for (var entry : after.entrySet()) {
            if (retained.putIfAbsent(entry.getKey(), entry.getValue()) != null) {
                throw new IOException("MOW compact replaced an untouched higher level");
            }
        }
        var index = indexEffects(table, group, compact, retained, writes, checkpoint);
        return new Effect(new ArrayList<>(before.values()), new ArrayList<>(after.values()), reused,
                new ArrayList<>(writes.values()), index.vectors(), index.removed(), index.added());
    }

    private static CommitMessageImpl requireMessage(FileStoreTable table, Snapshot parent, int bucket,
            CommitMessage message) throws IOException {
        if (!PaimonRetainedMowScan.supports(table) || parent.schemaId() != table.schema().id()
                || !(message instanceof CommitMessageImpl compact) || !compact.newFilesIncrement().isEmpty()
                || compact.partition().getFieldCount() != 0 || compact.bucket() != bucket
                || !Objects.equals(table.coreOptions().bucket(), compact.totalBuckets())
                || compact.checkFromSnapshot() != null && compact.checkFromSnapshot() != parent.id()) {
            throw new IOException("MOW compact effect differs from its original SDK bucket");
        }
        var increment = compact.compactIncrement();
        if (!withinCompleteBucket(increment)) {
            throw new IOException("MOW compact effect exceeds its original full-bucket cohort");
        }
        return compact;
    }

    private static boolean withinCompleteBucket(org.apache.paimon.io.CompactIncrement increment) {
        return !increment.compactBefore().isEmpty()
                && increment.compactBefore().size() <= PaimonCompactionStageMessage.MAX_FILES
                && increment.compactAfter().size() <= PaimonCompactionStageMessage.MAX_FILES
                && increment.changelogFiles().isEmpty() && increment.newIndexFiles().size() <= 1
                && increment.deletedIndexFiles().size() <= 1;
    }

    private record IndexEffects(IndexFileMeta removed, IndexFileMeta added, Map<String, DeletionFile> vectors) {}

    private static IndexEffects indexEffects(FileStoreTable table, Group group, CommitMessageImpl compact,
            Map<String, DataFileMeta> after, Map<String, CatalogObjectMembership.Required> writes,
            Runnable checkpoint) throws IOException {
        var increment = compact.compactIncrement();
        var deleted = increment.deletedIndexFiles().isEmpty() ? null : increment.deletedIndexFiles().get(0);
        var added = increment.newIndexFiles().isEmpty() ? null : increment.newIndexFiles().get(0);
        if (deleted != null && !deleted.equals(group.index())) {
            throw new IOException("MOW compact changed an index outside its original bucket");
        }
        var retained = deleted == null ? group.index() : null;
        if (added != null) {
            String uri = indexPath(table, group.bucket(), added);
            if (group.index() != null && uri.equals(indexPath(table, group.bucket(), group.index()))
                    || writes.putIfAbsent(uri, new CatalogObjectMembership.Required(uri, added.fileSize())) != null) {
                throw new IOException("MOW compact index is not a distinct new immutable object");
            }
        }
        var selected = added == null ? retained : added;
        var vectors = selected == null ? Map.<String, DeletionFile>of()
                : vectors(table, group.bucket(), selected, after, checkpoint);
        // Paimon 2.1.1 can replace the complete bucket's DV index with only an ADD, even for zero ranges.
        // The prior index leaves this snapshot's membership but remains available to historical readers.
        var removed = deleted == null && added != null ? group.index() : deleted;
        return new IndexEffects(removed, added, vectors);
    }

    private static Map<String, DeletionFile> vectors(FileStoreTable table, int bucket, IndexFileMeta index,
            Map<String, DataFileMeta> files, Runnable checkpoint) throws IOException {
        String path = indexPath(table, bucket, index);
        var result = new HashMap<String, DeletionFile>();
        var layout = table.store().pathFactory().createDataFilePathFactory(BinaryRow.EMPTY_ROW, bucket);
        if (index.dvRanges().size() > files.size()) throw new IOException("MOW index exceeds its actual data roster");
        for (var entry : index.dvRanges().entrySet()) {
            checkpoint.run();
            var vector = entry.getValue();
            String data = new Path(layout.parent(), vector.dataFileName()).toString();
            var file = files.get(data);
            if (file == null || !entry.getKey().equals(vector.dataFileName()) || vector.offset() < 0
                    || vector.length() < 4 || vector.offset() > index.fileSize()
                    || vector.length() > index.fileSize() - vector.offset() || vector.cardinality() != null
                    && (vector.cardinality() < 0 || vector.cardinality() > file.rowCount())) {
                throw new IOException("MOW compact index range differs from its actual final data file");
            }
            result.put(data, new DeletionFile(path, vector.offset(), vector.length(), vector.cardinality()));
        }
        return result;
    }

    private static String indexPath(FileStoreTable table, int bucket, IndexFileMeta index) throws IOException {
        if (!org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX.equals(index.indexType())
                || index.fileSize() <= 0 || index.globalIndexMeta() != null || index.externalPath() != null
                || index.dvRanges() == null || !PaimonManifestClosure.localName(index.fileName())) {
            throw new IOException("MOW compact index is outside its original official DV layout");
        }
        var factory = table.store().pathFactory().indexFileFactory(BinaryRow.EMPTY_ROW, bucket);
        var path = factory.toPath(index);
        if (factory.isExternalPath() || !PaimonManifestClosure.localPath(table, path)) {
            throw new IOException("MOW compact index is outside its admitted table root");
        }
        return path.toString();
    }

    private static Map<String, DataFileMeta> files(FileStoreTable table, int bucket, List<DataFileMeta> files,
            Runnable checkpoint) throws IOException {
        var result = new TreeMap<String, DataFileMeta>(Utf8Order::compareUnsigned);
        int total = table.coreOptions().bucket();
        var layout = table.store().pathFactory().createDataFilePathFactory(BinaryRow.EMPTY_ROW, bucket);
        for (var file : files) {
            checkpoint.run();
            PaimonRetainedMowScan.requireDataFile(table, BinaryRow.EMPTY_ROW, bucket, total, file);
            if (result.putIfAbsent(layout.toPath(file).toString(), file.copyWithoutStats()) != null) {
                throw new IOException("MOW compact effect repeats an original physical file");
            }
        }
        return result;
    }

    static PaimonFixedPrimaryKeyCompaction.LogicalRows logical(FileStoreTable table, Snapshot parent,
            int bucket, List<DataFileMeta> files, Map<String, DeletionFile> vectors, IOManager io,
            long maxRows, long maxRowBytes, Runnable checkpoint) throws IOException {
        var layout = table.store().pathFactory().createDataFilePathFactory(BinaryRow.EMPTY_ROW, bucket);
        var aligned = new ArrayList<DeletionFile>();
        for (var file : files) aligned.add(vectors.get(layout.toPath(file).toString()));
        if (files.isEmpty()) {
            return new PaimonFixedPrimaryKeyCompaction.LogicalRows(0, Sha256Digests.sha256Hex(new byte[0]));
        }
        return PaimonFixedPrimaryKeyCompaction.logical(table, parent.id(), BinaryRow.EMPTY_ROW, bucket,
                files, aligned, io, maxRows, maxRowBytes, checkpoint);
    }
}
