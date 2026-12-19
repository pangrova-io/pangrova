package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.pangrova.protocol.catalog.CatalogObjectMembership;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;

/** Verifies the independent LOOKUP effect; change files are never counted as live rewritten data. */
final class PaimonLookupMorCompactionEffect {
    private PaimonLookupMorCompactionEffect() {}

    record Verified(List<CatalogObjectMembership.Required> data,
            List<CatalogObjectMembership.Required> changelog, List<CatalogObjectMembership.Required> indexes,
            long events) {
        Verified {
            data = List.copyOf(data);
            changelog = List.copyOf(changelog);
            indexes = List.copyOf(indexes);
        }
    }

    /**
     * First cohort: one complete bucket is rewritten and the SDK may publish one independently typed
     * empty DV index. A surviving row mask or another index kind is not part of this role.
     */
    static Verified verify(FileStoreTable table, Snapshot parent, PaimonManifestClosure.LookupMorSelection original,
            PaimonLookupMorCompactionInputs.Group group, CommitMessage message, int maxOutputObjects,
            long maxOutputBytes, Runnable checkpoint) throws IOException {
        original.requireOriginal(table, parent);
        var sdk = requireBucketMessage(table, parent, group, message);
        var increment = sdk.compactIncrement();
        var route = table.store().pathFactory().createDataFilePathFactory(BinaryRow.EMPTY_ROW, group.bucket());
        if (route.isExternalPath()) throw new IOException("Lookup MOR bucket has an external object route");
        var before = new HashMap<String, DataFileMeta>();
        for (var file : group.files()) {
            checkpoint.run();
            before.put(route.toPath(file).toString(), file.copyWithoutStats());
        }
        var remove = new HashMap<>(before);
        for (var file : increment.compactBefore()) {
            checkpoint.run();
            if (!remove.remove(route.toPath(file).toString(), file.copyWithoutStats())) {
                throw new IOException("Lookup MOR compaction altered an original input descriptor");
            }
        }
        if (!remove.isEmpty()) throw new IOException("Lookup MOR compaction did not replace the entire bucket");
        var existing = new HashSet<>(original.data().objectsByUri().keySet());
        existing.addAll(before.keySet());
        var budget = new OutputBudget(existing, maxOutputObjects, maxOutputBytes);
        var data = new ArrayList<CatalogObjectMembership.Required>();
        for (var file : increment.compactAfter()) {
            checkpoint.run();
            if (file.level() <= 0) throw new IOException("Lookup MOR rewrite did not settle all pending DATA");
            data.add(budget.observe(table, route.toPath(file), file));
        }
        var events = new ArrayList<CatalogObjectMembership.Required>();
        long rows = 0;
        for (var file : increment.changelogFiles()) {
            checkpoint.run();
            events.add(budget.observe(table, route.toPath(file), file));
            rows = Math.addExact(rows, file.rowCount());
        }
        var indexes = verifyIndexEffect(table, original, group.bucket(), increment, budget, checkpoint);
        checkpoint.run();
        return new Verified(data, events, indexes, rows);
    }

    /** Verify the preserved visible row stream as well as independent physical and changelog effects. */
    static PaimonFixedPrimaryKeyCompaction.LogicalRows verifyLogicalRows(FileStoreTable table, Snapshot parent,
            PaimonLookupMorCompactionInputs.Group group, CommitMessageImpl message, org.apache.paimon.disk.IOManager io,
            long maxRowBytes, Runnable checkpoint) throws IOException {
        if (maxRowBytes <= 0) throw new IOException("LOOKUP MOR needs its original logical row bound");
        long rows = group.files().stream().mapToLong(DataFileMeta::rowCount).reduce(0L, Math::addExact);
        var before = PaimonMowCompactionEffects.logical(table, parent, group.bucket(), group.files(), group.vectors(),
                io, rows, maxRowBytes, checkpoint);
        var after = PaimonMowCompactionEffects.logical(table, parent, group.bucket(),
                message.compactIncrement().compactAfter(), java.util.Map.of(), io, rows, maxRowBytes, checkpoint);
        if (!before.equals(after)) throw new IOException("LOOKUP MOR changed the original visible row stream");
        checkpoint.run();
        return before;
    }

    private static List<CatalogObjectMembership.Required> verifyIndexEffect(FileStoreTable table,
            PaimonManifestClosure.LookupMorSelection original, int bucket,
            org.apache.paimon.io.CompactIncrement increment, OutputBudget budget, Runnable checkpoint)
            throws IOException {
        var oldIndex = original.data().indexes().get(bucket);
        if (!increment.deletedIndexFiles().isEmpty()
                && (oldIndex == null || !increment.deletedIndexFiles().equals(List.of(oldIndex)))) {
            throw new IOException("Lookup MOR SDK removed a different original DV index");
        }
        var result = new ArrayList<CatalogObjectMembership.Required>();
        for (var index : increment.newIndexFiles()) {
            checkpoint.run();
            if (!org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX
                        .equals(index.indexType()) || index.externalPath() != null || index.globalIndexMeta() != null
                    || index.dvRanges() == null || !index.dvRanges().isEmpty()
                    || !PaimonManifestClosure.localName(index.fileName()) || index.fileSize() <= 0) {
                throw new IOException("Lookup MOR SDK may only replace the prior mask with an empty DV index");
            }
            var layout = table.store().pathFactory().indexFileFactory(BinaryRow.EMPTY_ROW, bucket);
            if (layout.isExternalPath()) throw new IOException("Lookup MOR DV index names an external route");
            result.add(budget.observePath(table, layout.toPath(index), index.fileSize()));
        }
        return List.copyOf(result);
    }

    private static CommitMessageImpl requireBucketMessage(FileStoreTable table, Snapshot parent,
            PaimonLookupMorCompactionInputs.Group group, CommitMessage message) throws IOException {
        if (!(message instanceof CommitMessageImpl sdk) || !sdk.newFilesIncrement().isEmpty()
                || sdk.partition().getFieldCount() != 0 || sdk.bucket() != group.bucket()
                || !Objects.equals(sdk.totalBuckets(), table.coreOptions().bucket())
                || (sdk.checkFromSnapshot() != null && sdk.checkFromSnapshot() != parent.id())) {
            throw new IOException("Lookup MOR effect differs from its admitted original bucket");
        }
        var increment = sdk.compactIncrement();
        if (increment.compactBefore().size() != group.files().size() || increment.compactAfter().isEmpty()
                || increment.changelogFiles().isEmpty() || increment.newIndexFiles().size() > 1) {
            throw new IOException(
                    "Lookup MOR effect does not match a complete initial DATA and changelog rewrite: expected "
                    + group.files().size() + ", removed " + increment.compactBefore().size() + ", added "
                    + increment.compactAfter().size() + ", events " + increment.changelogFiles().size()
                    + ", new DV " + increment.newIndexFiles().size());
        }
        return sdk;
    }

    private static final class OutputBudget {
        private final java.util.Set<String> names;
        private final int maxObjects;
        private final long maxBytes;
        private int objects;
        private long bytes;

        private OutputBudget(java.util.Set<String> names, int maxObjects, long maxBytes) {
            this.names = names;
            this.maxObjects = maxObjects;
            this.maxBytes = maxBytes;
        }

        CatalogObjectMembership.Required observe(FileStoreTable table, org.apache.paimon.fs.Path path,
                DataFileMeta file) throws IOException {
            if (file.rowCount() <= 0 || file.fileSize() <= 0 || file.schemaId() != table.schema().id()
                    || file.externalPath().isPresent() || !file.extraFiles().isEmpty()
                    || !PaimonManifestClosure.localName(file.fileName())
                    || !"parquet".equalsIgnoreCase(file.fileFormat())) {
                throw new IOException("Lookup MOR physical output differs from its original Parquet layout");
            }
            return observePath(table, path, file.fileSize());
        }

        CatalogObjectMembership.Required observePath(FileStoreTable table, org.apache.paimon.fs.Path path, long size)
                throws IOException {
            if (!PaimonManifestClosure.localPath(table, path) || !names.add(path.toString())
                    || objects >= maxObjects || size <= 0 || size > maxBytes - bytes
                    || table.fileIO().getFileStatus(path).getLen() != size) {
                throw new IOException("Lookup MOR physical output exceeds its original bounds or aliases another role");
            }
            objects++;
            bytes += size;
            return new CatalogObjectMembership.Required(path.toString(), size);
        }
    }
}
