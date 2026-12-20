package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.DeletionFile;
import org.pangrova.protocol.catalog.CatalogObjectMembership;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Verifies the independent LOOKUP effect; change files are never counted as live rewritten data. */
final class PaimonLookupMorCompactionEffect {
    private PaimonLookupMorCompactionEffect() {}

    record Verified(List<CatalogObjectMembership.Required> data,
            List<CatalogObjectMembership.Required> changelog, List<CatalogObjectMembership.Required> indexes,
            long events, List<DataFileMeta> visibleFiles, Map<String, DeletionFile> vectors,
            List<PaimonManifestClosure.DataFile> removed) {
        Verified {
            data = List.copyOf(data);
            changelog = List.copyOf(changelog);
            indexes = List.copyOf(indexes);
            visibleFiles = List.copyOf(visibleFiles);
            vectors = Map.copyOf(vectors);
            removed = List.copyOf(removed);
        }
    }

    /** The first lookup against a fully settled base can promote a single new run and mask old rows. */
    static boolean pending(FileStoreTable table, PaimonLookupMorCompactionInputs.Group group) {
        String scheme = java.net.URI.create(table.location().toString()).getScheme();
        return ("s3".equals(scheme) || "file".equals(scheme))
                && table.coreOptions().writeOnly() && PaimonManifestClosure.supportsLookupMor(table)
                && table.schema().id() == 0 && !table.coreOptions().indexFileInDataFileDir()
                && group.vectors().isEmpty() && group.files().size() == 2
                && group.files().get(0).level() > 1 && group.files().get(1).level() == 0
                && group.files().stream().allMatch(file -> file.schemaId() == table.schema().id());
    }

    /** Every effect covers a full bucket. Only a new, independently typed vector can mask a retained file. */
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
        var retained = new HashMap<>(before);
        var removed = new ArrayList<PaimonManifestClosure.DataFile>();
        for (var file : increment.compactBefore()) {
            checkpoint.run();
            String uri = route.toPath(file).toString();
            var member = original.data().physical().dataFiles().get(uri);
            if (member == null || !retained.remove(uri, file.copyWithoutStats())) {
                throw new IOException("Lookup MOR compaction altered an original input descriptor");
            }
            removed.add(member);
        }
        var remaining = new ArrayList<DataFileMeta>();
        if (!retained.isEmpty()) {
            if (!pending(table, group) || retained.size() != 1 || retained.values().iterator().next().level() <= 1
                    || increment.compactAfter().size() != 1) {
                throw new IOException("Lookup MOR compaction did not settle all original pending files");
            }
            remaining.add(group.files().get(0));
        }
        var existing = new HashSet<>(original.data().objectsByUri().keySet());
        original.changelog().ifPresent(changes -> {
            for (var object : changes.objects()) {
                checkpoint.run();
                existing.add(object.uri());
            }
        });
        var budget = new OutputBudget(existing, maxOutputObjects, maxOutputBytes);
        var data = new ArrayList<CatalogObjectMembership.Required>();
        for (var file : increment.compactAfter()) {
            checkpoint.run();
            if (file.level() <= 0) throw new IOException("Lookup MOR rewrite did not settle all pending DATA");
            var path = route.toPath(file);
            if (!retained.isEmpty() && file.level() >= group.files().get(0).level()) {
                throw new IOException("Lookup MOR pending run cannot replace the retained base level");
            }
            if (!retained.isEmpty() && before.containsKey(path.toString())) {
                var pending = group.files().get(1);
                if (!path.equals(route.toPath(pending))
                        || !pending.upgrade(file.level()).copyWithoutStats().equals(file.copyWithoutStats())) {
                    throw new IOException("Lookup MOR promotion changed original immutable DATA");
                }
            } else {
                data.add(budget.observe(table, path, file));
            }
            remaining.add(file);
        }
        var events = new ArrayList<CatalogObjectMembership.Required>();
        long rows = 0;
        for (var file : increment.changelogFiles()) {
            checkpoint.run();
            events.add(budget.observe(table, route.toPath(file), file));
            rows = Math.addExact(rows, file.rowCount());
        }
        var indexes = verifyIndexEffect(table, original, group.bucket(), increment, budget, checkpoint);
        var vectors = increment.newIndexFiles().isEmpty() ? Map.<String, DeletionFile>of()
                : PaimonMowCompactionEffects.vectors(table, group.bucket(), increment.newIndexFiles().get(0),
                        retained, checkpoint);
        checkpoint.run();
        return new Verified(data, events, indexes, rows, remaining, vectors, removed);
    }

    /** Verify the preserved visible row stream as well as independent physical and changelog effects. */
    static PaimonFixedPrimaryKeyCompaction.LogicalRows verifyLogicalRows(FileStoreTable table, Snapshot parent,
            PaimonLookupMorCompactionInputs.Group group, Verified effect, org.apache.paimon.disk.IOManager io,
            long maxRowBytes, Runnable checkpoint) throws IOException {
        if (maxRowBytes <= 0) throw new IOException("LOOKUP MOR needs its original logical row bound");
        long rows = group.files().stream().mapToLong(DataFileMeta::rowCount).reduce(0L, Math::addExact);
        var before = PaimonMowCompactionEffects.logical(table, parent, group.bucket(), group.files(), group.vectors(),
                io, rows, maxRowBytes, checkpoint);
        if (pending(table, group)) {
            long visible = effect.visibleFiles().stream().mapToLong(DataFileMeta::rowCount).reduce(0L, Math::addExact);
            for (var vector : effect.vectors().values()) {
                if (vector.cardinality() == null) throw new IOException("LOOKUP mask lacks deletion cardinality");
                visible = Math.subtractExact(visible, vector.cardinality());
            }
            if (visible != before.count()) throw new IOException("LOOKUP mask left missing or duplicate visible rows");
        }
        var after = PaimonMowCompactionEffects.logical(table, parent, group.bucket(),
                effect.visibleFiles(), effect.vectors(), io, rows, maxRowBytes, checkpoint);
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
                    || index.dvRanges() == null || index.dvRanges().size() > 1
                    || !PaimonManifestClosure.localName(index.fileName()) || index.fileSize() <= 0) {
                throw new IOException("Lookup MOR SDK requires a bounded local deletion index");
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
        if (increment.compactBefore().isEmpty() || increment.compactBefore().size() > group.files().size()
                || increment.compactAfter().isEmpty()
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
