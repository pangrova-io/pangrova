package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.FileEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestEntrySerializer;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ManifestFileMetaSerializer;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.utils.FileStorePathFactory;
import org.apache.paimon.utils.ObjectsFile;
import org.pangrova.connector.paimon.enums.PaimonManifestSelectionKind;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Bounded dependency inventory of the current Paimon 2.1.1 plain append-only table cohort.
 * APPEND and COMPACT have distinct entry points and manifest semantics. Decodes actual metadata rows,
 * never lists a warehouse or reads row payloads. A traversal by itself does NOT authenticate FileIO versions.
 * The caller must supply the previously admitted FileIO; the public object route must not install a current-key one.
 */
final class PaimonManifestClosure {
    record Budget(long metadataBytes, int metadataOpens, int records, int uniqueObjects, long pathBytes) {
        private static final long MAX_METADATA_BYTES = 256L * 1024 * 1024;
        private static final int MAX_OPENS = 32768;
        private static final int MAX_RECORDS = 1048576;
        static final int MAX_OBJECTS = PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS;
        static final long MAX_PATH_BYTES = PaimonRetainedPublication.MAX_SDK_IDENTITY_BYTES;

        static Budget maximum() {
            return new Budget(MAX_METADATA_BYTES, MAX_OPENS, MAX_RECORDS, MAX_OBJECTS, MAX_PATH_BYTES);
        }

        Budget {
            if (metadataBytes < 1 || metadataBytes > MAX_METADATA_BYTES
                    || metadataOpens < 1 || metadataOpens > MAX_OPENS
                    || records < 1 || records > MAX_RECORDS || uniqueObjects < 1 || uniqueObjects > MAX_OBJECTS
                    || pathBytes < 1 || pathBytes > MAX_PATH_BYTES) {
                throw new IllegalArgumentException("Unqualified Paimon manifest traversal budget");
            }
        }
    }

    private final FileStoreTable table;
    private final FileIO reader;
    private final FileStorePathFactory paths;
    private final Budget budget;
    private final Runnable checkpoint;
    private final PaimonManifestSelectionKind kind;
    private final Map<FileEntry.Identifier, ManifestEntry> merged = new LinkedHashMap<>();
    private long mergedIdentityBytes;
    private final TreeMap<String, CatalogObjectMembership.Required> selected =
            new TreeMap<>(PaimonManifestClosure::utf8Order);
    private final TreeMap<String, DataFile> dataFiles = new TreeMap<>(PaimonManifestClosure::utf8Order);
    private final Map<String, DataFileMeta> sdkSelectedFiles = new LinkedHashMap<>();
    private final Map<String, org.apache.paimon.table.source.DeletionFile> mowVectors = new LinkedHashMap<>();
    private final Map<Integer, org.apache.paimon.index.IndexFileMeta> mowIndexes = new LinkedHashMap<>();
    private final Map<Integer, List<CatalogObjectMembership.Required>> dynamicIndexes = new TreeMap<>();
    private final java.util.Set<Long> verifiedHistoricalSchemas = new java.util.HashSet<>();
    private final boolean retainOrdinarySdkFiles;
    private long pathBytes;
    private long encoded;
    private int opens;
    private int records;

    private PaimonManifestClosure(FileStoreTable table, FileIO reader, Budget budget, Runnable checkpoint,
            PaimonManifestSelectionKind kind, boolean retainOrdinarySdkFiles) {
        this.retainOrdinarySdkFiles = retainOrdinarySdkFiles;
        this.table = Objects.requireNonNull(table);
        this.reader = Objects.requireNonNull(reader);
        this.budget = Objects.requireNonNull(budget);
        this.checkpoint = Objects.requireNonNull(checkpoint);
        this.kind = Objects.requireNonNull(kind);
        this.paths = table.store().pathFactory();
        if (table.fileIO() != reader || !table.location().equals(paths.root())) throw unsupported();
    }

    /** Returns a sorted unique complete selection only after the whole traversal succeeded, never a partial result. */
    static Iterator<CatalogObjectMembership.Required> inspectAppend(FileStoreTable table, Snapshot s, FileIO reader,
            Budget budget) throws IOException {
        return inspectAppendSelection(table, s, reader, budget).objects().iterator();
    }

    /** The primary data-file subset comes from SDK manifest entries, not filename conventions. */
    record DataFile(String uri, long bytes, long rows, long schemaId, BinaryRow partition,
            int bucket, int totalBuckets, String physicalFingerprint,
            List<CatalogObjectMembership.Required> alignedObjects) {
        DataFile {
            partition = Objects.requireNonNull(partition).copy();
            alignedObjects = List.copyOf(alignedObjects);
        }

        @Override
        public BinaryRow partition() {
            return partition.copy();
        }
    }

    record Selection(List<CatalogObjectMembership.Required> objects, Map<String, DataFile> dataFiles) {
        Selection {
            objects = List.copyOf(objects);
            dataFiles = Map.copyOf(dataFiles);
        }
    }

    /** A private fixed-key cohort carries the actual detached SDK metadata as well as exact object membership. */
    static final class FixedPrimaryKeySelection {
        private final String tableRoot;
        private final long snapshotId;
        private final long schemaId;
        private final Selection physical;
        private final Map<String, DataFileMeta> sdkFiles;
        private final Map<Integer, List<DataFileMeta>> buckets;

        private FixedPrimaryKeySelection(String tableRoot, long snapshotId, long schemaId, Selection physical,
                Map<String, DataFileMeta> sdkFiles) {
            this.tableRoot = tableRoot;
            this.snapshotId = snapshotId;
            this.schemaId = schemaId;
            this.physical = physical;
            this.sdkFiles = Map.copyOf(sdkFiles);
            if (!physical.dataFiles().keySet().equals(sdkFiles.keySet())) {
                throw new IllegalArgumentException("Fixed primary-key manifest metadata differs from its objects");
            }
            // Index once under the same bounded snapshot inventory. Repeated page/group
            // reconstruction must not rescan every file for every bucket.
            var grouped = new java.util.HashMap<Integer, List<DataFileMeta>>();
            physical.dataFiles().values().stream()
                    .sorted(java.util.Comparator.comparing(DataFile::uri, PaimonManifestClosure::utf8Order))
                    .forEach(file -> grouped.computeIfAbsent(file.bucket(), ignored -> new java.util.ArrayList<>())
                            .add(this.sdkFiles.get(file.uri())));
            grouped.replaceAll((bucket, files) -> List.copyOf(files));
            buckets = Map.copyOf(grouped);
        }

        Selection physical() { return physical; }

        Map<String, DataFileMeta> sdkFiles() { return sdkFiles; }

        java.util.Set<Integer> bucketIds() { return buckets.keySet(); }

        void requireOriginal(FileStoreTable table, Snapshot snapshot) throws IOException {
            if (!tableRoot.equals(table.location().toString()) || snapshotId != snapshot.id()
                    || schemaId != snapshot.schemaId() || schemaId != table.schema().id()) {
                throw new IOException("Fixed primary-key inventory differs from its original snapshot");
            }
        }

        List<DataFileMeta> completeBucket(int bucket) {
            return buckets.getOrDefault(bucket, List.of());
        }
    }

    /** Reopen only the requested official fixed primary-key snapshot; the append contracts are unchanged. */
    static FixedPrimaryKeySelection inspectFixedPrimaryKeySelection(FileStoreTable table, Snapshot snapshot,
            FileIO reader, Budget budget, Runnable checkpoint) throws IOException {
        var kind = switch (snapshot.commitKind()) {
            case APPEND -> PaimonManifestSelectionKind.FIXED_PRIMARY_KEY_APPEND;
            case COMPACT -> PaimonManifestSelectionKind.FIXED_PRIMARY_KEY_COMPACT;
            default -> throw new UnsupportedOperationException("Unsupported fixed primary-key snapshot kind");
        };
        var walk = walk(table, snapshot, reader, budget, checkpoint, kind);
        return new FixedPrimaryKeySelection(table.location().toString(), snapshot.id(), snapshot.schemaId(),
                walk.selection(), walk.sdkSelectedFiles);
    }

    /** Independent original fixed MOW closure: data and official DV-index members are both mandatory. */
    record MowSelection(String tableRoot, long snapshotId, long schemaId, Selection physical,
            Map<String, DataFileMeta> sdkFiles, Map<String, org.apache.paimon.table.source.DeletionFile> vectors,
            Map<Integer, org.apache.paimon.index.IndexFileMeta> indexes,
            Map<Integer, List<DataFile>> buckets, Map<String, CatalogObjectMembership.Required> objectsByUri) {
        MowSelection(String tableRoot, long snapshotId, long schemaId, Selection physical,
                Map<String, DataFileMeta> sdkFiles, Map<String, org.apache.paimon.table.source.DeletionFile> vectors,
                Map<Integer, org.apache.paimon.index.IndexFileMeta> indexes) {
            this(tableRoot, snapshotId, schemaId, physical, sdkFiles, vectors, indexes,
                    groupBuckets(physical), indexObjects(physical));
        }

        MowSelection {
            sdkFiles = Map.copyOf(sdkFiles);
            vectors = Map.copyOf(vectors);
            indexes = Map.copyOf(indexes);
            buckets = Map.copyOf(buckets);
            objectsByUri = Map.copyOf(objectsByUri);
            if (!physical.dataFiles().keySet().equals(sdkFiles.keySet())
                    || !sdkFiles.keySet().containsAll(vectors.keySet())) {
                throw new IllegalArgumentException("Fixed MOW inventory differs from its official manifest");
            }
        }

        private static Map<Integer, List<DataFile>> groupBuckets(Selection physical) {
            var result = new java.util.HashMap<Integer, List<DataFile>>();
            physical.dataFiles().values().stream()
                    .sorted(java.util.Comparator.comparing(DataFile::uri, PaimonManifestClosure::utf8Order))
                    .forEach(file -> result.computeIfAbsent(file.bucket(), ignored -> new java.util.ArrayList<>())
                            .add(file));
            result.replaceAll((bucket, files) -> List.copyOf(files));
            return Map.copyOf(result);
        }

        private static Map<String, CatalogObjectMembership.Required> indexObjects(Selection physical) {
            var result = new java.util.HashMap<String, CatalogObjectMembership.Required>();
            for (var object : physical.objects()) result.put(object.uri(), object);
            return Map.copyOf(result);
        }

        List<DataFile> bucketFiles(int bucket) { return buckets.getOrDefault(bucket, List.of()); }

        void requireOriginal(FileStoreTable table, Snapshot snapshot) throws IOException {
            if (!tableRoot.equals(table.location().toString()) || snapshotId != snapshot.id()
                    || schemaId != snapshot.schemaId() || schemaId != table.schema().id()) {
                throw new IOException("Fixed MOW inventory differs from its original snapshot");
            }
        }
    }

    static MowSelection inspectFixedMowSelection(FileStoreTable table, Snapshot snapshot, FileIO reader,
            Budget budget, Runnable checkpoint) throws IOException {
        var kind = switch (snapshot.commitKind()) {
            case APPEND -> PaimonManifestSelectionKind.FIXED_MOW_APPEND;
            case COMPACT -> PaimonManifestSelectionKind.FIXED_MOW_COMPACT;
            default -> throw new UnsupportedOperationException("Unsupported fixed MOW snapshot kind");
        };
        var closure = walk(table, snapshot, reader, budget, checkpoint, kind);
        return new MowSelection(table.location().toString(), snapshot.id(), snapshot.schemaId(),
                closure.selection(), closure.sdkSelectedFiles, closure.mowVectors, closure.mowIndexes);
    }

    static Selection inspectAppendSelection(FileStoreTable table, Snapshot s, FileIO reader, Budget budget)
            throws IOException {
        return inspectAppendSelection(table, s, reader, budget, () -> {});
    }

    static Selection inspectAppendSelection(FileStoreTable table, Snapshot s, FileIO reader, Budget budget,
            Runnable checkpoint) throws IOException {
        return inspect(table, s, reader, budget, checkpoint, PaimonManifestSelectionKind.APPEND);
    }

    /** Keep the original SDK sequence intervals and levels for the isolated external APPEND reader. */
    static Selection externalAppend(FileStoreTable table, Snapshot snapshot, Budget budget, Runnable checkpoint,
            java.util.function.BiConsumer<DataFile, DataFileMeta> visit) throws IOException {
        var walk = new PaimonManifestClosure(table, table.fileIO(), budget, checkpoint,
                PaimonManifestSelectionKind.APPEND, true);
        walk.inspect(snapshot);
        for (var file : walk.dataFiles.values()) {
            checkpoint.run();
            visit.accept(file, Objects.requireNonNull(walk.sdkSelectedFiles.get(file.uri())));
        }
        return walk.selection();
    }

    /** APPEND whose original accepted parent explicitly carries compacted manifest history. */
    static Selection inspectAppendCompactedBase(FileStoreTable table, Snapshot s, FileIO reader, Budget budget,
            Runnable checkpoint) throws IOException {
        return inspect(table, s, reader, budget, checkpoint, PaimonManifestSelectionKind.APPEND_COMPACTED_BASE);
    }

    /**
     * Private structural proof of one SDK COMPACT closure. It admits no new
     * publication or public reader, and is distinct from the existing APPEND proof.
     */
    static Selection inspectCompactionSelection(FileStoreTable table, Snapshot s, FileIO reader, Budget budget,
            Runnable checkpoint) throws IOException {
        return inspect(table, s, reader, budget, checkpoint, PaimonManifestSelectionKind.COMPACT);
    }

    record SegmentedSelection(Selection physical, Map<String, DataFileMeta> sdkFiles) {
        SegmentedSelection {
            sdkFiles = Map.copyOf(sdkFiles);
            if (!physical.dataFiles().keySet().equals(sdkFiles.keySet())) {
                throw new UnsupportedOperationException("Paimon segmented plan requires an exact ordinary closure");
            }
        }
    }

    static SegmentedSelection inspectSegmented(FileStoreTable table, Snapshot snapshot, FileIO reader,
            Budget budget, boolean compactHistory, Runnable checkpoint) throws IOException {
        var kind = switch (snapshot.commitKind()) {
            case APPEND -> compactHistory ? PaimonManifestSelectionKind.APPEND_COMPACTED_BASE
                    : PaimonManifestSelectionKind.APPEND;
            case COMPACT -> PaimonManifestSelectionKind.COMPACT;
            default -> throw new UnsupportedOperationException("Unsupported Paimon segmented snapshot kind");
        };
        if (!ordinaryCompaction(table.coreOptions())) {
            throw new UnsupportedOperationException("Paimon segmented plan requires an exact ordinary closure");
        }
        checkpoint.run();
        var walk = new PaimonManifestClosure(table, reader, budget, checkpoint, kind, true);
        walk.inspect(snapshot);
        checkpoint.run();
        return new SegmentedSelection(walk.selection(), walk.sdkSelectedFiles);
    }

    record DynamicHashSelection(String tableRoot, long snapshotId, String snapshotUuid, Selection physical,
            Map<Integer, List<CatalogObjectMembership.Required>> bucketIndexes, Map<String, DataFileMeta> sdkFiles,
            Map<Integer, List<DataFile>> dataByBucket) {
        DynamicHashSelection {
            var detached = new TreeMap<Integer, List<CatalogObjectMembership.Required>>();
            bucketIndexes.forEach((bucket, members) -> detached.put(bucket, List.copyOf(members)));
            bucketIndexes = java.util.Collections.unmodifiableMap(detached);
            sdkFiles = Map.copyOf(sdkFiles);
            var ordered = new TreeMap<Integer, List<DataFile>>();
            dataByBucket.forEach((bucket, files) -> ordered.put(bucket, List.copyOf(files)));
            dataByBucket = java.util.Collections.unmodifiableMap(ordered);
            if (!physical.dataFiles().keySet().equals(sdkFiles.keySet())) {
                throw new IllegalArgumentException("Dynamic Paimon inventory lacks its original SDK descriptors");
            }
        }

        CatalogObjectMembership verifyOriginal(Snapshot original, CatalogObjectMembership.Scope scope,
                Iterator<CatalogObjectMembership.ExactReceipt> receipts) throws IOException {
            if (!tableRoot.equals(scope.tableRoot()) || snapshotId != original.id()
                    || !snapshotUuid.equals(original.uuid())) {
                throw new IOException("Dynamic Paimon inventory belongs to a different exact table or snapshot");
            }
            return CatalogObjectMembership.verifyExact(scope, physical.objects().iterator(), receipts);
        }
    }

    /** Bounded immutable layout evidence only; does not admit a Worker or a dynamic format commit. */
    static DynamicHashSelection inspectDynamicHashKey(FileStoreTable table, Snapshot snapshot, FileIO reader,
            Budget budget, Runnable checkpoint) throws IOException {
        var kind = switch (snapshot.commitKind()) {
            case APPEND -> PaimonManifestSelectionKind.DYNAMIC_HASH_KEY_APPEND;
            case COMPACT -> PaimonManifestSelectionKind.DYNAMIC_HASH_KEY_COMPACT;
            default -> throw new UnsupportedOperationException("Unsupported dynamic Paimon snapshot kind");
        };
        var closure = walk(table, snapshot, reader, budget, checkpoint, kind);
        var selected = closure.selection();
        var buckets = new TreeMap<Integer, List<DataFile>>();
        for (var member : selected.dataFiles().values()) {
            checkpoint.run();
            buckets.computeIfAbsent(member.bucket(), ignored -> new java.util.ArrayList<>()).add(member);
        }
        return new DynamicHashSelection(table.location().toString(), snapshot.id(), snapshot.uuid(),
                selected, closure.dynamicIndexes, closure.sdkSelectedFiles, buckets);
    }

    record ChangelogFile(String uri, long bytes, long rows, int bucket, long schemaId,
            String sdkFileIdentity) {}

    record LookupChangelogSelection(String tableRoot, long snapshotId, String snapshotUuid,
            List<CatalogObjectMembership.Required> objects, List<ChangelogFile> files, long rows) {
        LookupChangelogSelection {
            objects = List.copyOf(objects);
            files = List.copyOf(files);
        }

        CatalogObjectMembership verifyOriginal(Snapshot snapshot, CatalogObjectMembership.Scope scope,
                Iterator<CatalogObjectMembership.ExactReceipt> receipts) throws IOException {
            if (snapshotId != snapshot.id() || !snapshotUuid.equals(snapshot.uuid())
                    || !tableRoot.equals(scope.tableRoot())) {
                throw new IOException("Lookup changelog differs from the original SDK snapshot and storage scope");
            }
            return CatalogObjectMembership.verifyExact(scope, objects.iterator(), receipts);
        }
    }

    /**
     * Only the SDK's separately named LOOKUP changelog for one compacted snapshot.
     * Changelog objects are never added to the live data-file map or treated as write authority.
     */
    static LookupChangelogSelection inspectLookupChangelog(FileStoreTable table, Snapshot snapshot, FileIO reader,
            Budget budget, Runnable checkpoint) throws IOException {
        var walk = new PaimonManifestClosure(
                table, reader, budget, checkpoint, PaimonManifestSelectionKind.LOOKUP_CHANGELOG_COMPACT, false);
        walk.requireLookupChangelog(snapshot);
        return walk.readLookupChangelog(snapshot);
    }

    private void requireLookupChangelog(Snapshot snapshot) {
        var options = table.coreOptions();
        if (snapshot.version() != 3 || snapshot.commitKind() != kind.commitKind()
                || snapshot.id() <= 0 || snapshot.uuid() == null || snapshot.uuid().isBlank()
                || snapshot.schemaId() != table.schema().id()
                || snapshot.changelogManifestList() == null || snapshot.changelogManifestListSize() == null
                || snapshot.changelogRecordCount() == null || snapshot.changelogRecordCount() <= 0) {
            throw unsupported();
        }
        if (table.bucketMode() != BucketMode.HASH_FIXED || options.bucket() <= 0
                || table.primaryKeys().isEmpty() || !table.partitionKeys().isEmpty()
                || options.changelogProducer() != CoreOptions.ChangelogProducer.LOOKUP
                || options.mergeEngine() != CoreOptions.MergeEngine.DEDUPLICATE
                || !"parquet".equalsIgnoreCase(options.formatType().toString())
                || !ordinaryStorage(options) || !ordinarySchema(table.rowType())) {
            throw unsupported();
        }
    }

    private LookupChangelogSelection readLookupChangelog(Snapshot snapshot) throws IOException {
        var manifestList = snapshot.changelogManifestList();
        name(manifestList);
        var path = paths.toManifestListPath(manifestList);
        var list = table.store().manifestListFactory().create();
        beforeOpen(list, path, snapshot.changelogManifestListSize());
        var codec = new ManifestFileMetaSerializer();
        var files = new java.util.ArrayList<ChangelogFile>();
        readRows(list, path, snapshot.changelogManifestListSize(),
                row -> readLookupChangelogManifest(codec.fromRow(row), files));
        long rows = files.stream().mapToLong(ChangelogFile::rows).reduce(0, Math::addExact);
        if (files.isEmpty() || rows != snapshot.changelogRecordCount()) {
            throw new IOException("Lookup changelog row count differs from the official SDK snapshot");
        }
        checkpoint.run();
        return new LookupChangelogSelection(table.location().toString(), snapshot.id(), snapshot.uuid(),
                List.copyOf(selected.values()), files, rows);
    }

    private void readLookupChangelogManifest(ManifestFileMeta metadata, List<ChangelogFile> files) throws IOException {
        name(metadata.fileName());
        requireCurrentSchema(metadata.schemaId());
        if (metadata.numDeletedFiles() != 0 || metadata.numAddedFiles() <= 0
                || metadata.numAddedFiles() > budget.records() - records) {
            throw unsupported();
        }
        var path = paths.toManifestFilePath(metadata.fileName());
        var manifest = table.store().manifestFileFactory().create();
        beforeOpen(manifest, path, metadata.fileSize());
        var codec = new ManifestEntrySerializer();
        long count = readRows(manifest, path, metadata.fileSize(), row -> files.add(
                lookupChangelogFile(codec.fromRow(row))));
        if (count != metadata.numAddedFiles()) {
            throw new IOException("Lookup changelog manifest ADD count differs from the SDK");
        }
    }

    private ChangelogFile lookupChangelogFile(ManifestEntry entry) throws IOException {
        var file = entry.file();
        if (entry.kind() != FileKind.ADD || entry.partition().getFieldCount() != 0 || entry.bucket() < 0
                || entry.bucket() >= table.coreOptions().bucket()
                || entry.totalBuckets() != table.coreOptions().bucket()
                || file.fileSize() <= 0 || file.rowCount() <= 0 || !file.extraFiles().isEmpty()
                || !file.fileFormat().equalsIgnoreCase("parquet")) {
            throw unsupported();
        }
        var path = requireFile(entry).toPath(file);
        if (!add(path, file.fileSize()) || reader.getFileStatus(path).getLen() != file.fileSize()) {
            throw new IOException("Lookup changelog file identity or physical size differs");
        }
        return new ChangelogFile(path.toString(), file.fileSize(), file.rowCount(), entry.bucket(),
                file.schemaId(), physicalFingerprint(entry));
    }

    record LookupMorSelection(String snapshotUuid, MowSelection data,
            java.util.Optional<LookupChangelogSelection> changelog) {
        List<CatalogObjectMembership.Required> completeObjects() {
            return java.util.stream.Stream.concat(data.physical().objects().stream(),
                            changelog.stream().flatMap(selected -> selected.objects().stream()))
                    .sorted(java.util.Comparator.comparing(CatalogObjectMembership.Required::uri,
                            PaimonManifestClosure::utf8Order)).toList();
        }

        void requireOriginal(FileStoreTable table, Snapshot snapshot) throws IOException {
            data.requireOriginal(table, snapshot);
            if (!snapshotUuid.equals(snapshot.uuid()) || !supportsLookupMor(table)) {
                throw new IOException("Lookup MOR inventory differs from its original SDK snapshot");
            }
        }
    }

    /** Fixed-key LOOKUP merge-on-read is separate from the no-changelog visible MOW role. */
    static LookupMorSelection inspectLookupMor(FileStoreTable table, Snapshot snapshot, FileIO reader,
            Budget budget, Runnable checkpoint) throws IOException {
        var kind = switch (snapshot.commitKind()) {
            case APPEND -> PaimonManifestSelectionKind.LOOKUP_MOR_APPEND;
            case COMPACT -> PaimonManifestSelectionKind.LOOKUP_MOR_COMPACT;
            default -> throw new UnsupportedOperationException("Unsupported lookup MOR snapshot kind");
        };
        var closure = walk(table, snapshot, reader, budget, checkpoint, kind);
        var physical = closure.selection();
        var original = new MowSelection(table.location().toString(), snapshot.id(), snapshot.schemaId(),
                physical, closure.sdkSelectedFiles, closure.mowVectors, closure.mowIndexes);
        java.util.Optional<LookupChangelogSelection> changelog = java.util.Optional.empty();
        if ((snapshot.changelogManifestList() == null) != (snapshot.changelogManifestListSize() == null)
                || (snapshot.changelogManifestList() == null && snapshot.changelogRecordCount() != null
                        && snapshot.changelogRecordCount() != 0)) {
            throw new IOException("Malformed lookup MOR snapshot changelog identity");
        }
        if (snapshot.changelogManifestList() != null) {
            closure.requireLookupChangelog(snapshot);
            var changes = closure.readLookupChangelog(snapshot);
            // The physical read roster also retains the literal change files, but they're never DATA or DV inputs.
            var dataObjects = new java.util.HashSet<String>();
            for (var object : physical.objects()) {
                checkpoint.run();
                dataObjects.add(object.uri());
            }
            var changeObjects = changes.objects().stream().filter(object -> !dataObjects.contains(object.uri()))
                    .toList();
            changelog = java.util.Optional.of(new LookupChangelogSelection(changes.tableRoot(),
                    changes.snapshotId(), changes.snapshotUuid(), changeObjects, changes.files(), changes.rows()));
        }
        return new LookupMorSelection(snapshot.uuid(), original, changelog);
    }

    static boolean supportsLookupMor(FileStoreTable table) {
        return table.bucketMode() == BucketMode.HASH_FIXED && supportsLookupMor(table.schema());
    }

    static boolean supportsLookupMor(org.apache.paimon.schema.TableSchema schema) {
        var options = new CoreOptions(org.apache.paimon.options.Options.fromMap(schema.options()));
        return options.bucket() > 0
                && options.bucket() <= org.pangrova.protocol.catalog.PaimonFixedIssuedOutputs.MAX_SLOTS
                && schema.partitionKeys().isEmpty() && !schema.primaryKeys().isEmpty()
                && options.changelogProducer() == CoreOptions.ChangelogProducer.LOOKUP
                && options.mergeEngine() == CoreOptions.MergeEngine.DEDUPLICATE
                && options.sequenceField().isEmpty() && !options.snapshotSequenceOrdering() && !options.ignoreDelete()
                && options.deletionVectorsEnabled() && options.deletionVectorsMergeOnRead()
                && !options.rowTrackingEnabled() && !options.dataEvolutionEnabled()
                && "parquet".equalsIgnoreCase(options.formatType().toString())
                && ordinaryStorage(options) && ordinarySchema(schema.logicalRowType());
    }

    private static Selection inspect(FileStoreTable table, Snapshot s, FileIO reader, Budget budget,
            Runnable checkpoint, PaimonManifestSelectionKind kind) throws IOException {
        return walk(table, s, reader, budget, checkpoint, kind).selection();
    }

    private static PaimonManifestClosure walk(FileStoreTable table, Snapshot s, FileIO reader, Budget budget,
            Runnable checkpoint, PaimonManifestSelectionKind kind) throws IOException {
        checkpoint.run();
        var walk = new PaimonManifestClosure(table, reader, budget, checkpoint, kind, false);
        walk.inspect(s);
        checkpoint.run();
        return walk;
    }

    private Selection selection() {
        return new Selection(List.copyOf(selected.values()), dataFiles);
    }

    private void inspect(Snapshot s) throws IOException {
        requireSnapshotScope(s);
        schema(s.schemaId());
        readList(s.baseManifestList(), s.baseManifestListSize(), true);
        readList(s.deltaManifestList(), s.deltaManifestListSize(), false);
        if (kind.mergesHistory()) addCompactedMembers();
        if (kind.hasDeletionVectors() && s.indexManifest() != null) readMowIndexes(s.indexManifest());
        if (kind.dynamicHashKey()) {
            readDynamicHashIndexes(s.indexManifest());
            for (var file : dataFiles.values()) {
                checkpoint.run();
                if (!dynamicIndexes.containsKey(file.bucket())) {
                    throw new IOException("Dynamic Paimon data bucket lacks its original hash index membership");
                }
            }
        }
    }

    private void requireSnapshotScope(Snapshot s) {
        if (s.version() != 3 || s.commitKind() != kind.commitKind()
                || !supportsTable()
                || (!kind.lookupMor() && (s.changelogManifestList() != null || s.changelogManifestListSize() != null))
                || (!kind.hasDeletionVectors() && !kind.dynamicHashKey() && s.indexManifest() != null)
                || (kind.dynamicHashKey() && s.indexManifest() == null) || s.statistics() != null
                || table.schema().id() != s.schemaId() || !ordinarySchema(table.rowType())
                || !table.schemaManager().toSchemaPath(s.schemaId()).equals(new FileSystemSchemaManager(
                        reader, table.location(), "main").toSchemaPath(s.schemaId()))) {
            throw unsupported();
        }
        if (!ordinaryStorage(table.coreOptions())) throw unsupported();
        if (kind.mergesHistory() && !kind.hasDeletionVectors()) requireOrdinaryCompaction();
    }

    private boolean supportsTable() {
        if (kind.fixedMow()) return PaimonRetainedMowScan.supports(table);
        if (kind.lookupMor()) return supportsLookupMor(table);
        if (kind.fixedPrimaryKey()) return PaimonFixedPrimaryKeyCompaction.supports(table);
        if (kind.dynamicHashKey()) {
            return table.bucketMode() == BucketMode.HASH_DYNAMIC && supportsDynamicHash(table.schema());
        }
        return table.primaryKeys().isEmpty();
    }

    /** Durable schema preflight only; the reopened SDK instance must also report HASH_DYNAMIC. */
    static boolean supportsDynamicHash(org.apache.paimon.schema.TableSchema schema) {
        var options = new CoreOptions(org.apache.paimon.options.Options.fromMap(schema.options()));
        Integer maxBuckets = options.dynamicBucketMaxBuckets();
        return options.bucket() == -1 && schema.id() == 0 && schema.partitionKeys().isEmpty()
                && !schema.primaryKeys().isEmpty() && maxBuckets != null && maxBuckets > 0
                && maxBuckets <= CoreOptions.MAX_DYNAMIC_BUCKETS
                && options.mergeEngine() == CoreOptions.MergeEngine.DEDUPLICATE
                && options.sequenceField().isEmpty() && !options.snapshotSequenceOrdering()
                && !options.ignoreDelete() && ordinaryStorage(options) && ordinaryCompaction(options)
                && ordinarySchema(schema.logicalRowType());
    }

    private void addCompactedMembers() throws IOException {
        // The SDK merge keeps unmatched DELETE tombstones in its map for
        // incremental manifest merging. They are not live read dependencies.
        for (var entry : merged.values()) {
            if (entry.kind() == FileKind.ADD) addFile(entry);
        }
    }

    private void requireOrdinaryCompaction() {
        if (!ordinaryCompaction(table.coreOptions())) throw unsupported();
    }

    static boolean ordinaryCompaction(CoreOptions options) {
        return !options.rowTrackingEnabled() && !options.dataEvolutionEnabled()
                && !options.deletionVectorsEnabled()
                && options.changelogProducer() == CoreOptions.ChangelogProducer.NONE;
    }

    /** Exact SDK file identifier, not a digest of all sequence or statistics metadata. */
    static String physicalFingerprint(ManifestEntry entry) {
        return HexFormat.of().formatHex(PaimonFileIdentifier.digest(entry));
    }

    static boolean ordinaryStorage(CoreOptions options) {
        var declarations = options.toMap();
        // The SDK recognizes BYTES-as-BLOB and video fields separately from inline descriptors/views.
        // These routes can depend on other objects/tables not enumerated by this append manifest walk.
        return options.dataFileExternalPaths() == null && CoreOptions.blobField(declarations).isEmpty()
                && options.blobInlineField().isEmpty() && !options.blobAsDescriptor()
                && !declarations.containsKey(CoreOptions.BLOB_DESCRIPTOR_SOURCE_TABLE.key())
                // Removed SDK options are not an ordinary physical schema or a qualified compatibility path.
                && !declarations.containsKey("blob-external-storage-field")
                && !declarations.containsKey("blob-external-storage-path");
    }

    static boolean ordinarySchema(org.apache.paimon.types.RowType rowType) {
        return rowType.getFields().stream().allMatch(f -> switch (f.type().getTypeRoot()) {
            case CHAR, VARCHAR, BOOLEAN, BINARY, VARBINARY, DECIMAL, TINYINT, SMALLINT, INTEGER, BIGINT, FLOAT,
                    DOUBLE, DATE, TIME_WITHOUT_TIME_ZONE, TIMESTAMP_WITHOUT_TIME_ZONE,
                    TIMESTAMP_WITH_LOCAL_TIME_ZONE -> true;
            default -> false;
        });
    }

    private void readMowIndexes(String indexManifest) throws IOException {
        name(indexManifest);
        var manifest = table.store().indexManifestFileFactory().create();
        var path = manifest.indexManifestFilePath(indexManifest);
        long bytes = reader.getFileStatus(path).getLen();
        beforeOpen(manifest, path, bytes);
        var codec = new org.apache.paimon.manifest.IndexManifestEntrySerializer();
        readRows(manifest, path, bytes, row -> addMowIndex(codec.fromRow(row)));
    }

    private void readDynamicHashIndexes(String indexManifest) throws IOException {
        name(indexManifest);
        var manifest = table.store().indexManifestFileFactory().create();
        var path = manifest.indexManifestFilePath(indexManifest);
        long bytes = reader.getFileStatus(path).getLen();
        beforeOpen(manifest, path, bytes);
        var codec = new org.apache.paimon.manifest.IndexManifestEntrySerializer();
        readRows(manifest, path, bytes, row -> addDynamicHashIndex(codec.fromRow(row)));
    }

    private void addDynamicHashIndex(org.apache.paimon.manifest.IndexManifestEntry entry) {
        var index = entry.indexFile();
        int bucket = entry.bucket();
        if (entry.kind() != FileKind.ADD || entry.partition().getFieldCount() != 0
                || bucket < 0 || bucket >= table.coreOptions().dynamicBucketMaxBuckets()
                || !org.apache.paimon.index.HashIndexFile.HASH_INDEX.equals(index.indexType())
                || index.externalPath() != null || index.globalIndexMeta() != null || index.dvRanges() != null
                || index.fileSize() <= 0 || index.rowCount() <= 0) {
            throw unsupported();
        }
        name(index.fileName());
        var indexPaths = paths.indexFileFactory(entry.partition(), bucket);
        if (indexPaths.isExternalPath()) throw unsupported();
        var path = indexPaths.toPath(index);
        if (!add(path, index.fileSize())) throw unsupported();
        dynamicIndexes.computeIfAbsent(bucket, ignored -> new java.util.ArrayList<>())
                .add(selected.get(path.toString()));
    }

    private void addMowIndex(org.apache.paimon.manifest.IndexManifestEntry entry) {
        var index = entry.indexFile();
        int bucket = entry.bucket();
        if (entry.kind() != FileKind.ADD || entry.partition().getFieldCount() != 0
                || bucket < 0 || bucket >= table.coreOptions().bucket() || mowIndexes.containsKey(bucket)
                || !org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX
                        .equals(index.indexType())
                || index.externalPath() != null || index.globalIndexMeta() != null || index.fileSize() <= 0
                || index.dvRanges() == null || index.dvRanges().size() > budget.records() - records) {
            throw unsupported();
        }
        name(index.fileName());
        var indexPaths = paths.indexFileFactory(entry.partition(), bucket);
        if (indexPaths.isExternalPath()) throw unsupported();
        var path = indexPaths.toPath(index);
        if (!add(path, index.fileSize())) throw unsupported();
        var detached = new org.apache.paimon.index.IndexFileMeta(index.indexType(), index.fileName(),
                index.fileSize(), index.rowCount(), new LinkedHashMap<>(index.dvRanges()), null);
        mowIndexes.put(bucket, detached);
        var dataPaths = paths.createDataFilePathFactory(entry.partition(), bucket);
        for (var range : index.dvRanges().entrySet()) {
            record();
            checkpoint.run();
            addMowVector(range, path, index.fileSize(), dataPaths.parent());
        }
    }

    private void addMowVector(Map.Entry<String, org.apache.paimon.index.DeletionVectorMeta> range,
            Path index, long bytes, Path bucketPath) {
        var vector = range.getValue();
        name(vector.dataFileName());
        if (!range.getKey().equals(vector.dataFileName()) || vector.offset() < 0 || vector.length() < 4
                || vector.offset() > bytes || vector.length() > bytes - vector.offset()) {
            throw unsupported();
        }
        String dataUri = new Path(bucketPath, vector.dataFileName()).toString();
        var selectedFile = sdkSelectedFiles.get(dataUri);
        if (selectedFile == null || selectedFile.level() <= 0 || (vector.cardinality() != null
                && (vector.cardinality() < 0 || vector.cardinality() > selectedFile.rowCount()))) {
            throw unsupported();
        }
        var selectedVector = new org.apache.paimon.table.source.DeletionFile(index.toString(),
                vector.offset(), vector.length(), vector.cardinality());
        if (mowVectors.putIfAbsent(dataUri, selectedVector) != null) throw unsupported();
    }

    private void readList(String name, Long bytes, boolean base) throws IOException {
        name(name);
        if (bytes == null || bytes < 0) throw unsupported();
        Path path = paths.toManifestListPath(name);
        var file = table.store().manifestListFactory().create();
        beforeOpen(file, path, bytes);
        var codec = new ManifestFileMetaSerializer();
        readRows(file, path, bytes, row -> readManifest(codec.fromRow(row), base));
    }

    private void readManifest(ManifestFileMeta metadata, boolean base) throws IOException {
        name(metadata.fileName());
        if (metadata.numDeletedFiles() < 0 || metadata.numAddedFiles() < 0
                || (!kind.allowsDeletes(base) && metadata.numDeletedFiles() != 0)
                || metadata.numAddedFiles() > budget.records() - records
                || metadata.numDeletedFiles() > budget.records() - records - metadata.numAddedFiles()) {
            throw unsupported();
        }
        requireCurrentSchema(metadata.schemaId());
        var path = paths.toManifestFilePath(metadata.fileName());
        var file = table.store().manifestFileFactory().create();
        beforeOpen(file, path, metadata.fileSize());
        var codec = new ManifestEntrySerializer();
        if (!kind.mergesHistory()) {
            // Preserve the original additive traversal and its exact count.
            long adds = readRows(file, path, metadata.fileSize(), row -> addFile(codec.fromRow(row)));
            if (adds != metadata.numAddedFiles()) {
                throw new IllegalArgumentException("Paimon manifest ADD count differs");
            }
        } else {
            readCompactionManifest(metadata, path, file, codec);
        }
    }

    private void readCompactionManifest(ManifestFileMeta metadata, Path path, ObjectsFile<?> file,
            ManifestEntrySerializer codec) throws IOException {
        long[] counts = new long[2];
        readRows(file, path, metadata.fileSize(), row -> {
            var entry = codec.fromRow(row);
            counts[entry.kind() == FileKind.ADD ? 0 : 1]++;
            mergeCompactionEntry(entry);
        });
        if (counts[0] != metadata.numAddedFiles() || counts[1] != metadata.numDeletedFiles()) {
            throw new IllegalArgumentException("Paimon compaction manifest ADD/DELETE count differs");
        }
    }

    private long readRows(ObjectsFile<?> file, Path path, long bytes, RowVisitor callback) throws IOException {
        long count = 0;
        checkpoint.run();
        var progress = PaimonCompactionCheckpoint.progress(checkpoint);
        try (var rows = file.createIterator(path, bytes)) {
            while (true) {
                progress.run();
                if (!rows.hasNext()) break;
                record();
                callback.visit(rows.next());
                count++;
            }
        } catch (RuntimeException | IOException failure) {
            throw failure;
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while releasing Paimon manifest input", failure);
        } catch (Exception failure) {
            throw new IOException("Cannot close Paimon manifest input", failure);
        }
        return count;
    }

    @FunctionalInterface private interface RowVisitor {
        void visit(org.apache.paimon.data.InternalRow row) throws IOException;
    }

    private void addFile(ManifestEntry entry) throws IOException {
        if (entry.kind() != FileKind.ADD) throw unsupported();
        var layout = requireFile(entry);
        var file = entry.file();
        // The official SDK resolves primary files and aligned sidecars.
        var members = file.collectFiles(layout);
        if (members.isEmpty() || !members.get(0).equals(layout.toPath(file))) throw unsupported();
        var aligned = new java.util.ArrayList<CatalogObjectMembership.Required>(members.size());
        for (int i = 0; i < members.size(); i++) {
            var path = members.get(i);
            if (!add(path, i == 0 ? file.fileSize() : -1)) {
                throw new IllegalArgumentException("Repeated Paimon " + kind.label() + " file or sidecar");
            }
            aligned.add(selected.get(path.toString()));
        }
        String primary = members.get(0).toString();
        dataFiles.put(primary, new DataFile(primary, file.fileSize(), file.rowCount(), file.schemaId(),
                entry.partition(), entry.bucket(), entry.totalBuckets(), physicalFingerprint(entry), aligned));
        if (retainOrdinarySdkFiles && !kind.mergesHistory()) accountMergedIdentity(entry);
        if (kind.fixedPrimaryKey() || kind.hasDeletionVectors() || kind.dynamicHashKey() || retainOrdinarySdkFiles) {
            sdkSelectedFiles.put(primary, retainOrdinarySdkFiles ? file.copyWithoutStats() : file);
        }
    }

    private org.apache.paimon.io.DataFilePathFactory requireFile(ManifestEntry entry) throws IOException {
        var file = entry.file();
        if (file.fileSize() < 0 || file.rowCount() < 0 || file.externalPath().isPresent()) throw unsupported();
        requireCurrentSchema(file.schemaId());
        name(file.fileName());
        if (file.extraFiles().size() > budget.uniqueObjects() - selected.size()) throw unsupported();
        file.extraFiles().forEach(this::name);
        var layout = paths.createDataFilePathFactory(entry.partition(), entry.bucket());
        if (layout.isExternalPath()) throw unsupported();
        return layout;
    }

    private void mergeCompactionEntry(ManifestEntry entry) throws IOException {
        requireFile(entry);
        var file = entry.file();
        if ((!kind.fixedPrimaryKey() && !kind.hasDeletionVectors() && !kind.dynamicHashKey()
                && !SimpleStats.EMPTY_STATS.equals(file.keyStats()))
                || file.firstRowId() != null
                || (file.writeCols() != null && !file.writeCols().isEmpty())
                || (file.writeColsSequences() != null && file.writeColsSequences().length != 0)) {
            throw unsupported();
        }
        // Detach keys and metadata under the original bounded merge budget.
        // Append keeps its original empty-key condition; the separate fixed-key
        // route preserves exact SDK key bounds, sequence intervals and levels.
        var detached = ManifestEntry.create(entry.kind(), entry.partition().copy(), entry.bucket(),
                entry.totalBuckets(), file.copyWithoutStats());
        if (!entry.identifier().equals(detached.identifier())) throw unsupported();
        accountMergedIdentity(detached);
        if (kind.dynamicHashKey() && (detached.partition().getFieldCount() != 0
                || detached.bucket() < 0 || detached.bucket() >= table.coreOptions().dynamicBucketMaxBuckets()
                || detached.file().level() < 0 || !"parquet".equals(detached.file().fileFormat()))) {
            throw unsupported();
        }
        if (kind.fixedPrimaryKey()) {
            PaimonFixedPrimaryKeyCompaction.descriptor(table, detached.partition(), detached.bucket(),
                    detached.totalBuckets(), detached.file());
        } else if (kind.hasDeletionVectors()) {
            long acceptedSchema = kind.lookupMor() ? detached.file().schemaId() : table.schema().id();
            PaimonRetainedMowScan.requireDataFile(table, detached.partition(), detached.bucket(),
                    detached.totalBuckets(), detached.file(), acceptedSchema);
        }
        if (!merged.containsKey(detached.identifier()) && merged.size() >= budget.uniqueObjects()) {
            throw unsupported();
        }
        // Use the pinned SDK's exact partition/bucket/file identifier and
        // ADD/DELETE merge, not a pathname-only replacement assumption.
        FileEntry.mergeEntries(List.of(detached), merged);
    }

    private void accountMergedIdentity(ManifestEntry entry) {
        var file = entry.file();
        long bytes = entry.partition().getSizeInBytes() + binarySize(file.minKey()) + binarySize(file.maxKey())
                + utf8Length(file.fileName()) + 64L;
        byte[] embedded = file.embeddedIndex();
        if (embedded != null) bytes = Math.addExact(bytes, embedded.length);
        for (String extra : file.extraFiles()) bytes = Math.addExact(bytes, utf8Length(extra));
        // A cumulative bound also caps tombstones and transient replacements.
        if (bytes > budget.pathBytes() - mergedIdentityBytes) throw unsupported();
        mergedIdentityBytes += bytes;
    }

    private static long binarySize(BinaryRow row) { return row == null ? 0 : row.getSizeInBytes(); }
    private static long utf8Length(String value) { return value.getBytes(StandardCharsets.UTF_8).length; }

    private void requireCurrentSchema(long id) throws IOException {
        if (id == table.schema().id()) return;
        // Never guess evolution from an older ID. Only the separate LOOKUP role can prove that toggling
        // write-only changed no physical field, partitioning, key or other SDK semantics.
        boolean addition = kind.fixedPrimaryKey() && id == 0 && table.schema().id() == 1
                && table.location().toString().startsWith("s3://");
        if ((!addition && !kind.lookupMor()) || id < 0 || id > table.schema().id()) throw unsupported();
        if (verifiedHistoricalSchemas.contains(id)) return;
        var path = table.schemaManager().toSchemaPath(id);
        checkpoint.run();
        long bytes = reader.getFileStatus(path).getLen();
        if (bytes <= 0 || bytes > 4 * 1024 * 1024 || bytes > budget.metadataBytes() - encoded
                || opens >= budget.metadataOpens() || !add(path, bytes)) {
            throw unsupported();
        }
        encoded += bytes;
        opens++;
        byte[] raw;
        try (var stream = reader.newInputStream(path)) {
            raw = stream.readNBytes((int) bytes + 1);
        }
        if (raw.length != bytes) throw new IOException("Paimon historical schema stored length differs");
        PaimonMetadataJson.requireObject(raw);
        String json = StandardCharsets.UTF_8.newDecoder().decode(java.nio.ByteBuffer.wrap(raw)).toString();
        var original = org.apache.paimon.schema.TableSchema.fromJson(json);
        var current = table.schema();
        if (addition) {
            if (!(reader instanceof PaimonSharedObjectFileIO owned)) throw unsupported();
            owned.requireSchemaDigest(path, raw);
            PaimonPublishedAddition.require(table.location().toString(), original, current);
            checkpoint.run();
            verifiedHistoricalSchemas.add(id);
            return;
        }
        var originalOptions = new java.util.HashMap<>(original.options());
        var currentOptions = new java.util.HashMap<>(current.options());
        originalOptions.remove(CoreOptions.WRITE_ONLY.key());
        currentOptions.remove(CoreOptions.WRITE_ONLY.key());
        // SDK table creation may project the catalog-owned location into current schema options.
        String oldPath = originalOptions.remove("path");
        String currentPath = currentOptions.remove("path");
        if ((oldPath != null && !new Path(oldPath).equals(table.location()))
                || (currentPath != null && !new Path(currentPath).equals(table.location()))) {
            throw new IOException("Lookup MOR historical schema names a different table route");
        }
        if (original.id() != id || !original.fields().equals(current.fields())
                || !original.primaryKeys().equals(current.primaryKeys())
                || !original.partitionKeys().equals(current.partitionKeys())
                || !originalOptions.equals(currentOptions)) {
            throw new IOException("Lookup MOR schema changed more than the original write-only option");
        }
        checkpoint.run();
        verifiedHistoricalSchemas.add(id);
    }

    private void schema(long id) { add(table.schemaManager().toSchemaPath(id), -1); }

    private void beforeOpen(ObjectsFile<?> file, Path path, long bytes) throws IOException {
        checkpoint.run();
        if (file.fileIO() != reader || bytes < 0 || bytes > budget.metadataBytes() - encoded
                || opens >= budget.metadataOpens()) throw unsupported();
        if (!add(path, bytes)) throw new IllegalArgumentException("Duplicate Paimon manifest identity");
        if (file.fileSize(path) != bytes) throw new IOException("Paimon manifest stored length differs");
        checkpoint.run();
        encoded += bytes;
        opens++;
    }

    private boolean add(Path path, long bytes) {
        PaimonCompactionCheckpoint.progress(checkpoint).run();
        String uri = path.toString();
        if (!localPath(table, path)) throw unsupported();
        var item = new CatalogObjectMembership.Required(uri, bytes);
        var previous = selected.get(uri);
        if (previous != null) {
            if (previous.expectedBytes() != bytes) throw new IllegalArgumentException("Conflicting object length");
            return false;
        }
        long length = uri.getBytes(StandardCharsets.UTF_8).length;
        if (selected.size() >= budget.uniqueObjects() || length > budget.pathBytes() - pathBytes) {
            throw unsupported();
        }
        pathBytes += length;
        selected.put(uri, item);
        return true;
    }

    private void record() {
        if (records >= budget.records()) throw unsupported();
        records++;
    }

    private void name(String name) {
        if (!localName(name)) throw unsupported();
    }

    static boolean localName(String name) {
        return name != null && !name.isBlank() && !name.equals(".") && !name.equals("..")
                && name.indexOf('/') < 0 && name.indexOf('\\') < 0 && name.indexOf('%') < 0
                && name.indexOf('?') < 0 && name.indexOf('#') < 0;
    }

    static boolean localPath(FileStoreTable table, Path path) {
        String uri = path.toString();
        var parsed = path.toUri();
        return uri.startsWith(table.location() + "/") && parsed.normalize().equals(parsed)
                && parsed.getQuery() == null && parsed.getFragment() == null
                && uri.indexOf('%') < 0 && uri.indexOf('\\') < 0;
    }

    private IllegalArgumentException unsupported() {
        return new IllegalArgumentException("Unqualified Paimon " + kind.label()
                + " manifest scope or exceeded traversal budget");
    }

    // Unsigned UTF-8 ordering is code point ordering, not UTF-16 String ordering for supplementary characters.
    private static int utf8Order(String a, String b) {
        int i = 0;
        int j = 0;
        while (i < a.length() && j < b.length()) {
            int x = a.codePointAt(i);
            int y = b.codePointAt(j);
            if (x != y) return Integer.compare(x, y);
            i += Character.charCount(x);
            j += Character.charCount(y);
        }
        return Integer.compare(a.length() - i, b.length() - j);
    }
}
