package org.pangrova.connector.paimon.index;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.connector.api.index.SnapshotFileDelta;
import org.pangrova.connector.api.enums.SnapshotRelation;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.utils.SnapshotManager;

import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * Paimon implementation of {@link SnapshotAwareMetadata}.
 *
 * <p>Computes file-level diffs between two Paimon snapshots by scanning
 * data files at each snapshot and computing set differences. When the
 * starting snapshot has been expired, throws {@link SnapshotExpiredException}.</p>
 *
 * <p>The diff cache has a 64 MiB estimated retained-metadata budget, at most
 * 10,000 entries, and a 5-minute idle expiry. Large exact deltas still return
 * their complete result; they need not remain resident in the cache.</p>
 */
public final class PaimonSnapshotAwareMetadata implements SnapshotAwareMetadata {

    static final long MAXIMUM_SIZE = 10_000;
    static final long MAXIMUM_WEIGHT = 64L * 1024 * 1024;
    static final long EXPIRE_AFTER_ACCESS_MINUTES = 5;
    private static final long MINIMUM_ENTRY_WEIGHT = (MAXIMUM_WEIGHT + MAXIMUM_SIZE - 1) / MAXIMUM_SIZE;
    private static final long ESTIMATED_ENTRY_OVERHEAD = 128;
    private static final long ESTIMATED_FILE_OVERHEAD = 64;

    private final Table table;
    private final Cache<String, SnapshotFileDelta> diffCache;

    public PaimonSnapshotAwareMetadata(Table table) {
        this(table, buildDefaultCache());
    }

    PaimonSnapshotAwareMetadata(Table table, Cache<String, SnapshotFileDelta> diffCache) {
        this.table = table;
        this.diffCache = diffCache;
    }

    static Cache<String, SnapshotFileDelta> buildDefaultCache() {
        return Caffeine.newBuilder()
                .maximumWeight(MAXIMUM_WEIGHT)
                .weigher(PaimonSnapshotAwareMetadata::estimatedWeight)
                .expireAfterAccess(EXPIRE_AFTER_ACCESS_MINUTES, TimeUnit.MINUTES)
                .build();
    }

    /** Estimate only retained metadata, not the size in bytes of the referenced data files. */
    private static int estimatedWeight(String key, SnapshotFileDelta delta) {
        long weight = ESTIMATED_ENTRY_OVERHEAD + stringWeight(key);
        for (var file : delta.added()) {
            weight += ESTIMATED_FILE_OVERHEAD + stringWeight(file.path()) + stringWeight(file.format());
            if (weight >= Integer.MAX_VALUE) return Integer.MAX_VALUE;
        }
        for (String path : delta.removed()) {
            weight += stringWeight(path);
            if (weight >= Integer.MAX_VALUE) return Integer.MAX_VALUE;
        }
        // Preserve the former entry count ceiling even for tiny or empty deltas.
        return (int) Math.min(Integer.MAX_VALUE, Math.max(MINIMUM_ENTRY_WEIGHT, weight));
    }

    private static long stringWeight(String value) {
        // Include an object/list-slot allowance and conservatively charge UTF-16 characters.
        return ESTIMATED_FILE_OVERHEAD + 2L * value.length();
    }

    @Override
    public Optional<String> currentSnapshotId() {
        if (!(table instanceof FileStoreTable fileStoreTable)) {
            return Optional.empty();
        }
        Long snapshotId = fileStoreTable.snapshotManager().latestSnapshotId();
        return snapshotId == null
                ? Optional.empty()
                : Optional.of(Long.toString(snapshotId));
    }

    @Override
    public Optional<CurrentSnapshotFiles> currentSnapshotFiles() {
        return currentSnapshotId().map(snapshot -> new CurrentSnapshotFiles(snapshot, listFilesAtSnapshot(snapshot)));
    }

    @Override
    public List<SnapshotDataFile> listFilesAtSnapshot(String snapshotId) {
        return collectDataFiles(snapshotId).values().stream()
                .sorted(Comparator.comparing(SnapshotDataFile::path))
                .toList();
    }

    @Override
    public boolean snapshotAppliesDeletes(String snapshotId) {
        validateSnapshotExists(snapshotId);
        if (!(table instanceof FileStoreTable store)) {
            return true;
        }
        return !store.schema().primaryKeys().isEmpty();
    }

    @Override
    public SnapshotRelation relation(String leftSnapshotId, String rightSnapshotId) {
        validateSnapshotExists(leftSnapshotId);
        validateSnapshotExists(rightSnapshotId);
        long left = Long.parseLong(leftSnapshotId);
        long right = Long.parseLong(rightSnapshotId);
        if (left == right) {
            return SnapshotRelation.SAME;
        }
        return left < right
                ? SnapshotRelation.LEFT_ANCESTOR
                : SnapshotRelation.RIGHT_ANCESTOR;
    }

    @Override
    public SnapshotAdvance observeAdvance(String fromSnapshotId, String toSnapshotId) {
        SnapshotRelation lineage = relation(fromSnapshotId, toSnapshotId);
        if (lineage != SnapshotRelation.LEFT_ANCESTOR) return SnapshotAdvance.noAdvance(lineage);
        var from = collectDataFiles(fromSnapshotId);
        var target = collectDataFiles(toSnapshotId);
        var files = target.values().stream().sorted(Comparator.comparing(SnapshotDataFile::path)).toList();
        return new SnapshotAdvance(lineage, files, SnapshotFileDelta.between(from, target));
    }

    @Override
    public SnapshotFileDelta diffFiles(String fromSnapshotId, String toSnapshotId) {
        // Retention is mutable: cached file lists may not extend an expired snapshot's lifetime.
        if (fromSnapshotId != null) validateSnapshotExists(fromSnapshotId);
        validateSnapshotExists(toSnapshotId);
        String cacheKey = fromSnapshotId + ":" + toSnapshotId;
        return diffCache.get(cacheKey, key -> computeDiff(fromSnapshotId, toSnapshotId));
    }

    /** Clears the diff cache. Call after a batch of diff queries is complete. */
    public void clearDiffCache() {
        diffCache.invalidateAll();
    }

    private SnapshotFileDelta computeDiff(String fromSnapshotId, String toSnapshotId) {
        return SnapshotFileDelta.between(collectDataFiles(fromSnapshotId), collectDataFiles(toSnapshotId));
    }

    private Map<String, SnapshotDataFile> collectDataFiles(String snapshotId) {
        if (snapshotId == null) {
            return Map.of();
        }
        validateSnapshotExists(snapshotId);
        if (!(table instanceof FileStoreTable fileStoreTable)) {
            throw new IllegalStateException("Snapshot file listing requires a FileStoreTable");
        }
        try {
            Table snapshotView = retainedSnapshotView(fileStoreTable, snapshotId);
            return collectSelectedFiles(snapshotView, Long.parseLong(snapshotId));
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to read complete Paimon snapshot " + snapshotId, e);
        }
    }

    /** Complete physical inventory of an operation-local, exactly selected snapshot view. */
    public static List<SnapshotDataFile> selectedFiles(Table snapshotView, long snapshotId) {
        return collectSelectedFiles(snapshotView, snapshotId).values().stream()
                .sorted(Comparator.comparing(SnapshotDataFile::path)).toList();
    }

    private static Map<String, SnapshotDataFile> collectSelectedFiles(Table snapshotView, long snapshotId) {
        ReadBuilder readBuilder = snapshotView.newReadBuilder();
        Map<String, SnapshotDataFile> files = new LinkedHashMap<>();
        for (Split split : readBuilder.newScan().plan().splits()) {
            if (!(split instanceof DataSplit data) || data.snapshotId() != snapshotId) {
                throw new IllegalStateException("Paimon split differs from the selected snapshot");
            }
            collectFilesFromSplit(split, files);
        }
        return Map.copyOf(files);
    }

    private static void collectFilesFromSplit(
            Split split, Map<String, SnapshotDataFile> files) {
        if (!(split instanceof DataSplit dataSplit)) {
            throw new IllegalStateException(
                    "Cannot prove file coverage for Paimon split " + split.getClass().getName());
        }

        for (DataFileMeta fileMeta : dataSplit.dataFiles()) {
            SnapshotDataFile file = describeFile(dataSplit, fileMeta);
            if (files.put(file.path(), file) != null) {
                throw new IllegalStateException(
                        "Duplicate data file in Paimon snapshot: " + file.path());
            }
        }
    }

    /** Raw independent file admission; merged and deletion-vector reads are not scalar file values. */
    public static boolean isIndependentlyReadable(DataSplit split, int position) {
        var deletionFiles = split.deletionFiles();
        return split.rawConvertible() && (deletionFiles.isEmpty()
                || (deletionFiles.orElseThrow().size() == split.dataFiles().size()
                    && deletionFiles.orElseThrow().get(position) == null));
    }

    /** Every physical file in the complete selected split is an independent raw read. */
    public static boolean hasIndependentlyReadableFiles(DataSplit split) {
        return java.util.stream.IntStream.range(0, split.dataFiles().size())
                .allMatch(position -> isIndependentlyReadable(split, position));
    }

    /** Exact physical file facts shared by inventory and selected scalar reader admission. */
    public static SnapshotDataFile describeFile(DataSplit split, DataFileMeta file) {
        String path = dataFilePath(split, file);
        String format = file.fileFormat();
        if (format == null || format.isBlank()) {
            format = detectFormat(path);
        }
        return new SnapshotDataFile(path, file.rowCount(), file.fileSize(), format.toLowerCase(Locale.ROOT));
    }

    /** Returns the format-owned physical file path shared by exact inventory consumers. */
    public static String dataFilePath(DataSplit split, DataFileMeta file) {
        return file.externalPath().orElseGet(() -> {
            String bucketPath = split.bucketPath();
            if (bucketPath == null || bucketPath.isBlank()) {
                throw new IllegalStateException(
                        "Paimon split has no bucket path for " + file.fileName());
            }
            return bucketPath.endsWith("/")
                    ? bucketPath + file.fileName()
                    : bucketPath + "/" + file.fileName();
        });
    }

    private static String detectFormat(String path) {
        int dot = path.lastIndexOf('.');
        return dot >= 0 && dot + 1 < path.length()
                ? path.substring(dot + 1) : "unknown";
    }

    private void validateSnapshotExists(String snapshotId) {
        if (!(table instanceof FileStoreTable fst)) {
            throw new IllegalStateException("Snapshot validation requires a FileStoreTable");
        }
        long snapId = Long.parseLong(snapshotId);
        SnapshotManager snapshotManager = fst.snapshotManager();
        if (!snapshotManager.snapshotExists(snapId) && retainedTag(fst, snapId) == null) {
            throw new SnapshotExpiredException(snapshotId,
                    "Paimon snapshot " + snapshotId + " no longer exists");
        }
    }

    /** Opens an operation-local SDK view for one snapshot retained by its original ID or a tag. */
    public static FileStoreTable retainedSnapshotView(FileStoreTable table, String snapshotId) {
        long id = Long.parseLong(snapshotId);
        if (table.snapshotManager().snapshotExists(id)) {
            return table.copy(Map.of("scan.snapshot-id", snapshotId));
        }
        String tag = retainedTag(table, id);
        if (tag == null) {
            throw new SnapshotExpiredException(snapshotId,
                    "Paimon snapshot " + snapshotId + " no longer exists");
        }
        return table.copy(Map.of("scan.tag-name", tag));
    }

    private static String retainedTag(FileStoreTable table, long snapshotId) {
        return table.tagManager().tags().entrySet().stream()
                .filter(entry -> entry.getKey().id() == snapshotId)
                .flatMap(entry -> entry.getValue().stream())
                .sorted().findFirst().orElse(null);
    }
}
