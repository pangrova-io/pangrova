package org.pangrova.connector.iceberg.index;

import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.connector.api.index.SnapshotFileDelta;
import org.pangrova.connector.api.enums.SnapshotRelation;
import org.pangrova.connector.iceberg.manifest.IcebergManifestCompatibility;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.CloseableIterable;

import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * Iceberg implementation of {@link SnapshotAwareMetadata}.
 *
 * <p>Computes file-level diffs between two Iceberg snapshots by scanning
 * data manifests at each snapshot, reusing common immutable manifest reads, and
 * computing set differences. When the
 * starting snapshot has been expired, throws {@link SnapshotExpiredException}.</p>
 */
public final class IcebergSnapshotAwareMetadata implements SnapshotAwareMetadata {

    private final Catalog catalog;
    private final String schemaName;
    private final String tableName;
    private final Runnable requireOrdinary;

    public IcebergSnapshotAwareMetadata(Catalog catalog, String schemaName, String tableName) {
        this(catalog, schemaName, tableName, () -> {});
    }

    /**
     * Creates snapshot metadata scoped to a table and its current ordinary-read admission.
     *
     * @param catalog Iceberg catalog
     * @param schemaName table namespace
     * @param tableName table name
     * @param requireOrdinary current table admission check
     */
    public IcebergSnapshotAwareMetadata(Catalog catalog, String schemaName, String tableName,
            Runnable requireOrdinary) {
        this.catalog = catalog;
        this.schemaName = schemaName;
        this.tableName = tableName;
        this.requireOrdinary = java.util.Objects.requireNonNull(requireOrdinary);
    }

    @Override
    public Optional<String> currentSnapshotId() {
        Snapshot snapshot = loadTable().currentSnapshot();
        return snapshot == null
                ? Optional.empty()
                : Optional.of(Long.toString(snapshot.snapshotId()));
    }

    @Override
    public Optional<CurrentSnapshotFiles> currentSnapshotFiles() {
        Table table = loadTable();
        Snapshot snapshot = table.currentSnapshot();
        if (snapshot == null) return Optional.empty();
        String snapshotId = Long.toString(snapshot.snapshotId());
        return Optional.of(new CurrentSnapshotFiles(snapshotId, filesAtSnapshot(table, snapshotId)));
    }

    @Override
    public List<SnapshotDataFile> listFilesAtSnapshot(String snapshotId) {
        return filesAtSnapshot(loadTable(), snapshotId);
    }

    /** Complete immutable inventory of a validated table snapshot. */
    public static List<SnapshotDataFile> filesAtSnapshot(Table table, String snapshotId) {
        return sortedFiles(collectDataFiles(table, snapshotId));
    }

    /** Proves every requested file fact in the selected manifest without retaining unrelated paths. */
    public static Map<String, SnapshotDataFile> selectedFiles(
            Table table, String snapshotId, List<SnapshotDataFile> requested) {
        var expected = requested.stream().collect(Collectors.toUnmodifiableMap(SnapshotDataFile::path, file -> file));
        var observed = collectDataFiles(table, snapshotId, expected.keySet());
        if (!observed.equals(expected)) {
            throw new IllegalArgumentException("Requested Iceberg scalar files differ from selected manifest facts");
        }
        return observed;
    }

    private static List<SnapshotDataFile> sortedFiles(Map<String, SnapshotDataFile> files) {
        return files.values().stream().sorted(Comparator.comparing(SnapshotDataFile::path)).toList();
    }

    @Override
    public boolean snapshotAppliesDeletes(String snapshotId) {
        Table table = loadTable();
        validateSnapshotExists(table, snapshotId);
        Snapshot snapshot = table.snapshot(Long.parseLong(snapshotId));
        return !snapshot.deleteManifests(table.io()).isEmpty();
    }

    @Override
    public SnapshotRelation relation(String leftSnapshotId, String rightSnapshotId) {
        return relation(loadTable(), leftSnapshotId, rightSnapshotId);
    }

    /** Compare two snapshots within an already authenticated immutable table view. */
    public static SnapshotRelation relation(Table table, String leftSnapshotId, String rightSnapshotId) {
        validateSnapshotExists(table, leftSnapshotId);
        validateSnapshotExists(table, rightSnapshotId);
        if (leftSnapshotId.equals(rightSnapshotId)) {
            return SnapshotRelation.SAME;
        }
        long left = Long.parseLong(leftSnapshotId);
        long right = Long.parseLong(rightSnapshotId);
        if (isAncestor(table, left, right)) {
            return SnapshotRelation.LEFT_ANCESTOR;
        }
        if (isAncestor(table, right, left)) {
            return SnapshotRelation.RIGHT_ANCESTOR;
        }
        return SnapshotRelation.DIVERGED;
    }

    @Override
    public SnapshotAdvance observeAdvance(String fromSnapshotId, String toSnapshotId) {
        Table table = loadTable();
        SnapshotRelation lineage = relation(table, fromSnapshotId, toSnapshotId);
        if (lineage != SnapshotRelation.LEFT_ANCESTOR) return SnapshotAdvance.noAdvance(lineage);
        var inventory = inventoryPair(table, fromSnapshotId, toSnapshotId);
        return new SnapshotAdvance(lineage, sortedFiles(inventory.target()),
                SnapshotFileDelta.between(inventory.base(), inventory.target()));
    }

    @Override
    public SnapshotFileDelta diffFiles(String fromSnapshotId, String toSnapshotId) {
        Table table = loadTable();
        var inventory = inventoryPair(table, fromSnapshotId, toSnapshotId);
        return SnapshotFileDelta.between(inventory.base(), inventory.target());
    }

    private static Map<String, SnapshotDataFile> collectDataFiles(Table table, String snapshotId) {
        return collectDataFiles(table, snapshotId, null);
    }

    private static Map<String, SnapshotDataFile> collectDataFiles(
            Table table, String snapshotId, Set<String> requestedPaths) {
        if (snapshotId == null) {
            return Map.of();
        }
        validateSnapshotExists(table, snapshotId);
        long snapId = Long.parseLong(snapshotId);
        Snapshot snapshot = table.snapshot(snapId);
        Map<String, SnapshotDataFile> files = new LinkedHashMap<>();
        var specs = table.specs();
        for (ManifestFile manifest : snapshot.dataManifests(table.io())) {
            readManifest(table, specs, manifest, snapshotId, requestedPaths,
                    file -> addFile(files, file, snapshotId));
        }
        return Map.copyOf(files);
    }

    private record InventoryPair(Map<String, SnapshotDataFile> base, Map<String, SnapshotDataFile> target) {}

    /**
     * Keep both complete inventories (required by the diff contract) while decoding an
     * unchanged official manifest only once. Non-equivalent declarations stay independent.
     */
    private static InventoryPair inventoryPair(Table table, String baseId, String targetId) {
        if (baseId == null || targetId == null) {
            return new InventoryPair(collectDataFiles(table, baseId), collectDataFiles(table, targetId));
        }
        validateSnapshotExists(table, baseId);
        validateSnapshotExists(table, targetId);
        var baseManifests = table.snapshot(Long.parseLong(baseId)).dataManifests(table.io());
        var targetManifests = table.snapshot(Long.parseLong(targetId)).dataManifests(table.io());
        var remaining = new LinkedHashMap<String, ManifestFile>();
        for (var manifest : targetManifests) {
            if (remaining.putIfAbsent(manifest.path(), manifest) != null) {
                // Preserve the existing complete-inventory validation instead of collapsing
                // repeated declarations into one path.
                return new InventoryPair(collectDataFiles(table, baseId), collectDataFiles(table, targetId));
            }
        }
        var specs = table.specs();
        var base = new LinkedHashMap<String, SnapshotDataFile>();
        var target = new LinkedHashMap<String, SnapshotDataFile>();
        for (var manifest : baseManifests) {
            var other = remaining.get(manifest.path());
            if (other != null && sameReadMetadata(manifest, other)) {
                IcebergManifestCompatibility.requireManifest(specs, other);
                readManifest(table, specs, manifest, baseId, null, file -> {
                    addFile(base, file, baseId);
                    addFile(target, file, targetId);
                });
                remaining.remove(manifest.path());
            } else {
                readManifest(table, specs, manifest, baseId, null, file -> addFile(base, file, baseId));
            }
        }
        for (var manifest : remaining.values()) {
            readManifest(table, specs, manifest, targetId, null, file -> addFile(target, file, targetId));
        }
        return new InventoryPair(Map.copyOf(base), Map.copyOf(target));
    }

    /** Only reuse an immutable SDK declaration with the same manifest-reader metadata. */
    private static boolean sameReadMetadata(ManifestFile left, ManifestFile right) {
        return left.path().equals(right.path())
                && left.length() == right.length()
                && left.partitionSpecId() == right.partitionSpecId()
                && left.content() == right.content()
                && left.sequenceNumber() == right.sequenceNumber()
                && left.minSequenceNumber() == right.minSequenceNumber()
                && Objects.equals(left.snapshotId(), right.snapshotId())
                && Objects.equals(left.firstRowId(), right.firstRowId())
                && Objects.equals(left.keyMetadata(), right.keyMetadata())
                && left.formatVersion() == right.formatVersion()
                // New per-manifest deletion overlays can change which entries are visible.
                && left.manifestDeletionVector() == null && right.manifestDeletionVector() == null;
    }

    private static void readManifest(Table table, Map<Integer, org.apache.iceberg.PartitionSpec> specs,
            ManifestFile manifest, String snapshotId, Set<String> requestedPaths, Consumer<SnapshotDataFile> consumer) {
        IcebergManifestCompatibility.requireManifest(specs, manifest);
        try (CloseableIterable<DataFile> reader = ManifestFiles.read(manifest, table.io(), specs)) {
            for (DataFile dataFile : reader) {
                String path = dataFile.path().toString();
                if (requestedPaths != null && !requestedPaths.contains(path)) continue;
                consumer.accept(new SnapshotDataFile(path, dataFile.recordCount(), dataFile.fileSizeInBytes(),
                        dataFile.format().name().toLowerCase(java.util.Locale.ROOT)));
            }
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to read complete snapshot " + snapshotId + " manifest " + manifest.path(), e);
        }
    }

    private static void addFile(Map<String, SnapshotDataFile> files, SnapshotDataFile file, String snapshotId) {
        if (files.put(file.path(), file) != null) {
            throw new IllegalStateException(
                    "Duplicate data file in snapshot " + snapshotId + ": " + file.path());
        }
    }

    private static void validateSnapshotExists(Table table, String snapshotId) {
        if (snapshotId == null) {
            return;
        }
        long id = Long.parseLong(snapshotId);
        if (table.snapshot(id) == null) {
            throw new SnapshotExpiredException(snapshotId,
                    "Snapshot " + snapshotId + " no longer exists in table "
                            + table.name());
        }
    }

    private static boolean isAncestor(Table table, long ancestorId, long descendantId) {
        Snapshot current = table.snapshot(descendantId);
        while (current != null && current.parentId() != null) {
            if (current.parentId() == ancestorId) {
                return true;
            }
            current = table.snapshot(current.parentId());
        }
        return false;
    }

    private Table loadTable() {
        requireOrdinary.run();
        return catalog.loadTable(TableIdentifier.of(schemaName, tableName));
    }
}
