package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValueFileStore;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.mergetree.compact.IntervalPartition;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.RowKind;
import org.pangrova.connector.api.metadata.IncrementalScanCapability;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.connector.paimon.scan.PaimonReadSchema;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * Paimon implementation of {@link IncrementalScanCapability}.
 *
 * <p>PK INPUT changelogs describe the caller's row kinds. A replacement
 * may also be an INSERT. Require complete changelogs and disjoint physical
 * key ranges, with no outstanding deletes, for every positive answer.</p>
 */
public final class PaimonIncrementalScanCapability implements IncrementalScanCapability {

    private final Catalog catalog;

    public PaimonIncrementalScanCapability(Catalog catalog) {
        this.catalog = catalog;
    }

    @Override
    public boolean supportsIncrementalAppendScan() {
        return true;
    }

    @Override
    public boolean supportsChangelogScan() {
        return true;
    }

    /**
     * {@inheritDoc}
     *
     * <p>Paimon snapshot IDs are sequential (1, 2, 3, ...), so the
     * numeric comparison {@code fromSnapshotId > toSnapshotId} is a
     * direct validity check. When {@code fromSnapshotId == toSnapshotId},
     * the method returns {@code true} only after verifying that the snapshot exists.</p>
     */
    @Override
    public boolean isAppendOnly(String tableName, long fromSnapshotId, long toSnapshotId) {
        if (fromSnapshotId <= 0 || toSnapshotId <= 0) {
            throw new IllegalArgumentException("Snapshot identifiers must be positive");
        }
        if (fromSnapshotId > toSnapshotId) {
            throw new IllegalArgumentException(
                    "fromSnapshotId (" + fromSnapshotId
                            + ") must not be greater than toSnapshotId ("
                            + toSnapshotId + ")");
        }
        var table = loadTable(tableName);
        var base = snapshot(table, fromSnapshotId);
        if (fromSnapshotId == toSnapshotId) return true;
        var target = snapshot(table, toSnapshotId);
        // Standalone SPI checks have no query registry. Share one deadline and metadata grant.
        var budget = new PaimonScanBudget(SplitPlanningBudget.standard(), () -> false,
                () -> () -> { }, PaimonScanBudget.MAX_METADATA_CANDIDATES);
        budget.checkSnapshotRange(fromSnapshotId, toSnapshotId);
        boolean keyed = !table.primaryKeys().isEmpty();
        if (base.schemaId() != table.schema().id()) return false;
        long expected = 0;
        for (long id = fromSnapshotId + 1; id <= toSnapshotId; id++) {
            budget.check(0);
            var next = id == toSnapshotId ? target : snapshot(table, id);
            if (next.commitKind() != Snapshot.CommitKind.APPEND || next.schemaId() != base.schemaId()) return false;
            if (keyed) {
                if (!completeInput(next)) return false;
                expected = Math.addExact(expected, next.changelogRecordCount());
                budget.checkMetadataCount(expected, "changelog rows");
                if (Math.addExact(base.totalRecordCount(), expected) != next.totalRecordCount()) return false;
            }
        }
        return !keyed || (disjointKeys(table, target, budget)
                && insertOnly(table, base, target, expected, budget));
    }

    private static Snapshot snapshot(FileStoreTable table, long id) {
        try {
            return PaimonReadSchema.readSnapshot(table, id);
        } catch (FileNotFoundException missing) {
            throw new IllegalArgumentException("Snapshot not found: " + id, missing);
        }
    }

    private static boolean completeInput(Snapshot snapshot) {
        Long rows = snapshot.changelogRecordCount();
        return rows != null && rows > 0 && snapshot.changelogManifestList() != null
                && rows.equals(snapshot.deltaRecordCount()) && snapshot.indexManifest() == null;
    }

    private static boolean disjointKeys(FileStoreTable table, Snapshot target, PaimonScanBudget budget) {
        var options = table.coreOptions();
        if (table.bucketMode() != BucketMode.HASH_FIXED
                || options.changelogProducer() != CoreOptions.ChangelogProducer.INPUT
                || options.mergeEngine() != CoreOptions.MergeEngine.DEDUPLICATE
                || options.deletionVectorsEnabled() || options.ignoreDelete()
                || !(table.store() instanceof KeyValueFileStore store)) return false;
        var comparator = store.newKeyComparator();
        var view = table.copy(Map.of("scan.snapshot-id", Long.toString(target.id())));
        var splits = budget.plan(view, null, target);
        budget.check(splits.size());
        long rows = 0;
        for (var split : splits) {
            budget.check(splits.size());
            if (!(split instanceof DataSplit data) || data.snapshotId() != target.id()) return false;
            var files = data.dataFiles();
            for (var file : files) {
                if (file.deleteRowCount().orElse(-1L) != 0 || file.rowCount() <= 0
                        || comparator.compare(file.minKey(), file.maxKey()) > 0) return false;
                rows = Math.addExact(rows, file.rowCount());
            }
            // The SDK packs disjoint sections into a single batch split. Intersecting
            // ranges always belong to one section, even with multiple files per split.
            if (new IntervalPartition(files, comparator).partition().size() != files.size()) return false;
        }
        return rows == target.totalRecordCount();
    }

    private static boolean insertOnly(FileStoreTable table, Snapshot base, Snapshot target, long expected,
            PaimonScanBudget budget) {
        var view = table.copy(Map.of("incremental-between-scan-mode", "CHANGELOG",
                "incremental-between", base.id() + "," + target.id()));
        List<Split> splits = budget.plan(view, null, target);
        budget.check(splits.size());
        long bytes = 0;
        long rows = 0;
        for (var split : splits) {
            if (!(split instanceof DataSplit data) || data.snapshotId() != target.id()) return false;
            for (var file : data.dataFiles()) {
                if (file.fileSize() <= 0 || file.rowCount() <= 0) return false;
                bytes = Math.addExact(bytes, file.fileSize());
                rows = Math.addExact(rows, file.rowCount());
                if (bytes > SplitPlanningBudget.DEFAULT_MAX_ENCODED_METADATA_BYTES || rows > expected) return false;
            }
        }
        if (rows != expected) return false;
        TableRead read = view.newReadBuilder().newRead();
        try {
            for (var split : splits) {
                budget.check(splits.size());
                if (countAndCheckRows(read, split, budget) != split.rowCount()) return false;
            }
            return true;
        } catch (IOException failure) {
            throw new IllegalStateException("Failed to read changelog for table: " + table.name(), failure);
        }
    }

    /**
     * Reads rows from a split and checks their RowKind.
     *
     * @return the number of rows read, or -1 if a non-INSERT row is found
     */
    private static long countAndCheckRows(TableRead tableRead, Split split, PaimonScanBudget budget)
            throws IOException {
        long count = 0;
        long expected = split.rowCount();
        try (RecordReader<InternalRow> reader = tableRead.createReader(split)) {
            RecordReader.RecordIterator<InternalRow> batch;
            while ((batch = reader.readBatch()) != null) {
                long batchResult = countInsertOnlyBatch(batch, budget);
                if (batchResult < 0) {
                    return -1;
                }
                count = Math.addExact(count, batchResult);
                if (count > expected) return -1;
            }
        }
        return count;
    }

    /**
     * Counts rows in a single batch, returning -1 if any non-INSERT row is found.
     */
    private static long countInsertOnlyBatch(
            RecordReader.RecordIterator<InternalRow> batch, PaimonScanBudget budget) throws IOException {
        long count = 0;
        try {
            InternalRow row;
            while ((row = batch.next()) != null) {
                budget.check(0);
                if (row.getRowKind() != RowKind.INSERT) {
                    return -1;
                }
                count++;
            }
        } finally {
            batch.releaseBatch();
        }
        return count;
    }

    private FileStoreTable loadTable(String tableName) {
        Identifier parsed = parseIdentifier(tableName);
        Identifier id = PaimonTableIdentity.physicalIdentifier(
                catalog, parsed.getDatabaseName(), parsed.getTableName());
        try {
            Table table = PaimonTableIdentity.loadFresh(catalog, id);
            if (!(table instanceof FileStoreTable store)) {
                throw new IllegalArgumentException(
                        "Table is not a FileStoreTable: " + tableName);
            }
            return store;
        } catch (Catalog.TableNotExistException e) {
            throw new IllegalArgumentException("Table not found: " + tableName, e);
        }
    }

    /**
     * Parses a fully qualified table name into a Paimon {@link Identifier}.
     *
     * <p>Supports two formats:</p>
     * <ul>
     *   <li>{@code schema.table} — two-part name</li>
     *   <li>{@code catalog.schema.table} — three-part name
     *       (catalog prefix is stripped)</li>
     * </ul>
     */
    static Identifier parseIdentifier(String tableName) {
        String[] parts = tableName.split("\\.");
        return switch (parts.length) {
            case 2 -> new Identifier(parts[0], parts[1], null, null);
            case 3 -> new Identifier(parts[1], parts[2], null, null);
            default -> throw new IllegalArgumentException(
                    "Invalid table name format: '" + tableName
                            + "'. Expected 'schema.table' or 'catalog.schema.table'");
        };
    }
}
