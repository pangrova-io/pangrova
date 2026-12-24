package org.pangrova.connector.paimon;

import org.junit.jupiter.api.Test;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import java.math.BigDecimal;
import org.pangrova.connector.api.enums.SnapshotRelation;
import org.pangrova.connector.api.enums.ColumnComparisonOperator;
import org.pangrova.connector.api.index.statistics.FileColumnStatistics;
import org.pangrova.connector.api.index.ColumnValueReader;
import org.pangrova.connector.api.index.SnapshotDataFile;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.LongStream;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises the registered index accessors against real Paimon files. */
class PaimonIndexAccessorTest extends PaimonDeleteFixture {
    private static final org.pangrova.connector.api.session.ConnectorSession INDEX_SESSION =
            indexSession("index_catalog", DATABASE);

    static org.pangrova.connector.api.session.ConnectorSession indexSession(String catalog, String schema) {
        return new org.pangrova.connector.api.session.ConnectorSession() {
            @Override public String getUser() { return "index-test"; }
            @Override public java.util.Optional<String> getCatalog() { return java.util.Optional.of(catalog); }
            @Override public java.util.Optional<String> getSchema() { return java.util.Optional.of(schema); }
            @Override public java.util.Map<String, String> getProperties() {
                return java.util.Map.of("tenant_id", "test-tenant");
            }
            @Override public java.util.Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority>
                    getQueryAuthority() { return java.util.Optional.empty(); }
        };
    }

    @Test
    void scopedIndexRequiresOriginalCatalogAndSchema() throws Exception {
        createTable(false, true);
        writeRows(new StoredRow(1, "east", "first", "one"));
        var metadata = new PaimonMetadata(catalog, "index_catalog", new PaimonSplitRegistry());
        var caller = INDEX_SESSION;
        var support = metadata.getScopedIndexSupport(caller).orElseThrow();
        var selected = metadata.bindRead(caller, metadata.getPhysicalTableHandle(caller,
                new SchemaTableName(DATABASE, TABLE_NAME)));
        assertThat(support.selectedScalarFiles(selected)).hasValueSatisfying(files -> assertThat(files).hasSize(1));
        assertThatThrownBy(() -> metadata.getScopedIndexSupport(null)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> metadata.getScopedIndexSupport(indexSession("another", DATABASE)))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> support.getSnapshotAwareMetadata("another", TABLE_NAME))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> support.listDataFiles("another", DATABASE, TABLE_NAME))
                .isInstanceOf(SecurityException.class);
        var otherSchema = metadata.getScopedIndexSupport(indexSession("index_catalog", "another")).orElseThrow();
        assertThatThrownBy(() -> otherSchema.selectedScalarFiles(selected)).isInstanceOf(SecurityException.class);
        var pins = support.getSnapshotPinProvider().orElseThrow();
        assertThatThrownBy(() -> pins.getPinnedSnapshots("another", DATABASE, TABLE_NAME))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> pins.getPinnedSnapshots("index_catalog", "another", TABLE_NAME))
                .isInstanceOf(SecurityException.class);
    }

    @Test
    void registeredFileSystemAccessorReadsWritesAndDeletesIndexFiles() throws Exception {
        createTable(false, true);
        var metadata = new PaimonMetadata(catalog, "index_catalog", new org.pangrova.connector.paimon.PaimonSplitRegistry());
        var support = metadata.getScopedIndexSupport(INDEX_SESSION).orElseThrow();
        var accessor = support.getFileSystemAccessor().orElseThrow();
        String path = warehouse.resolve("accessor-index.bin").toUri().toString();
        byte[] bytes = "durable-index".getBytes(StandardCharsets.UTF_8);
        try (var output = accessor.openOutputStream(path)) {
            output.write(bytes);
        }
        assertThat(accessor.exists(path)).isTrue();
        assertThat(accessor.fileSize(path)).isEqualTo(bytes.length);
        try (var input = accessor.openInputStream(path)) {
            assertThat(input.readAllBytes()).containsExactly(bytes);
        }
        accessor.deleteFile(path);
        assertThat(accessor.exists(path)).isFalse();
        accessor.close();
        assertThat(catalog.listTables(DATABASE)).contains(TABLE_NAME);
    }

    @Test
    void registeredColumnReaderReadsEachPhysicalFileOnceAcrossPartitions() throws Exception {
        createTable(true, true);
        writeRows(new StoredRow(1, "east", "first", "one"),
                new StoredRow(2, "west", "first", "two"));
        var metadata = new PaimonMetadata(catalog, "index_catalog", new PaimonSplitRegistry());
        var support = metadata.getScopedIndexSupport(INDEX_SESSION).orElseThrow();
        var snapshot = support.getSnapshotAwareMetadata(DATABASE, TABLE_NAME).orElseThrow();
        String first = snapshot.currentSnapshotId().orElseThrow();
        writeRows(new StoredRow(3, "east", "second", "three"));
        String last = snapshot.currentSnapshotId().orElseThrow();

        var advance = snapshot.observeAdvance(first, last);
        assertThat(advance.relation()).isEqualTo(SnapshotRelation.LEFT_ANCESTOR);
        assertThat(advance.delta().added()).hasSize(1).allSatisfy(file -> assertThat(file.rowCount()).isOne());
        assertThat(advance.delta().removed()).isEmpty();
        List<SnapshotDataFile> files = advance.targetFiles();
        assertThat(files).hasSize(3).isEqualTo(snapshot.listFilesAtSnapshot(last));
        assertThat(snapshot.observeAdvance(last, first).targetFiles()).isEmpty();
        var source = metadata.bindRead(SESSION, metadata.getPhysicalTableHandle(SESSION,
                new SchemaTableName(DATABASE, TABLE_NAME)));
        assertThat(support.selectedScalarFiles(source)).hasValue(files);
        List<Long> ids = new ArrayList<>();
        try (var reader = support.getColumnValueReader(source, files).orElseThrow()) {
            for (SnapshotDataFile file : files) {
                try (var rows = reader.readColumns(file.path(), List.of("id", "payload"))) {
                    List<List<Comparable<?>>> values = new ArrayList<>();
                    rows.forEachRemaining(values::add);
                    assertThat(values).hasSize((int) file.rowCount());
                    for (List<Comparable<?>> row : values) {
                        ids.add((Long) row.get(0));
                        assertThat(row.get(1)).isIn("one", "two", "three");
                    }
                }
            }
        }
        assertThat(ids).containsExactlyInAnyOrder(1L, 2L, 3L);
    }

    @Test
    void fileStatisticsUseTheTableSnapshotRatherThanFileCreationTime() throws Exception {
        createTable(false, true);
        writeRows(new StoredRow(1, "east", "first", "one"));
        long snapshot = snapshotId();
        var metadata = new PaimonMetadata(catalog, "index_catalog",
                new org.pangrova.connector.paimon.PaimonSplitRegistry());
        var support = metadata.getScopedIndexSupport(INDEX_SESSION).orElseThrow();
        String file = support.getSnapshotAwareMetadata(DATABASE, TABLE_NAME).orElseThrow()
                .listFilesAtSnapshot(Long.toString(snapshot)).get(0).path();

        var statistics = support.getFileStatistics("index_catalog", DATABASE, TABLE_NAME,
                Long.toString(snapshot), List.of(file));
        assertThatThrownBy(() -> support.getFileStatistics("another", DATABASE, TABLE_NAME,
                Long.toString(snapshot), List.of(file))).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> support.getFileStatistics("index_catalog", "another", TABLE_NAME,
                Long.toString(snapshot), List.of(file))).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> support.getFileStatistics("index_catalog", DATABASE, TABLE_NAME,
                null, List.of(file))).isInstanceOf(NullPointerException.class);

        assertThat(statistics).hasSize(1);
        assertThat(statistics.get(0).snapshotId()).isEqualTo(Long.toString(snapshot));
        assertThat(statistics.get(0).snapshotId()).isNotEqualTo(
                Long.toString(((org.apache.paimon.table.FileStoreTable) freshTable())
                        .newReadBuilder().newScan().plan().splits().stream()
                        .filter(split -> split instanceof org.apache.paimon.table.source.DataSplit)
                        .map(split -> (org.apache.paimon.table.source.DataSplit) split)
                        .flatMap(split -> split.dataFiles().stream())
                        .findFirst().orElseThrow().creationTimeEpochMillis()));
    }

    @Test
    void delayedFileStatisticsSelectTheCommitSnapshotAndHistoricalColumnNames() throws Exception {
        createTable(false, true, Map.of("file.format", "parquet", "metadata.stats-mode", "full"));
        writeRows(new StoredRow(11L, "north", "2026-12-04", "first"));
        var metadata = new PaimonMetadata(catalog, "index_catalog", new PaimonSplitRegistry());
        var support = metadata.getScopedIndexSupport(INDEX_SESSION).orElseThrow();
        var snapshots = support.getSnapshotAwareMetadata(DATABASE, TABLE_NAME).orElseThrow();
        String first = Long.toString(snapshotId());
        var firstFile = snapshots.listFilesAtSnapshot(first).get(0).path();

        catalog.alterTable(IDENTIFIER, List.of(SchemaChange.renameColumn("payload", "renamed")), false);
        catalog.invalidateTable(IDENTIFIER);
        writeRows(new StoredRow(13L, "south", "2026-12-05", "second"));
        String second = Long.toString(snapshotId());
        assertThat(second).isNotEqualTo(first);
        var secondFile = snapshots.diffFiles(first, second).added().get(0).path();

        var observedFirst = support.getFileStatistics("index_catalog", DATABASE, TABLE_NAME,
                first, List.of(firstFile, secondFile));
        assertThat(observedFirst).singleElement().satisfies(file -> {
            assertThat(file.snapshotId()).isEqualTo(first);
            assertThat(file.dataFilePath()).isEqualTo(firstFile);
            assertThat(file.rowCount()).isOne();
            var payload = statistic(file.columnStatistics(), "payload");
            assertThat(payload.minValue()).isEqualTo("first");
            assertThat(payload.maxValue()).isEqualTo("first");
            assertThat(payload.nullCount()).isZero();
        });
        var observedSecond = support.getFileStatistics("index_catalog", DATABASE, TABLE_NAME,
                second, List.of(secondFile));
        assertThat(observedSecond).singleElement().satisfies(file -> {
            assertThat(file.snapshotId()).isEqualTo(second);
            assertThat(file.dataFilePath()).isEqualTo(secondFile);
            assertThat(statistic(file.columnStatistics(), "renamed").minValue()).isEqualTo("second");
        });
        assertThat(support.getFileStatistics("index_catalog", DATABASE, TABLE_NAME,
                Long.toString(Long.MAX_VALUE), List.of(firstFile))).isEmpty();
    }

    @Test
    void expiredNumberedSnapshotUsesOnlyItsRetainedTag() throws Exception {
        createTable(false, true, Map.of("file.format", "parquet", "metadata.stats-mode", "full"));
        writeRows(new StoredRow(11L, "north", "2026-12-04", "first"));
        var metadata = new PaimonMetadata(catalog, "index_catalog", new PaimonSplitRegistry());
        var support = metadata.getScopedIndexSupport(INDEX_SESSION).orElseThrow();
        var snapshots = support.getSnapshotAwareMetadata(DATABASE, TABLE_NAME).orElseThrow();
        long oldSnapshot = snapshotId();
        String exact = Long.toString(oldSnapshot);
        var file = snapshots.listFilesAtSnapshot(exact).get(0).path();
        var owner = new org.pangrova.connector.api.index.SnapshotPinOwner("index", 0, "attempt");
        var pins = support.getSnapshotPinProvider().orElseThrow();
        pins.pinSnapshot("index_catalog", DATABASE, TABLE_NAME, exact, owner);
        writeRows(new StoredRow(13L, "south", "2026-12-05", "second"));
        String current = Long.toString(snapshotId());
        assertThat(current).isNotEqualTo(exact);

        new PaimonProcedureExecutor(catalog, warehouse.resolve("expiration-spill").toString())
                .execute("expire_snapshots", Map.of("arg0", DATABASE + "." + TABLE_NAME, "retain_max", "1"));
        assertThat(((FileStoreTable) freshTable()).snapshotManager().snapshotExists(oldSnapshot)).isFalse();
        assertThat(support.getFileStatistics("index_catalog", DATABASE, TABLE_NAME, exact, List.of(file)))
                .singleElement().satisfies(stats -> {
                    assertThat(stats.snapshotId()).isEqualTo(exact);
                    assertThat(stats.dataFilePath()).isEqualTo(file);
                    assertThat(statistic(stats.columnStatistics(), "payload").minValue()).isEqualTo("first");
                });
        pins.unpinSnapshot("index_catalog", DATABASE, TABLE_NAME, exact, owner);
        assertThat(support.getFileStatistics("index_catalog", DATABASE, TABLE_NAME, exact, List.of(file))).isEmpty();
        assertThat(support.getFileStatistics("index_catalog", DATABASE, TABLE_NAME, current, List.of(file)))
                .singleElement().satisfies(stats -> assertThat(stats.snapshotId()).isEqualTo(current));
    }

    @Test
    void reportsRealDenseSdkStatisticsByColumnAndPreservesUnknownCounts() throws Exception {
        createTable(false, true, Map.of("file.format", "parquet", "metadata.stats-mode", "full",
                "metadata.stats-dense-store", "true", "fields.region.stats-mode", "none",
                "fields.day.stats-mode", "counts"));
        var first = new StoredRow(11L, "north", "2026-12-04", "alpha");
        var second = new StoredRow(12L, "south", null, null);
        writeRows(first, second);

        var file = onlySdkFile();
        assertThat(file.valueStatsCols()).containsExactly("id", "day", "payload");
        assertThat(file.valueStats().minValues().getFieldCount()).isEqualTo(3);
        var stats = currentColumnStatistics();
        assertThat(stats).extracting(FileColumnStatistics::columnName)
                .containsExactly("id", "day", "payload");
        var id = statistic(stats, "id");
        assertThat(id.minValue()).isEqualTo(11L);
        assertThat(id.maxValue()).isEqualTo(12L);
        assertThat(id.nullCount()).isZero();
        assertThat(id.allRowsSatisfy(ColumnComparisonOperator.GREATER_THAN, 10L)).isTrue();
        var day = statistic(stats, "day");
        assertThat(day.minValue()).isNull();
        assertThat(day.maxValue()).isNull();
        assertThat(day.nullCount()).isEqualTo(1L);
        var payload = statistic(stats, "payload");
        assertThat(payload.minValue()).isEqualTo("alpha");
        assertThat(payload.maxValue()).isEqualTo("alpha");
        assertThat(payload.nullCount()).isEqualTo(1L);
        assertThat(payload.allRowsSatisfy(ColumnComparisonOperator.EQUAL, "alpha")).isFalse();
        assertThat(stats).allMatch(column -> column.approximateNdv() == -1 && column.totalSizeBytes() == -1);
        assertThat(readRows()).containsExactlyInAnyOrder(first, second);
    }

    @Test
    void leavesDisabledNonDenseSdkStatisticsUnknown() throws Exception {
        createTable(false, true, Map.of("file.format", "parquet", "metadata.stats-mode", "full",
                "metadata.stats-dense-store", "false", "fields.region.stats-mode", "none"));
        var written = new StoredRow(31L, "unmeasured", "day", "actual");
        writeRows(written);

        var file = onlySdkFile();
        assertThat(file.valueStatsCols()).isNull();
        assertThat(file.valueStats().nullCounts().isNullAt(1)).isTrue();
        assertThat(file.valueStats().minValues().isNullAt(1)).isTrue();
        assertThat(file.valueStats().maxValues().isNullAt(1)).isTrue();
        var stats = currentColumnStatistics();
        assertThat(stats).extracting(FileColumnStatistics::columnName).containsExactly("id", "day", "payload");
        assertThat(statistic(stats, "id").nullCount()).isZero();
        assertThat(statistic(stats, "payload").minValue()).isEqualTo("actual");
        assertThat(readRows()).containsExactly(written);
    }

    @Test
    void projectsHistoricalDenseStatisticsThroughOfficialFieldIdEvolution() throws Exception {
        createTable(false, true, Map.of("file.format", "parquet", "metadata.stats-mode", "full",
                "metadata.stats-dense-store", "true", "fields.region.stats-mode", "none"));
        writeRows(new StoredRow(21L, "north", "day", "preserved"));
        var old = onlySdkFile();
        assertThat(old.valueStatsCols()).contains("payload").doesNotContain("region");
        catalog.alterTable(IDENTIFIER, List.of(SchemaChange.renameColumn("payload", "description"),
                SchemaChange.addColumn("payload", DataTypes.STRING())), false);
        catalog.invalidateTable(IDENTIFIER);

        var table = (FileStoreTable) freshTable();
        assertThat(table.schema().id()).isGreaterThan(old.schemaId());
        assertThat(onlySdkFile().schemaId()).isEqualTo(old.schemaId());
        var stats = currentColumnStatistics();
        var historical = statistic(stats, "description");
        assertThat(historical.minValue()).isEqualTo("preserved");
        assertThat(historical.maxValue()).isEqualTo("preserved");
        assertThat(historical.nullCount()).isZero();
        assertThat(stats).extracting(FileColumnStatistics::columnName).doesNotContain("payload");
        var reader = table.newReadBuilder().withProjection(new int[]{3, 4});
        try (var rows = reader.newRead().createReader(reader.newScan().plan()).toCloseableIterator()) {
            assertThat(rows.hasNext()).isTrue();
            var row = rows.next();
            assertThat(row.getString(0).toString()).isEqualTo("preserved");
            assertThat(row.isNullAt(1)).isTrue();
            assertThat(rows.hasNext()).isFalse();
        }
    }

    private DataFileMeta onlySdkFile() throws Exception {
        var files = ((FileStoreTable) freshTable()).newReadBuilder().newScan().plan().splits().stream()
                .filter(split -> split instanceof DataSplit).map(DataSplit.class::cast)
                .flatMap(split -> split.dataFiles().stream()).toList();
        assertThat(files).hasSize(1);
        return files.get(0);
    }

    private List<FileColumnStatistics> currentColumnStatistics() throws Exception {
        var metadata = new PaimonMetadata(catalog, "index_catalog", new PaimonSplitRegistry());
        var support = metadata.getScopedIndexSupport(INDEX_SESSION).orElseThrow();
        var source = metadata.bindRead(INDEX_SESSION, metadata.getPhysicalTableHandle(INDEX_SESSION,
                new SchemaTableName(DATABASE, TABLE_NAME)));
        var files = support.selectedScalarFiles(source).orElseThrow();
        assertThat(files).hasSize(1);
        var statistics = support.getSelectedFileStatistics(source, List.of(files.get(0).path()));
        assertThat(statistics).hasSize(1);
        return statistics.get(0).columnStatistics();
    }

    private static FileColumnStatistics statistic(List<FileColumnStatistics> fields, String name) {
        return fields.stream().filter(field -> field.columnName().equals(name)).findFirst().orElseThrow();
    }

    @Test
    void missingFileFailsInsteadOfReadingOtherRows() throws Exception {
        createTable(false, true);
        writeRows(new StoredRow(1, "east", "first", "one"));
        var metadata = new PaimonMetadata(catalog, "index_catalog", new org.pangrova.connector.paimon.PaimonSplitRegistry());
        var source = metadata.bindRead(SESSION, metadata.getPhysicalTableHandle(SESSION,
                new SchemaTableName(DATABASE, TABLE_NAME)));
        var support = metadata.getScopedIndexSupport(INDEX_SESSION).orElseThrow();
        var files = support.selectedScalarFiles(source).orElseThrow();
        assertThat(files).hasSize(1);
        var real = files.get(0);
        var missing = new SnapshotDataFile(real.path() + ".missing", real.rowCount(), real.sizeBytes(), real.format());
        assertThatThrownBy(() -> support.getColumnValueReader(source, List.of(missing)))
                .isInstanceOf(IllegalArgumentException.class);
        try (var reader = support.getColumnValueReader(source, files).orElseThrow()) {
            assertThatThrownBy(() -> reader.readColumns(missing.path(), List.of("id")))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("Data file is absent from the selected Paimon snapshot")
                    .hasMessageContaining(missing.path());
        }
    }

    @Test
    void selectedReaderRetainsHistoricalPhysicalFilesAcrossCompaction() throws Exception {
        createTable(rowSchema().option("bucket", "1").option("bucket-key", "id")
                .option(org.apache.paimon.CoreOptions.WRITE_ONLY.key(), "false")
                .option(org.apache.paimon.CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "16")
                .option(org.apache.paimon.CoreOptions.COMPACTION_FORCE_REWRITE_ALL_FILES.key(), "true").build());
        writeRows(new StoredRow(1, "east", "first", "one"));
        writeRows(new StoredRow(2, "west", "first", "two"));
        writeRows(new StoredRow(3, "east", "second", "three"));
        var metadata = new PaimonMetadata(catalog, "index_catalog", new PaimonSplitRegistry());
        var support = metadata.getScopedIndexSupport(INDEX_SESSION).orElseThrow();
        var snapshotMetadata = support.getSnapshotAwareMetadata(DATABASE, TABLE_NAME).orElseThrow();
        String historicalSnapshot = snapshotMetadata.currentSnapshotId().orElseThrow();
        var historicalFiles = snapshotMetadata.listFilesAtSnapshot(historicalSnapshot);
        assertThat(historicalFiles).hasSizeGreaterThanOrEqualTo(2);
        var name = new SchemaTableName(DATABASE, TABLE_NAME);
        var captured = metadata.bindRead(SESSION, metadata.getPhysicalTableHandle(SESSION, name));

        new PaimonProcedureExecutor(catalog, warehouse.resolve("compaction-spill").toString())
                .execute("compact", Map.of("arg0", DATABASE + "." + TABLE_NAME));
        String currentSnapshot = snapshotMetadata.currentSnapshotId().orElseThrow();
        assertThat(currentSnapshot).isNotEqualTo(historicalSnapshot);
        var latestFiles = snapshotMetadata.listFilesAtSnapshot(currentSnapshot);
        var latestPaths = latestFiles.stream().map(SnapshotDataFile::path)
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
        var removed = historicalFiles.stream().map(SnapshotDataFile::path)
                .filter(path -> !latestPaths.contains(path)).toList();
        assertThat(removed).isNotEmpty();

        var handle = metadata.getPhysicalTableHandle(SESSION, name);
        var historical = metadata.bindRead(SESSION, handle.withTimeTravelSnapshot(historicalSnapshot));
        var latest = metadata.bindRead(SESSION, handle);
        assertThat(support.selectedScalarFiles(historical)).hasValue(historicalFiles);
        assertThat(support.selectedScalarFiles(latest)).hasValue(latestFiles);
        assertThat(support.canReuseScalarMappingValues(historical, latest, historicalFiles)).isFalse();
        try (var old = support.getColumnValueReader(historical, historicalFiles).orElseThrow();
             var selected = support.getColumnValueReader(captured, historicalFiles).orElseThrow();
             var current = support.getColumnValueReader(latest, latestFiles).orElseThrow()) {
            assertThat(readIds(old, historicalFiles)).isEqualTo(Set.of(1L, 2L, 3L));
            assertThat(readIds(selected, historicalFiles)).isEqualTo(Set.of(1L, 2L, 3L));
            assertThat(readIds(current, latestFiles)).isEqualTo(Set.of(1L, 2L, 3L));
            assertThatThrownBy(() -> current.readColumns(removed.get(0), List.of("id")))
                    .isInstanceOf(IOException.class);
        }
        // A small increment retains only its requested file, not the entire snapshot.
        try (var subset = support.getColumnValueReader(historical, List.of(historicalFiles.get(0))).orElseThrow()) {
            assertThat(readIds(subset, List.of(historicalFiles.get(0)))).hasSize(1);
            assertThatThrownBy(() -> subset.readColumns(historicalFiles.get(1).path(), List.of("id")))
                    .isInstanceOf(IOException.class);
        }
        var wrong = historicalFiles.get(0);
        var changed = new SnapshotDataFile(wrong.path(), wrong.rowCount() + 1, wrong.sizeBytes(), wrong.format());
        assertThatThrownBy(() -> support.getColumnValueReader(historical, List.of(changed)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> support.getColumnValueReader(historical, List.of(wrong, wrong)))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> support.getColumnValueReader(latest, historicalFiles))
                .isInstanceOf(IllegalArgumentException.class);
        try (var empty = support.getColumnValueReader(latest, List.of()).orElseThrow()) {
            assertThatThrownBy(() -> empty.readColumns(latestFiles.get(0).path(), List.of("id")))
                    .isInstanceOf(IOException.class);
            assertThatThrownBy(() -> empty.readColumns(removed.get(0), List.of("id")))
                    .isInstanceOf(IOException.class);
        }
    }

    @Test
    void mergedPrimaryKeySourceIsNotAdmittedAsIndependentScalarFiles() throws Exception {
        createTable(false, false, Map.of("write-only", "true"));
        writeRows(new StoredRow(17, "east", "first", "old"));
        var metadata = new PaimonMetadata(catalog, "index_catalog", new PaimonSplitRegistry());
        var name = new SchemaTableName(DATABASE, TABLE_NAME);
        var support = metadata.getScopedIndexSupport(INDEX_SESSION).orElseThrow();
        var prior = metadata.bindRead(SESSION, metadata.getPhysicalTableHandle(SESSION, name));
        var priorFiles = support.selectedScalarFiles(prior).orElseThrow();
        writeRows(new StoredRow(17, "east", "first", "updated"));
        assertThat(readRows()).containsExactly(new StoredRow(17, "east", "first", "updated"));
        var snapshot = support.getSnapshotAwareMetadata(DATABASE, TABLE_NAME).orElseThrow();
        var selected = metadata.bindRead(SESSION, metadata.getPhysicalTableHandle(SESSION, name));
        var files = snapshot.listFilesAtSnapshot(snapshot.currentSnapshotId().orElseThrow());
        assertThat(files).hasSizeGreaterThanOrEqualTo(2);
        assertThat(support.selectedScalarFiles(selected)).hasValue(files);
        assertThat(support.canReuseScalarMappingValues(prior, selected, priorFiles)).isFalse();
        assertThatThrownBy(() -> support.getColumnValueReader(selected, files))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("merged or deletion-vector");
    }

    @Test
    void selectedDecimalValuesKeepEveryDigitAndUnsupportedBinaryCannotBecomeNull() throws Exception {
        createTable(Schema.newBuilder().column("id", DataTypes.BIGINT())
                .column("amount", DataTypes.DECIMAL(38, 10)).column("raw", DataTypes.BYTES())
                .option("bucket", "-1").build());
        var a = new BigDecimal("12345678901234567890.1234567890");
        var b = new BigDecimal("12345678901234567890.1234567891");
        var c = new BigDecimal("-98765432109876543210.0000000001");
        writeRecords(GenericRow.of(1L, Decimal.fromBigDecimal(a, 38, 10), new byte[] {1, 2}),
                GenericRow.of(2L, Decimal.fromBigDecimal(b, 38, 10), new byte[] {3, 4}),
                GenericRow.of(3L, Decimal.fromBigDecimal(c, 38, 10), new byte[] {5, 6}),
                GenericRow.of(4L, null, null));
        var metadata = new PaimonMetadata(catalog, "index_catalog", new PaimonSplitRegistry());
        var support = metadata.getScopedIndexSupport(INDEX_SESSION).orElseThrow();
        var snapshot = support.getSnapshotAwareMetadata(DATABASE, TABLE_NAME).orElseThrow();
        var selected = metadata.bindRead(SESSION,
                metadata.getPhysicalTableHandle(SESSION, new SchemaTableName(DATABASE, TABLE_NAME)));
        var files = snapshot.listFilesAtSnapshot(snapshot.currentSnapshotId().orElseThrow());
        var amounts = new java.util.HashMap<Long, BigDecimal>();
        try (var reader = support.getColumnValueReader(selected, files).orElseThrow()) {
            for (var file : files) {
                try (var rows = reader.readColumns(file.path(), List.of("amount", "id"))) {
                    while (rows.hasNext()) {
                        var row = rows.next();
                        amounts.put((Long) row.get(1), (BigDecimal) row.get(0));
                    }
                }
            }
        }
        assertThat(amounts).containsEntry(1L, a).containsEntry(2L, b).containsEntry(3L, c).containsEntry(4L, null);
        try (var reader = support.getColumnValueReader(selected, files).orElseThrow()) {
            for (var file : files) {
                try (var rows = reader.readColumns(file.path(), List.of("raw"))) {
                    assertThatThrownBy(() -> {
                        while (rows.hasNext()) rows.next();
                    }).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Unqualified non-null");
                    assertThat(rows.hasNext()).isFalse();
                }
            }
        }
    }

    @Test
    void partialCursorCloseReleasesActualPaimonFileStreamsAndAllowsAnotherSelectedRead() throws Exception {
        createTable(false, true, Map.of("file.format", "parquet"));
        writeRows(LongStream.range(0, 128)
                .mapToObj(i -> new StoredRow(i, "east", "day", "value")).toArray(StoredRow[]::new));
        var io = new TrackingDataIo();
        try (var tracked = new FileSystemCatalog(io, new Path(warehouse.toString()));
                var registry = new PaimonSplitRegistry()) {
            var metadata = new PaimonMetadata(tracked, "index_catalog", registry);
            var selected = metadata.bindRead(SESSION,
                    metadata.getPhysicalTableHandle(SESSION, new SchemaTableName(DATABASE, TABLE_NAME)));
            var support = metadata.getScopedIndexSupport(INDEX_SESSION).orElseThrow();
            var files = support.selectedScalarFiles(selected).orElseThrow();
            assertThat(files).hasSize(1).allSatisfy(file -> assertThat(file.rowCount()).isEqualTo(128));
            String path = files.get(0).path();
            try (var reader = support.getColumnValueReader(selected, files).orElseThrow()) {
                try (var rows = reader.readColumns(path, List.of("id"))) {
                    assertThat(rows.next()).hasSize(1);
                    assertThat(io.open.get()).isGreaterThan(io.closed.get());
                    assertThat(rows.isDrained()).isFalse();
                    rows.close();
                    assertThat(rows.isDrained()).isTrue();
                    assertThat(io.closed.get()).isEqualTo(io.open.get());
                    assertThat(rows.hasNext()).isFalse();
                    assertThatThrownBy(rows::next).isInstanceOf(java.util.NoSuchElementException.class);
                }
                assertThat(io.closed.get()).isEqualTo(io.open.get());
                int firstRead = io.open.get();
                try (var rows = reader.readColumns(path, List.of("id"))) {
                    var ids = new ArrayList<Long>();
                    rows.forEachRemaining(row -> ids.add((Long) row.get(0)));
                    assertThat(rows.isDrained()).isTrue();
                    assertThat(ids).containsExactlyInAnyOrderElementsOf(LongStream.range(0, 128).boxed().toList());
                }
                assertThat(io.open.get()).isGreaterThan(firstRead);
                assertThat(io.closed.get()).isEqualTo(io.open.get());
            }
        }
    }

    /** Records ownership of genuine Parquet data streams, not metadata or fabricated rows. */
    private static final class TrackingDataIo extends LocalFileIO {
        private final AtomicInteger open = new AtomicInteger();
        private final AtomicInteger closed = new AtomicInteger();

        @Override
        public SeekableInputStream newInputStream(Path path) throws IOException {
            var stream = super.newInputStream(path);
            if (!path.getName().endsWith(".parquet")) return stream;
            open.incrementAndGet();
            return new SeekableInputStream() {
                private boolean released;
                @Override public void seek(long position) throws IOException { stream.seek(position); }
                @Override public long getPos() throws IOException { return stream.getPos(); }
                @Override public int read() throws IOException { return stream.read(); }
                @Override public int read(byte[] buffer, int offset, int length) throws IOException {
                    return stream.read(buffer, offset, length);
                }
                @Override public void close() throws IOException {
                    if (released) return;
                    released = true;
                    stream.close();
                    closed.incrementAndGet();
                }
            };
        }
    }

    private static Set<Long> readIds(ColumnValueReader reader, List<SnapshotDataFile> files) throws IOException {
        var ids = new java.util.HashSet<Long>();
        for (var file : files) {
            try (var rows = reader.readColumns(file.path(), List.of("id", "payload"))) {
                long count = 0;
                while (rows.hasNext()) {
                    var row = rows.next();
                    assertThat(ids.add((Long) row.get(0))).isTrue();
                    assertThat(row.get(1)).isIn("one", "two", "three");
                    count++;
                }
                assertThat(count).isEqualTo(file.rowCount());
            }
        }
        return Set.copyOf(ids);
    }
}
