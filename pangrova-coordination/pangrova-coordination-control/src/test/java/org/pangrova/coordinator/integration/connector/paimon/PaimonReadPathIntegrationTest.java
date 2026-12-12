package org.pangrova.coordinator.integration.connector.paimon;

import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.connector.paimon.PaimonSplitRegistry;
import org.pangrova.connector.paimon.PaimonSplitManager;
import org.pangrova.connector.paimon.PaimonMetadata;
import org.pangrova.connector.paimon.PaimonPageSourceProvider;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.paimon.handle.PaimonColumnHandle;
import org.pangrova.connector.paimon.handle.PaimonSplit;
import org.pangrova.connector.paimon.handle.PaimonTableHandle;
import org.pangrova.connector.paimon.handle.PaimonTableHandleFactory;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.PaimonReadMode;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.batch.api.page.Page;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.connector.api.data.ConnectorPageSource;
import org.pangrova.types.value.TypedRow;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.ConnectorSplitSource;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end integration test for the Paimon read path using real
 * filesystem Catalog and Paimon tables with primary key deduplication.
 * Covers: listDatabases, listTables, getTableHandle, getTableMetadata,
 * getColumnHandles, getSplits, and PageSource data reading.
 */
class PaimonReadPathIntegrationTest {

    @TempDir
    static Path warehouse;

    private static Catalog catalog;
    private static PaimonMetadata metadata;
    private static PaimonSplitManager splitManager;
    private static PaimonPageSourceProvider pageSourceProvider;
    private static Table testTable;

    private static final String CATALOG_NAME = "paimon_read_test";
    private static final String DATABASE = "test_db";
    private static final String TABLE_NAME = "orders";
    private static final int ROW_COUNT = 5;

    private static final ConnectorTransactionHandle TX = ConnectorTransactionHandle.empty();
    private static final DynamicFilter NO_FILTER = DynamicFilter.ALL;
    private static final Constraint NO_CONSTRAINT = Constraint.EMPTY;

    private static final org.pangrova.coordinator.task.TestConnectorQuery QUERY =
            new org.pangrova.coordinator.task.TestConnectorQuery("paimon-read", "test", "component-tenant", Map.of());
    private static final ConnectorSession SESSION = QUERY.session(CATALOG_NAME, DATABASE);

    @BeforeAll
    static void setUp() throws Exception {
        catalog = buildCatalog();
        catalog.createDatabase(DATABASE, false);
        testTable = createTableWithData();
        PaimonSplitRegistry registry = new PaimonSplitRegistry();
        metadata = new PaimonMetadata(catalog, CATALOG_NAME, registry);
        metadata.beginQuery(QUERY.authority());
        splitManager = new PaimonSplitManager(metadata.getCatalogName(), catalog, registry);
        pageSourceProvider = new PaimonPageSourceProvider(registry);
    }


    @org.junit.jupiter.api.AfterAll
    static void tearDown() throws Exception {
        QUERY.seal();
        metadata.cleanupQuery(QUERY.authority());
        QUERY.retire();
        catalog.close();
    }

    // -- metadata tests --

    @Test
    void listSchemaNamesReturnsCreatedDatabase() {
        List<String> schemas = metadata.listSchemaNames(SESSION);
        assertThat(schemas).contains(DATABASE);
    }

    @Test
    void listTablesReturnsCreatedTable() {
        List<SchemaTableName> tables = metadata.listTables(SESSION, Optional.of(DATABASE));
        assertThat(tables).contains(new SchemaTableName(DATABASE, TABLE_NAME));
    }

    @Test
    void getTableHandleReturnsValidHandle() {
        ConnectorTableHandle handle = metadata.getTableHandle(
                SESSION, new SchemaTableName(DATABASE, TABLE_NAME));

        assertThat(handle).isNotNull().isInstanceOf(PaimonTableHandle.class);
        PaimonTableHandle h = (PaimonTableHandle) handle;
        assertThat(h.schemaName()).isEqualTo(DATABASE);
        assertThat(h.tableName()).isEqualTo(TABLE_NAME);
        // Verify immutable handle contains metadata snapshot
        assertThat(h.tableLocation()).isNotBlank();
        assertThat(h.rowTypeJson()).isNotBlank();
    }

    @Test
    void getTableHandleReturnsNullForMissing() {
        ConnectorTableHandle handle = metadata.getTableHandle(
                SESSION, new SchemaTableName(DATABASE, "nonexistent"));
        assertThat(handle).isNull();
    }

    @Test
    void getTableMetadataReturnsCorrectColumnsAndTypes() {
        ConnectorTableHandle handle = loadTableHandle();
        ConnectorTableMetadata meta = metadata.getTableMetadata(SESSION, handle);

        assertThat(meta.table()).isEqualTo(new SchemaTableName(DATABASE, TABLE_NAME));
        assertThat(meta.columns()).containsExactly("id", "name", "amount");
        assertTypedColumn(meta.typedColumns().get(0), "id", PangrovaType.BIGINT);
        assertTypedColumn(meta.typedColumns().get(1), "name", PangrovaType.VARCHAR);
        assertTypedColumn(meta.typedColumns().get(2), "amount", PangrovaType.DOUBLE);
    }

    @Test
    void pinnedMetadataReadsActualSnapshotSchemaAfterSchemaEvolution() throws Exception {
        var id = Identifier.create(DATABASE, "historical_schema");
        catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                .option("bucket", "1").option("bucket-key", "id").build(), false);
        var original = catalog.getTable(id);
        var builder = original.newBatchWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.write(GenericRow.of(1L));
            commit.commit(writer.prepareCommit());
        }
        catalog.alterTable(id, List.of(org.apache.paimon.schema.SchemaChange.addColumn(
                "new_column", DataTypes.STRING())), false);
        var current = (PaimonTableHandle) metadata.getTableHandle(SESSION,
                new SchemaTableName(DATABASE, "historical_schema"));
        assertThat(current.tableLocation()).isEqualTo(
                ((org.apache.paimon.table.FileStoreTable) catalog.getTable(id)).location().toString());
        assertThat(metadata.getTableMetadata(SESSION, current).columns()).containsExactly("id", "new_column");
        var pinned = current.withTimeTravelSnapshot("1");
        assertThat(metadata.getTableMetadata(SESSION, pinned).columns()).containsExactly("id");
        assertThat(metadata.getColumnHandles(SESSION, pinned)).containsOnlyKeys("id");
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> metadata.getTableMetadata(
                SESSION, current.withTimeTravelSnapshot("9999"))).isInstanceOfSatisfying(ConnectorException.class,
                        error -> assertThat(error.getErrorCode()).isEqualTo(PangrovaErrorCode.CONNECTOR_SNAPSHOT_NOT_FOUND))
                .hasMessageContaining("Snapshot not found: snapshot-id=9999");
    }

    @Test
    void pinnedMetadataRejectsMissingHistoricalSchemaWithSnapshotError() throws Exception {
        var id = Identifier.create(DATABASE, "missing_historical_schema");
        catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                .option("bucket", "1").option("bucket-key", "id").build(), false);
        var original = (org.apache.paimon.table.FileStoreTable) catalog.getTable(id);
        var builder = original.newBatchWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.write(GenericRow.of(1L));
            commit.commit(writer.prepareCommit());
        }
        catalog.alterTable(id, List.of(org.apache.paimon.schema.SchemaChange.addColumn(
                "new_column", DataTypes.STRING())), false);
        var current = (PaimonTableHandle) metadata.getTableHandle(SESSION,
                new SchemaTableName(DATABASE, "missing_historical_schema"));
        var oldSchema = original.schemaManager().toSchemaPath(original.snapshotManager().snapshot(1).schemaId());
        original.fileIO().delete(oldSchema, false);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> metadata.getTableMetadata(
                SESSION, current.withTimeTravelSnapshot("1"))).isInstanceOfSatisfying(ConnectorException.class,
                        error -> assertThat(error.getErrorCode()).isEqualTo(PangrovaErrorCode.CONNECTOR_SNAPSHOT_NOT_FOUND))
                .hasMessageContaining("Snapshot not found: snapshot-id=1").hasMessageContaining("schema-id=0 is absent");
    }

    @Test
    void getColumnHandlesReturnsCorrectHandles() {
        ConnectorTableHandle handle = loadTableHandle();
        Map<String, ColumnHandle> columns = metadata.getColumnHandles(SESSION, handle);

        assertThat(columns).hasSize(3).containsKeys("id", "name", "amount");
        assertColumnHandle(columns.get("id"), "id", PangrovaType.BIGINT);
        assertColumnHandle(columns.get("name"), "name", PangrovaType.VARCHAR);
        assertColumnHandle(columns.get("amount"), "amount", PangrovaType.DOUBLE);
    }

    // -- split tests --

    @Test
    void getSplitsReturnsAtLeastOneSplit() {
        List<ConnectorSplit> splits = drainSplits();

        assertThat(splits).isNotEmpty();
        assertThat(splits.get(0)).isInstanceOf(PaimonSplit.class);
    }

    @Test
    void plannedPrimaryKeySplitCarriesCanonicalReadModeToNative() throws Exception {
        List<ConnectorSplit> splits = drainSplits();

        assertThat(splits).isNotEmpty();
        for (ConnectorSplit split : splits) {
            DataSplit wire = DataSplit.parseFrom(CanonicalConnectorSplit.from(split).toByteArray());
            PaimonSplit paimon = (PaimonSplit) split;
            assertThat(paimon.snapshotId()).isPositive();
            assertThat(wire.getSourceSnapshot()).isEqualTo(Long.toString(paimon.snapshotId()));
            var fileUri = java.net.URI.create(paimon.primaryFilePath());
            Path filePath = fileUri.getScheme() == null ? Path.of(paimon.primaryFilePath()) : Path.of(fileUri);
            assertThat(wire.getLength()).isEqualTo(java.nio.file.Files.size(filePath));
            assertThat(paimon.primaryFile().format()).isEqualTo("parquet");
            assertThat(DataSplitProtoCodec.fileDetail(wire).getPaimon().getReadMode())
                    .isEqualTo(PaimonReadMode.PAIMON_READ_MODE_PRIMARY_KEY);
        }
    }

    // -- page source tests --

    @Test
    void pageSourceReadsCorrectRowCount() {
        List<Page> pages = readAllPages(allColumnHandles());

        long totalRows = pages.stream().mapToLong(Page::getPositionCount).sum();
        assertThat(totalRows).isEqualTo(ROW_COUNT);
    }

    @Test
    void pageSourceReadsCorrectData() {
        List<TypedRow> rows = readAllRows(allColumnHandles());

        assertThat(rows).hasSize(ROW_COUNT);
        // Paimon primary key table — rows ordered by primary key
        TypedRow firstRow = findRowById(rows, 0L);
        assertThat(firstRow).isNotNull();
        assertThat(firstRow.getRaw("name")).isEqualTo("row_0");
        assertThat(firstRow.getRaw("amount")).isEqualTo(0.0);
    }

    @Test
    void pageSourcePrimaryKeyDeduplication() throws Exception {
        // Write duplicate key — should overwrite previous value
        writeRow(testTable, 0L, "updated_0", 99.0);

        List<TypedRow> rows = readAllRows(allColumnHandles());
        TypedRow row = findRowById(rows, 0L);
        assertThat(row).isNotNull();
        assertThat(row.getRaw("name")).isEqualTo("updated_0");
        assertThat(row.getRaw("amount")).isEqualTo(99.0);
    }

    @Test
    void reorderedProjectionReadsOnlySelectedValuesThroughNativePageCodec() {
        var expected = readAllRows(allColumnHandles()).stream()
                .map(row -> List.of(row.getRaw("amount"), row.getRaw("name"))).toList();
        var values = new ArrayList<List<Object>>();
        var all = allColumnHandles();
        var projected = List.of(all.get(2), all.get(1));
        for (ConnectorSplit split : drainSplits()) {
            var source = pageSourceProvider.createPageSource(
                    TX, SESSION, split, createTestTableHandle(), projected, NO_FILTER);
            try {
                assertThat(source.preferredFormat())
                        .isEqualTo(org.pangrova.connector.api.enums.PageOutputFormat.NATIVE);
                while (!source.isFinished()) {
                    var next = source.getNextNativePage();
                    if (next == null) continue;
                    try (next) {
                        assertThat(next.getColumnCount()).isEqualTo(2);
                        var page = org.pangrova.batch.codec.ConnectorBinaryPageCodec.toPage(next);
                        assertThat(page.columns()).containsExactly("amount", "name");
                        values.addAll(page.rows().stream()
                                .map(row -> List.of(row.getRaw("amount"), row.getRaw("name"))).toList());
                    }
                }
            } finally {
                source.close();
            }
        }
        assertThat(values).containsExactlyInAnyOrderElementsOf(expected);
    }

    @Test
    void emptyProjectionCountsPrimaryKeyMergedRowsWithoutConsumingNativePage() {
        long count = 0;
        for (ConnectorSplit split : drainSplits()) {
            var source = pageSourceProvider.createPageSource(
                    TX, SESSION, split, createTestTableHandle(), List.of(), NO_FILTER);
            try {
                assertThat(source.preferredFormat())
                        .isEqualTo(org.pangrova.connector.api.enums.PageOutputFormat.ROW);
                assertThat(source.getNextNativePage()).isNull();
                assertThat(source.isFinished()).isFalse();
                for (Page page : drainSource(source)) {
                    assertThat(page.columns()).isEmpty();
                    count += page.getPositionCount();
                }
            } finally {
                source.close();
            }
        }
        assertThat(count).isEqualTo(ROW_COUNT);
    }

    @Test
    void selectedHistoricalSchemaProjectsOriginalColumnAfterAdditiveEvolution() throws Exception {
        var id = Identifier.create(DATABASE, "historical_projection");
        catalog.createTable(id, Schema.newBuilder()
                .column("id", DataTypes.BIGINT()).column("label", DataTypes.STRING())
                .primaryKey("id").option("bucket", "1").build(), false);
        var table = catalog.getTable(id);
        var initial = table.newBatchWriteBuilder();
        try (var writer = initial.newWrite(); var commit = initial.newCommit()) {
            writer.write(GenericRow.of(7L, BinaryString.fromString("selected-original")));
            commit.commit(writer.prepareCommit());
        }
        catalog.alterTable(id, List.of(org.apache.paimon.schema.SchemaChange.addColumn(
                "later_field", DataTypes.STRING())), false);
        var current = (PaimonTableHandle) metadata.getTableHandle(SESSION,
                new SchemaTableName(DATABASE, "historical_projection"));
        var binding = metadata.bindRead(SESSION, current.withTimeTravelSnapshot("1"));
        var handle = binding.handle();
        var columns = metadata.getColumnHandles(SESSION, handle);
        assertThat(columns).containsOnlyKeys("id", "label");
        var splitSource = splitManager.getSplits(TX, SESSION, handle, NO_FILTER, NO_CONSTRAINT);
        var values = new ArrayList<String>();
        try {
            while (!splitSource.isFinished()) {
                for (ConnectorSplit split : splitSource.getNextBatch(10)) {
                    var source = pageSourceProvider.createPageSource(
                            TX, SESSION, split, handle, List.of(columns.get("label")), NO_FILTER);
                    try {
                        for (Page page : drainSource(source)) {
                            assertThat(page.columns()).containsExactly("label");
                            for (var row : page.rows()) values.add(row.getString("label"));
                        }
                    } finally {
                        source.close();
                    }
                }
            }
        } finally {
            splitSource.close();
        }
        assertThat(values).containsExactly("selected-original");
    }

    @Test
    void exactHistoricalTimestampProjectionPreservesMillisecondAndNanosecondValues() throws Exception {
        var id = Identifier.create(DATABASE, "timestamp_projection");
        catalog.createTable(id, Schema.newBuilder()
                .column("id", DataTypes.BIGINT())
                .column("event_ms", DataTypes.TIMESTAMP(3))
                .column("event_ns", DataTypes.TIMESTAMP(9))
                .primaryKey("id").option("bucket", "1").build(), false);
        var millisecond = java.time.LocalDateTime.of(2026, 12, 9, 1, 2, 3, 987_000_000);
        var nanosecond = millisecond.withNano(987_654_321);
        var table = catalog.getTable(id);
        var initial = table.newBatchWriteBuilder();
        try (var writer = initial.newWrite(); var commit = initial.newCommit()) {
            writer.write(GenericRow.of(7L, org.apache.paimon.data.Timestamp.fromLocalDateTime(millisecond),
                    org.apache.paimon.data.Timestamp.fromLocalDateTime(nanosecond)));
            commit.commit(writer.prepareCommit());
        }
        var latest = catalog.getTable(id).newBatchWriteBuilder();
        try (var writer = latest.newWrite(); var commit = latest.newCommit()) {
            writer.write(GenericRow.of(7L, org.apache.paimon.data.Timestamp.fromLocalDateTime(millisecond.plusDays(1)),
                    org.apache.paimon.data.Timestamp.fromLocalDateTime(nanosecond.plusDays(1))));
            commit.commit(writer.prepareCommit());
        }
        var current = (PaimonTableHandle) metadata.getTableHandle(SESSION,
                new SchemaTableName(DATABASE, "timestamp_projection"));
        var bound = metadata.bindRead(SESSION, current.withTimeTravelSnapshot("1"));
        var columns = metadata.getColumnHandles(SESSION, bound.handle());
        var splits = splitManager.getSplits(TX, SESSION, bound.handle(), NO_FILTER, NO_CONSTRAINT);
        var rows = new ArrayList<TypedRow>();
        try {
            while (!splits.isFinished()) {
                for (var split : splits.getNextBatch(8)) {
                    var source = pageSourceProvider.createPageSource(TX, SESSION, split, bound.handle(),
                            List.of(columns.get("event_ns"), columns.get("event_ms")), NO_FILTER);
                    try {
                        rows.addAll(drainSource(source).stream().flatMap(page -> page.rows().stream()).toList());
                    } finally {
                        source.close();
                    }
                }
            }
        } finally {
            splits.close();
        }
        assertThat(rows).singleElement().satisfies(row -> {
            assertThat(row.getTimestamp("event_ms")).isEqualTo(millisecond);
            assertThat(row.getTimestamp("event_ns")).isEqualTo(nanosecond);
        });
    }

    @Test
    void sdkNarrowIntegersUseCanonicalNativePage() throws Exception {
        var bound = scalarProjection("narrow_scalar_projection");
        var columns = metadata.getColumnHandles(SESSION, bound.handle());
        var splits = splitManager.getSplits(TX, SESSION, bound.handle(), NO_FILTER, NO_CONSTRAINT);
        var rows = new ArrayList<TypedRow>();
        try {
            while (!splits.isFinished()) {
                for (var split : splits.getNextBatch(8)) {
                    var source = pageSourceProvider.createPageSource(TX, SESSION, split, bound.handle(),
                            List.of(columns.get("tiny"), columns.get("small")), NO_FILTER);
                    try {
                        assertThat(source.preferredFormat())
                                .isEqualTo(org.pangrova.connector.api.enums.PageOutputFormat.NATIVE);
                        while (!source.isFinished()) {
                            var page = source.getNextNativePage();
                            if (page == null) continue;
                            try (page) {
                                rows.addAll(org.pangrova.batch.codec.ConnectorBinaryPageCodec.toPage(page).rows());
                            }
                        }
                    } finally {
                        source.close();
                    }
                }
            }
        } finally {
            splits.close();
        }
        assertThat(rows).singleElement().satisfies(row -> {
            assertThat(row.getRaw("tiny")).isEqualTo(-7);
            assertThat(row.getRaw("small")).isEqualTo(300);
        });
    }

    @Test
    void sdkRichScalarProjectionRetainsValuesInExistingTypedRowRepresentation() throws Exception {
        var bound = scalarProjection("rich_scalar_projection");
        var columns = metadata.getColumnHandles(SESSION, bound.handle());
        var splits = splitManager.getSplits(TX, SESSION, bound.handle(), NO_FILTER, NO_CONSTRAINT);
        var rows = new ArrayList<TypedRow>();
        try {
            while (!splits.isFinished()) {
                for (var split : splits.getNextBatch(8)) {
                    var source = pageSourceProvider.createPageSource(TX, SESSION, split, bound.handle(),
                            List.of(columns.get("weight"), columns.get("amount"), columns.get("bytes"),
                                    columns.get("event_ns")), NO_FILTER);
                    try {
                        assertThat(source.getNextNativePage()).isNull();
                        assertThat(source.preferredFormat())
                                .isEqualTo(org.pangrova.connector.api.enums.PageOutputFormat.ROW);
                        assertThat(source.isFinished()).isFalse();
                        rows.addAll(drainSource(source).stream().flatMap(page -> page.rows().stream()).toList());
                    } finally {
                        source.close();
                    }
                }
            }
        } finally {
            splits.close();
        }
        assertThat(rows).singleElement().satisfies(row -> {
            assertThat(row.getRaw("weight")).isEqualTo(1.25f);
            assertThat(row.getRaw("amount")).isEqualTo(new java.math.BigDecimal("12.34"));
            assertThat((byte[]) row.getRaw("bytes")).containsExactly((byte) 1, (byte) 2, (byte) 3);
            assertThat(row.getTimestamp("event_ns")).isEqualTo(
                    java.time.LocalDateTime.of(2026, 12, 9, 1, 2, 3, 123_456_789));
        });
    }

    @Test
    void sdkNestedRowsArraysAndMapsRetainTypedValues() throws Exception {
        var id = Identifier.create(DATABASE, "nested_projection");
        var detailType = DataTypes.ROW(DataTypes.FIELD(20, "label", DataTypes.STRING()),
                DataTypes.FIELD(21, "payload", DataTypes.BYTES()));
        var itemType = DataTypes.ROW(DataTypes.FIELD(22, "name", DataTypes.STRING()),
                DataTypes.FIELD(23, "score", DataTypes.SMALLINT()));
        catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                .column("detail", detailType).column("items", DataTypes.ARRAY(itemType))
                .column("media", DataTypes.MAP(DataTypes.STRING(), DataTypes.BYTES()))
                .primaryKey("id").option("bucket", "1").build(), false);
        var table = catalog.getTable(id);
        var converter = new org.pangrova.connector.paimon.write.PaimonRowConverter(table.rowType());
        var initial = table.newBatchWriteBuilder();
        try (var writer = initial.newWrite(); var commit = initial.newCommit()) {
            var media = new java.util.LinkedHashMap<String, byte[]>();
            media.put("depth", new byte[]{4, 5});
            media.put("missing", null);
            writer.write(converter.convert(TypedRow.builder().putLong("id", 7L)
                    .put("detail", new org.pangrova.types.value.ColumnValue.RowValue(
                            List.of("rgb", new byte[]{1, 2, 3})))
                    .putRaw("items", java.util.Arrays.asList(List.of("frame", 42), null))
                    .putRaw("media", media).build()));
            writer.write(converter.convert(TypedRow.builder().putLong("id", 9L).build()));
            commit.commit(writer.prepareCommit());
        }
        var bound = metadata.bindRead(SESSION, metadata.getTableHandle(SESSION,
                new SchemaTableName(DATABASE, id.getObjectName())));
        var columns = metadata.getColumnHandles(SESSION, bound.handle());
        var splits = splitManager.getSplits(TX, SESSION, bound.handle(), NO_FILTER, NO_CONSTRAINT);
        var rows = new ArrayList<TypedRow>();
        try {
            while (!splits.isFinished()) {
                for (var split : splits.getNextBatch(8)) {
                    var source = pageSourceProvider.createPageSource(TX, SESSION, split, bound.handle(),
                            List.of(columns.get("media"), columns.get("detail"), columns.get("items"),
                                    columns.get("id")), NO_FILTER);
                    try {
                        assertThat(source.preferredFormat())
                                .isEqualTo(org.pangrova.connector.api.enums.PageOutputFormat.ROW);
                        assertThat(source.getNextNativePage()).isNull();
                        rows.addAll(drainSource(source).stream().flatMap(page -> page.rows().stream()).toList());
                    } finally {
                        source.close();
                    }
                }
            }
        } finally {
            splits.close();
        }
        rows.sort(java.util.Comparator.comparingLong(row -> row.getLong("id")));
        assertThat(rows).hasSize(2);
        assertThat(rows.get(0).getLong("id")).isEqualTo(7L);
        var detail = (org.pangrova.types.value.ColumnValue.RowValue) rows.get(0).get("detail");
        assertThat(detail.fields().get(0)).isEqualTo("rgb");
        assertThat((byte[]) detail.fields().get(1)).containsExactly((byte) 1, (byte) 2, (byte) 3);
        var items = (org.pangrova.types.value.ColumnValue.ArrayValue) rows.get(0).get("items");
        assertThat(items.elements()).isEqualTo(java.util.Arrays.asList(List.of("frame", 42), null));
        var media = (org.pangrova.types.value.ColumnValue.MapValue) rows.get(0).get("media");
        assertThat(media.entries()).hasSize(2);
        assertThat((byte[]) media.entries().get("depth")).containsExactly((byte) 4, (byte) 5);
        assertThat(media.entries().containsKey("missing")).isTrue();
        assertThat(media.entries().get("missing")).isNull();
        assertThat(rows.get(1).getLong("id")).isEqualTo(9L);
        assertThat(rows.get(1).getRaw("detail")).isNull();
        assertThat(rows.get(1).getRaw("items")).isNull();
        assertThat(rows.get(1).getRaw("media")).isNull();
    }

    @Test
    void sdkDateProjectionUsesCanonicalLocalDateAcrossEpochAndNulls() throws Exception {
        var beforeEpoch = java.time.LocalDate.of(1969, 12, 31);
        var afterEpoch = java.time.LocalDate.of(2026, 12, 9);
        var rows = readTemporalRows("date_projection", "day", DataTypes.DATE(), beforeEpoch, afterEpoch);
        assertThat(rows.get(0).getDate("day")).isEqualTo(beforeEpoch);
        assertThat(rows.get(1).getDate("day")).isEqualTo(afterEpoch);
        assertThat(rows.get(2).getRaw("day")).isNull();
    }

    @Test
    void sdkTimeProjectionUsesCanonicalLocalTimeAtProviderPrecision() throws Exception {
        var midnight = java.time.LocalTime.MIDNIGHT;
        var late = java.time.LocalTime.of(23, 59, 59, 123_000_000);
        var rows = readTemporalRows("time_projection", "event_time", DataTypes.TIME(3), midnight, late);
        assertThat(rows.get(0).getTime("event_time")).isEqualTo(midnight);
        assertThat(rows.get(1).getTime("event_time")).isEqualTo(late);
        assertThat(rows.get(2).getRaw("event_time")).isNull();
    }

    private List<TypedRow> readTemporalRows(String name, String field, org.apache.paimon.types.DataType type,
            Object first, Object second) throws Exception {
        var id = Identifier.create(DATABASE, name);
        catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                .column(field, type).primaryKey("id").option("bucket", "1").build(), false);
        var table = catalog.getTable(id);
        var converter = new org.pangrova.connector.paimon.write.PaimonRowConverter(table.rowType());
        var initial = table.newBatchWriteBuilder();
        try (var writer = initial.newWrite(); var commit = initial.newCommit()) {
            writer.write(converter.convert(TypedRow.builder().putLong("id", 1L).putRaw(field, first).build()));
            writer.write(converter.convert(TypedRow.builder().putLong("id", 2L).putRaw(field, second).build()));
            writer.write(converter.convert(TypedRow.builder().putLong("id", 3L).build()));
            commit.commit(writer.prepareCommit());
        }
        var bound = metadata.bindRead(SESSION, metadata.getTableHandle(SESSION,
                new SchemaTableName(DATABASE, id.getObjectName())));
        var columns = metadata.getColumnHandles(SESSION, bound.handle());
        var splits = splitManager.getSplits(TX, SESSION, bound.handle(), NO_FILTER, NO_CONSTRAINT);
        var rows = new ArrayList<TypedRow>();
        try {
            while (!splits.isFinished()) {
                for (var split : splits.getNextBatch(8)) {
                    var source = pageSourceProvider.createPageSource(TX, SESSION, split, bound.handle(),
                            List.of(columns.get(field), columns.get("id")), NO_FILTER);
                    try {
                        assertThat(source.preferredFormat())
                                .isEqualTo(org.pangrova.connector.api.enums.PageOutputFormat.ROW);
                        assertThat(source.getNextNativePage()).isNull();
                        rows.addAll(drainSource(source).stream().flatMap(page -> page.rows().stream()).toList());
                    } finally {
                        source.close();
                    }
                }
            }
        } finally {
            splits.close();
        }
        rows.sort(java.util.Comparator.comparingLong(row -> row.getLong("id")));
        assertThat(rows).hasSize(3);
        return List.copyOf(rows);
    }

    private static org.pangrova.connector.api.metadata.table.ConnectorReadSelection scalarProjection(String name)
            throws Exception {
        var id = Identifier.create(DATABASE, name);
        catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                .column("tiny", DataTypes.TINYINT()).column("small", DataTypes.SMALLINT())
                .column("weight", DataTypes.FLOAT()).column("amount", DataTypes.DECIMAL(10, 2))
                .column("bytes", DataTypes.BYTES()).column("event_ns", DataTypes.TIMESTAMP(9))
                .primaryKey("id").option("bucket", "1").build(), false);
        var initial = catalog.getTable(id).newBatchWriteBuilder();
        try (var writer = initial.newWrite(); var commit = initial.newCommit()) {
            writer.write(GenericRow.of(7L, (byte) -7, (short) 300, 1.25f,
                    org.apache.paimon.data.Decimal.fromBigDecimal(new java.math.BigDecimal("12.34"), 10, 2),
                    new byte[]{1, 2, 3}, org.apache.paimon.data.Timestamp.fromLocalDateTime(
                            java.time.LocalDateTime.of(2026, 12, 9, 1, 2, 3, 123_456_789))));
            commit.commit(writer.prepareCommit());
        }
        return metadata.bindRead(SESSION, metadata.getTableHandle(SESSION, new SchemaTableName(DATABASE, name)));
    }

    @Test
    void pageSourceIsFinishedAfterDrain() {
        PaimonSplit split = firstSplit();
        PaimonTableHandle handle = createTestTableHandle();

        ConnectorPageSource source = pageSourceProvider.createPageSource(
                TX, SESSION, split, handle, allColumnHandles(), NO_FILTER);
        drainSource(source);

        assertThat(source.isFinished()).isTrue();
        source.close();
    }

    // -- setup helpers --

    private static Catalog buildCatalog() {
        Options options = new Options();
        options.setString("warehouse", warehouse.toString());
        CatalogContext context = CatalogContext.create(options);
        return CatalogFactory.createCatalog(context);
    }

    private static Table createTableWithData() throws Exception {
        Schema schema = Schema.newBuilder()
                .column("id", DataTypes.BIGINT())
                .column("name", DataTypes.STRING())
                .column("amount", DataTypes.DOUBLE())
                .primaryKey("id")
                .option("bucket", "1")
                .build();
        Identifier id = Identifier.create(DATABASE, TABLE_NAME);
        catalog.createTable(id, schema, false);
        Table table = catalog.getTable(id);
        writeInitialData(table);
        return table;
    }

    private static void writeInitialData(Table table) throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
             BatchTableCommit commit = writeBuilder.newCommit()) {
            for (int i = 0; i < ROW_COUNT; i++) {
                write.write(GenericRow.of((long) i, BinaryString.fromString("row_" + i), (double) i));
            }
            List<CommitMessage> messages = write.prepareCommit();
            commit.commit(messages);
        }
    }

    private static void writeRow(Table table, long id, String name, double amount) throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
             BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(GenericRow.of(id, BinaryString.fromString(name), amount));
            commit.commit(write.prepareCommit());
        }
    }

    // -- read helpers --

    private ConnectorTableHandle loadTableHandle() {
        return metadata.getTableHandle(SESSION, new SchemaTableName(DATABASE, TABLE_NAME));
    }

    /**
     * Creates an immutable table handle from the test table using the factory.
     */
    private PaimonTableHandle createTestTableHandle() {
        return PaimonTableHandleFactory.fromTable(DATABASE, TABLE_NAME, testTable);
    }

    private List<ConnectorSplit> drainSplits() {
        PaimonTableHandle handle = createTestTableHandle();
        ConnectorSplitSource source = splitManager.getSplits(
                TX, SESSION, handle, NO_FILTER, NO_CONSTRAINT);
        List<ConnectorSplit> splits = source.getNextBatch(1000);
        source.close();
        return splits;
    }

    private PaimonSplit firstSplit() {
        return (PaimonSplit) drainSplits().get(0);
    }

    private List<Page> readAllPages(List<ColumnHandle> columns) {
        List<Page> allPages = new ArrayList<>();
        for (ConnectorSplit split : drainSplits()) {
            PaimonTableHandle handle = createTestTableHandle();
            ConnectorPageSource source = pageSourceProvider.createPageSource(
                    TX, SESSION, split, handle, columns, NO_FILTER);
            allPages.addAll(drainSource(source));
            source.close();
        }
        return allPages;
    }

    private List<TypedRow> readAllRows(List<ColumnHandle> columns) {
        return readAllPages(columns).stream()
                .flatMap(p -> p.rows().stream())
                .toList();
    }

    private List<Page> drainSource(ConnectorPageSource source) {
        List<Page> pages = new ArrayList<>();
        while (!source.isFinished()) {
            Page page = source.getNextPage();
            if (page != null) {
                pages.add(page);
            }
        }
        return pages;
    }

    private List<ColumnHandle> allColumnHandles() {
        return List.of(
                new PaimonColumnHandle(0, "id", PangrovaType.BIGINT),
                new PaimonColumnHandle(1, "name", PangrovaType.VARCHAR),
                new PaimonColumnHandle(2, "amount", PangrovaType.DOUBLE));
    }

    private TypedRow findRowById(List<TypedRow> rows, long id) {
        return rows.stream()
                .filter(r -> Long.valueOf(id).equals(r.getRaw("id")))
                .findFirst()
                .orElse(null);
    }

    // -- assertion helpers --

    private void assertTypedColumn(ConnectorTableMetadata.Column col, String name, PangrovaType type) {
        assertThat(col.name()).isEqualTo(name);
        assertThat(col.type()).isEqualTo(type);
    }

    private void assertColumnHandle(ColumnHandle handle, String name, PangrovaType type) {
        assertThat(handle).isInstanceOf(PaimonColumnHandle.class);
        PaimonColumnHandle col = (PaimonColumnHandle) handle;
        assertThat(col.name()).isEqualTo(name);
        assertThat(col.type()).isEqualTo(type);
    }
}
