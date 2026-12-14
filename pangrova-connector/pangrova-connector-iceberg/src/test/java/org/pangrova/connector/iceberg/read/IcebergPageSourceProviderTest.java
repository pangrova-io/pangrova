package org.pangrova.connector.iceberg.read;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.iceberg.HadoopTestGuard;
import org.pangrova.connector.iceberg.IcebergPageSourceProvider;
import org.pangrova.connector.iceberg.handle.IcebergColumnHandle;
import org.pangrova.connector.iceberg.handle.IcebergDeleteFile;
import org.pangrova.connector.iceberg.handle.IcebergSplit;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;
import org.pangrova.connector.iceberg.write.IcebergDeleteWriter;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.batch.api.page.enums.BatchFormat;
import org.pangrova.batch.codec.ConnectorBinaryPageCodec;
import org.pangrova.batch.api.page.Page;
import org.pangrova.batch.api.page.NativePage;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.connector.api.data.ConnectorPageSource;
import org.pangrova.types.value.TypedRow;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Integration test for IcebergPageSourceProvider using real Parquet files.
 * Validates: Requirement 30.7 — createPageSource produces real data.
 */
class IcebergPageSourceProviderTest {

    @TempDir
    Path warehouse;

    private Catalog catalog;
    private IcebergPageSourceProvider provider;

    private static final ConnectorTransactionHandle TX = new ConnectorTransactionHandle() {};
    private static final DynamicFilter NO_FILTER = DynamicFilter.ALL;
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override
        public java.util.Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return java.util.Optional.empty();
        }

        @Override public String getUser() { return "test"; }
        @Override public Optional<String> getCatalog() { return Optional.of("test"); }
        @Override public Optional<String> getSchema() { return Optional.empty(); }
        @Override public Map<String, String> getProperties() { return Map.of(); }
    };

    private static final Schema TEST_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()),
            Types.NestedField.optional(3, "amount", Types.DoubleType.get()));

    @BeforeEach
    void setUp() {
        HadoopTestGuard.assumeHadoopCompatible();
        catalog = createHadoopCatalog();
        provider = new IcebergPageSourceProvider(catalog);
    }

    @Test
    void readsAllColumnsFromParquetFile() throws IOException {
        Table table = createTableWithData("db", "orders", 3);
        IcebergSplit split = firstSplit(table);
        List<ColumnHandle> allColumns = allColumnHandles();

        List<Page> pages = drainPages("db", "orders", table, split, allColumns);

        long totalRows = pages.stream().mapToLong(Page::getPositionCount).sum();
        assertThat(totalRows).isEqualTo(3);
        assertThat(pages.get(0).columns()).containsExactly("id", "name", "amount");
    }

    @Test
    void appliesColumnProjection() throws IOException {
        Table table = createTableWithData("db", "projected", 5);
        IcebergSplit split = firstSplit(table);
        List<ColumnHandle> projected = List.of(
                new IcebergColumnHandle(1, "id", PangrovaType.BIGINT));

        List<Page> pages = drainPages("db", "projected", table, split, projected);

        long totalRows = pages.stream().mapToLong(Page::getPositionCount).sum();
        assertThat(totalRows).isEqualTo(5);
        assertThat(pages.get(0).columns()).containsExactly("id");
    }

    @Test
    void returnsCorrectValues() throws IOException {
        Table table = createTableWithData("db", "values", 2);
        IcebergSplit split = firstSplit(table);
        List<ColumnHandle> allColumns = allColumnHandles();

        List<Page> pages = drainPages("db", "values", table, split, allColumns);
        List<TypedRow> allRows = flattenRows(pages);

        assertThat(allRows).hasSize(2);
        assertThat(allRows.get(0).getRaw("id")).isEqualTo(0L);
        assertThat(allRows.get(0).getRaw("name")).isEqualTo("row_0");
        assertThat(allRows.get(0).getRaw("amount")).isEqualTo(0.0);
        assertThat(allRows.get(1).getRaw("id")).isEqualTo(1L);
    }

    @Test
    void selectedHistoricalProjectionReadsOriginalDroppedColumn() throws IOException {
        Table table = createTableWithData("db", "historical_projection", 3);
        long originalSnapshot = table.currentSnapshot().snapshotId();
        IcebergSplit split = firstSplit(table);
        table.updateSchema().deleteColumn("name").commit();
        table.refresh();
        assertThat(table.schema().findField(2)).isNull();
        var metadata = new org.pangrova.connector.iceberg.IcebergMetadata(catalog, "test");
        var current = metadata.getTableHandle(SESSION,
                new org.pangrova.connector.api.metadata.table.SchemaTableName("db", "historical_projection"));
        var selected = metadata.bindRead(SESSION, current.withTimeTravelSnapshot(Long.toString(originalSnapshot)));
        var columns = metadata.getColumnHandles(SESSION, selected.handle());
        var projection = List.of(columns.get("name"), columns.get("id"));
        var source = provider.createPageSource(TX, SESSION, split, selected.handle(),
                projection, NO_FILTER);
        var rows = new ArrayList<TypedRow>();
        try {
            while (!source.isFinished()) {
                Page page = source.getNextPage();
                if (page != null) {
                    assertThat(page.columns()).containsExactly("name", "id");
                    rows.addAll(page.rows());
                }
            }
        } finally {
            source.close();
        }
        assertThat(rows).extracting(row -> row.getString("name")).containsExactly("row_0", "row_1", "row_2");
        assertThat(rows).extracting(row -> row.getLong("id")).containsExactly(0L, 1L, 2L);
    }

    @Test
    void selectedParquetRangesRespectAbsolutePositionDeletesWithoutDuplicatingRows() throws IOException {
        createNamespace("db");
        var table = catalog.createTable(TableIdentifier.of("db", "range_rows"), TEST_SCHEMA);
        var output = table.io().newOutputFile(table.location() + "/data/range-data.parquet");
        DataWriter<Record> writer = Parquet.writeData(output).schema(TEST_SCHEMA)
                .createWriterFunc(GenericParquetWriter::create)
                .set(org.apache.iceberg.TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES, "4096")
                .set(org.apache.iceberg.TableProperties.PARQUET_ROW_GROUP_CHECK_MIN_RECORD_COUNT, "20")
                .set(org.apache.iceberg.TableProperties.PARQUET_ROW_GROUP_CHECK_MAX_RECORD_COUNT, "100")
                .set(org.apache.iceberg.TableProperties.PARQUET_ROW_GROUP_SIZE_TRACK_UNCOMPRESSED, "true")
                .withSpec(table.spec()).build();
        int rowCount = 3072;
        try (writer) {
            for (int i = 0; i < rowCount; i++) {
                var row = GenericRecord.create(TEST_SCHEMA);
                row.setField("id", (long) i);
                row.setField("name", "payload-" + i + "-" + "content".repeat(30));
                row.setField("amount", (double) i);
                writer.write(row);
            }
        }
        var data = writer.toDataFile();
        assertThat(data.splitOffsets()).hasSizeGreaterThan(2);
        table.newAppend().appendFile(data).commit();
        var delete = IcebergDeleteWriter.buildPositionDeleteFile(table, data.path().toString(),
                List.of(0L, (long) rowCount - 1));
        table.newRowDelta().addDeletes(delete).commit();
        table.refresh();
        var task = table.newScan().planFiles().iterator().next();
        var committedDelete = task.deletes().get(0);
        var descriptor = new IcebergDeleteFile(committedDelete.path().toString(), "POSITION", List.of(),
                committedDelete.recordCount(), committedDelete.dataSequenceNumber(), "", List.of());
        var original = IcebergSplit.builder(data.path().toString(), 0, data.fileSizeInBytes(), "PARQUET")
                .tableName("db.range_rows").snapshotId(table.currentSnapshot().snapshotId())
                .deleteFiles(List.of(descriptor)).build();
        var offsets = data.splitOffsets();
        long boundary = offsets.get(offsets.size() / 2);
        var ranges = List.of(original.withRange(0, boundary),
                original.withRange(boundary, data.fileSizeInBytes() - boundary));
        var expected = java.util.stream.LongStream.range(1, rowCount - 1).boxed().toList();
        var observed = new ArrayList<Long>();
        int count = 0;
        for (var range : ranges) {
            var rows = flattenRows(drainPages("db", "range_rows", table, range,
                    List.of(allColumnHandles().get(0))));
            assertThat(rows).isNotEmpty().hasSizeLessThan(rowCount - 2);
            observed.addAll(rows.stream().map(row -> row.getLong("id")).toList());
            var countPages = drainPages("db", "range_rows", table, range, List.of());
            assertThat(countPages).allSatisfy(page -> assertThat(page.columns()).isEmpty());
            count += countPages.stream().mapToInt(Page::getPositionCount).sum();
        }
        assertThat(observed).containsExactlyElementsOf(expected);
        assertThat(count).isEqualTo(rowCount - 2);
    }

    @Test
    void emptyProjectionCountsRowsWithoutConsumingUnsupportedNativePage() throws IOException {
        var table = createTableWithData("db", "count_only", 5);
        var split = firstSplit(table);
        var handle = IcebergTableHandleFactory.fromTable("db", "count_only", table);
        var source = provider.createPageSource(TX, SESSION, split, handle, List.of(), NO_FILTER);
        int count = 0;
        try {
            assertThat(source.getNextNativePage()).isNull();
            assertThat(source.preferredFormat()).isEqualTo(org.pangrova.connector.api.enums.PageOutputFormat.ROW);
            assertThat(source.isFinished()).isFalse();
            while (!source.isFinished()) {
                var page = source.getNextPage();
                if (page == null) continue;
                assertThat(page.columns()).isEmpty();
                count += page.getPositionCount();
            }
        } finally {
            source.close();
        }
        assertThat(count).isEqualTo(5);
    }

    @Test
    void selectedOrcReadsHistoricalProjectionAndActualPositionDeletes() throws IOException {
        createNamespace("db");
        var table = catalog.createTable(TableIdentifier.of("db", "orc_rows"), TEST_SCHEMA);
        var output = table.io().newOutputFile(table.location() + "/data/selected.orc");
        DataWriter<Record> writer = org.apache.iceberg.orc.ORC.writeData(output).schema(TEST_SCHEMA)
                .createWriterFunc(org.apache.iceberg.data.orc.GenericOrcWriter::buildWriter)
                .withSpec(table.spec()).build();
        try (writer) {
            for (long id = 0; id < 4; id++) {
                var row = GenericRecord.create(TEST_SCHEMA);
                row.setField("id", id);
                row.setField("name", "orc-" + id);
                row.setField("amount", (double) id);
                writer.write(row);
            }
        }
        var data = writer.toDataFile();
        table.newAppend().appendFile(data).commit();
        var delete = IcebergDeleteWriter.buildPositionDeleteFile(table, data.path().toString(), List.of(1L));
        table.newRowDelta().addDeletes(delete).commit();
        table.refresh();
        long snapshot = table.currentSnapshot().snapshotId();
        var task = table.newScan().planFiles().iterator().next();
        var actualDelete = task.deletes().get(0);
        assertThat(task.file().format()).isEqualTo(org.apache.iceberg.FileFormat.ORC);
        var split = IcebergSplit.builder(task.file().path().toString(), task.start(), task.length(), "ORC")
                .tableName("db.orc_rows").snapshotId(snapshot)
                .deleteFiles(List.of(new IcebergDeleteFile(actualDelete.path().toString(), "POSITION", List.of(),
                        actualDelete.recordCount(), actualDelete.dataSequenceNumber(), "", List.of()))).build();
        table.updateSchema().deleteColumn("name").commit();
        var metadata = new org.pangrova.connector.iceberg.IcebergMetadata(catalog, "test");
        var current = metadata.getTableHandle(SESSION,
                new org.pangrova.connector.api.metadata.table.SchemaTableName("db", "orc_rows"));
        var selected = metadata.bindRead(SESSION, current.withTimeTravelSnapshot(Long.toString(snapshot)));
        var columns = metadata.getColumnHandles(SESSION, selected.handle());
        var source = provider.createPageSource(TX, SESSION, split, selected.handle(),
                List.of(columns.get("name"), columns.get("id")), NO_FILTER);
        var rows = new ArrayList<TypedRow>();
        try {
            while (!source.isFinished()) {
                var page = source.getNextNativePage();
                if (page == null) continue;
                try (page) {
                    var decoded = ConnectorBinaryPageCodec.toPage(page);
                    assertThat(decoded.columns()).containsExactly("name", "id");
                    rows.addAll(decoded.rows());
                }
            }
        } finally {
            source.close();
        }
        assertThat(rows).extracting(row -> row.getString("name")).containsExactly("orc-0", "orc-2", "orc-3");
        assertThat(rows).extracting(row -> row.getLong("id")).containsExactly(0L, 2L, 3L);

        var counter = provider.createPageSource(TX, SESSION, split, selected.handle(), List.of(), NO_FILTER);
        int count = 0;
        try {
            assertThat(counter.getNextNativePage()).isNull();
            while (!counter.isFinished()) {
                var page = counter.getNextPage();
                if (page != null) count += page.getPositionCount();
            }
        } finally {
            counter.close();
        }
        assertThat(count).isEqualTo(3);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = org.apache.iceberg.FileFormat.class,
            names = {"PARQUET", "ORC"})
    void selectedRichScalarValuesRemainExactInExistingTypedPage(org.apache.iceberg.FileFormat format)
            throws IOException {
        createNamespace("db");
        String name = "rich_" + format.name().toLowerCase(java.util.Locale.ROOT);
        var schema = new Schema(
                Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "weight", Types.FloatType.get()),
                Types.NestedField.optional(3, "amount", Types.DecimalType.of(10, 2)),
                Types.NestedField.optional(4, "bytes", Types.BinaryType.get()),
                Types.NestedField.optional(5, "event_time", Types.TimestampType.withoutZone()),
                Types.NestedField.optional(6, "day", Types.DateType.get()));
        var table = catalog.createTable(TableIdentifier.of("db", name), schema);
        var output = table.io().newOutputFile(table.location() + "/data/item." + format.name().toLowerCase(
                java.util.Locale.ROOT));
        DataWriter<Record> writer = switch (format) {
            case PARQUET -> Parquet.writeData(output).schema(schema)
                    .createWriterFunc(GenericParquetWriter::create).withSpec(table.spec()).build();
            case ORC -> org.apache.iceberg.orc.ORC.writeData(output).schema(schema)
                    .createWriterFunc(org.apache.iceberg.data.orc.GenericOrcWriter::buildWriter)
                    .withSpec(table.spec()).build();
            default -> throw new AssertionError(format);
        };
        var time = java.time.LocalDateTime.of(2026, 12, 9, 10, 20, 30, 123_456_000);
        var day = java.time.LocalDate.of(2026, 12, 9);
        try (writer) {
            var row = GenericRecord.create(schema);
            row.setField("id", 7L);
            row.setField("weight", 1.25f);
            row.setField("amount", new java.math.BigDecimal("12.34"));
            row.setField("bytes", java.nio.ByteBuffer.wrap(new byte[]{1, 2, 3}));
            row.setField("event_time", time);
            row.setField("day", day);
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
        var split = firstSplit(table);
        var metadata = new org.pangrova.connector.iceberg.IcebergMetadata(catalog, "test");
        var selected = metadata.bindRead(SESSION, metadata.getTableHandle(SESSION,
                new org.pangrova.connector.api.metadata.table.SchemaTableName("db", name)));
        var columns = metadata.getColumnHandles(SESSION, selected.handle());
        var source = provider.createPageSource(TX, SESSION, split, selected.handle(),
                List.of(columns.get("weight"), columns.get("amount"), columns.get("bytes"),
                        columns.get("event_time"), columns.get("day")), NO_FILTER);
        var rows = new ArrayList<TypedRow>();
        try {
            assertThat(source.getNextNativePage()).isNull();
            assertThat(source.preferredFormat()).isEqualTo(org.pangrova.connector.api.enums.PageOutputFormat.ROW);
            assertThat(source.isFinished()).isFalse();
            while (!source.isFinished()) {
                var page = source.getNextPage();
                if (page != null) rows.addAll(page.rows());
            }
        } finally {
            source.close();
        }
        assertThat(rows).singleElement().satisfies(row -> {
            assertThat(row.getRaw("weight")).isEqualTo(1.25f);
            assertThat(row.getRaw("amount")).isEqualTo(new java.math.BigDecimal("12.34"));
            assertThat((byte[]) row.getRaw("bytes")).containsExactly((byte) 1, (byte) 2, (byte) 3);
            assertThat(row.getTimestamp("event_time")).isEqualTo(time);
            assertThat(row.getRaw("day")).isEqualTo(day);
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = org.apache.iceberg.FileFormat.class,
            names = {"PARQUET", "ORC"})
    void selectedNestedValuesAreDetachedIntoTypedRows(org.apache.iceberg.FileFormat format) throws IOException {
        createNamespace("db");
        String name = "nested_" + format.name().toLowerCase(java.util.Locale.ROOT);
        var child = Types.StructType.of(
                Types.NestedField.optional(3, "label", Types.StringType.get()),
                Types.NestedField.optional(4, "payload", Types.BinaryType.get()));
        var element = Types.StructType.of(
                Types.NestedField.optional(7, "name", Types.StringType.get()),
                Types.NestedField.optional(8, "score", Types.IntegerType.get()));
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "detail", child),
                Types.NestedField.optional(5, "items", Types.ListType.ofOptional(6, element)),
                Types.NestedField.optional(9, "media", Types.MapType.ofOptional(10, 11,
                        Types.StringType.get(), Types.BinaryType.get())));
        var table = catalog.createTable(TableIdentifier.of("db", name), schema);
        var writerSchema = table.schema();
        var output = table.io().newOutputFile(table.location() + "/data/item." + format.name().toLowerCase(
                java.util.Locale.ROOT));
        DataWriter<Record> writer = switch (format) {
            case PARQUET -> Parquet.writeData(output).schema(writerSchema)
                    .createWriterFunc(GenericParquetWriter::create).withSpec(table.spec()).build();
            case ORC -> org.apache.iceberg.orc.ORC.writeData(output).schema(writerSchema)
                    .createWriterFunc(org.apache.iceberg.data.orc.GenericOrcWriter::buildWriter)
                    .withSpec(table.spec()).build();
            default -> throw new AssertionError(format);
        };
        try (writer) {
            var row = GenericRecord.create(writerSchema);
            row.setField("id", 7L);
            var detail = GenericRecord.create(writerSchema.findField("detail").type().asStructType());
            detail.setField("label", "rgb");
            detail.setField("payload", java.nio.ByteBuffer.wrap(new byte[]{1, 2, 3}));
            row.setField("detail", detail);
            var item = GenericRecord.create(writerSchema.findField("items").type().asListType().elementType().asStructType());
            item.setField("name", "frame");
            item.setField("score", 42);
            row.setField("items", java.util.Arrays.asList(item, null));
            var media = new java.util.LinkedHashMap<String, java.nio.ByteBuffer>();
            media.put("depth", java.nio.ByteBuffer.wrap(new byte[]{4, 5}));
            media.put("missing", null);
            row.setField("media", media);
            writer.write(row);
            var second = GenericRecord.create(writerSchema);
            second.setField("id", 9L);
            writer.write(second);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
        var metadata = new org.pangrova.connector.iceberg.IcebergMetadata(catalog, "test");
        var selected = metadata.bindRead(SESSION, metadata.getTableHandle(SESSION,
                new org.pangrova.connector.api.metadata.table.SchemaTableName("db", name)));
        var columns = metadata.getColumnHandles(SESSION, selected.handle());
        var source = provider.createPageSource(TX, SESSION, firstSplit(table), selected.handle(),
                List.of(columns.get("media"), columns.get("detail"), columns.get("items"), columns.get("id")), NO_FILTER);
        var rows = new ArrayList<TypedRow>();
        try {
            assertThat(source.preferredFormat()).isEqualTo(org.pangrova.connector.api.enums.PageOutputFormat.ROW);
            assertThat(source.getNextNativePage()).isNull();
            while (!source.isFinished()) {
                var page = source.getNextPage();
                if (page != null) rows.addAll(page.rows());
            }
        } finally {
            source.close();
        }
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
        assertThat(media.entries().get("missing")).isNull();
        assertThat(rows.get(1).getLong("id")).isEqualTo(9L);
        assertThat(rows.get(1).getRaw("detail")).isNull();
        assertThat(rows.get(1).getRaw("items")).isNull();
        assertThat(rows.get(1).getRaw("media")).isNull();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = org.apache.iceberg.FileFormat.class,
            names = {"PARQUET", "ORC"})
    void selectedZonedTimestampRetainsUtcInstantInExistingTypedPage(org.apache.iceberg.FileFormat format)
            throws IOException {
        createNamespace("db");
        String name = "zoned_" + format.name().toLowerCase(java.util.Locale.ROOT);
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "event_time", Types.TimestampType.withZone()),
                Types.NestedField.optional(3, "wall_time", Types.TimestampType.withoutZone()));
        var table = catalog.createTable(TableIdentifier.of("db", name), schema);
        var output = table.io().newOutputFile(table.location() + "/data/item." + format.name().toLowerCase(
                java.util.Locale.ROOT));
        DataWriter<Record> writer = switch (format) {
            case PARQUET -> Parquet.writeData(output).schema(table.schema())
                    .createWriterFunc(GenericParquetWriter::create).withSpec(table.spec()).build();
            case ORC -> org.apache.iceberg.orc.ORC.writeData(output).schema(table.schema())
                    .createWriterFunc(org.apache.iceberg.data.orc.GenericOrcWriter::buildWriter)
                    .withSpec(table.spec()).build();
            default -> throw new AssertionError(format);
        };
        var wall = java.time.LocalDateTime.of(2026, 12, 9, 4, 5, 6, 123_456_000);
        var zoned = wall.atOffset(java.time.ZoneOffset.ofHours(8));
        try (writer) {
            var row = GenericRecord.create(table.schema());
            row.setField("id", 7L);
            row.setField("event_time", zoned);
            row.setField("wall_time", wall);
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
        var metadata = new org.pangrova.connector.iceberg.IcebergMetadata(catalog, "test");
        var selected = metadata.bindRead(SESSION, metadata.getTableHandle(SESSION,
                new org.pangrova.connector.api.metadata.table.SchemaTableName("db", name)));
        var columns = metadata.getColumnHandles(SESSION, selected.handle());
        var source = provider.createPageSource(TX, SESSION, firstSplit(table), selected.handle(),
                List.of(columns.get("event_time"), columns.get("wall_time")), NO_FILTER);
        try {
            assertThat(source.preferredFormat()).isEqualTo(org.pangrova.connector.api.enums.PageOutputFormat.ROW);
            assertThat(source.getNextNativePage()).isNull();
            assertThat(source.getNextPage().rows()).singleElement().satisfies(row -> {
                assertThat(row.getTimestamp("event_time")).isEqualTo(
                        zoned.withOffsetSameInstant(java.time.ZoneOffset.UTC).toLocalDateTime());
                assertThat(row.getTimestamp("wall_time")).isEqualTo(wall);
            });
        } finally {
            source.close();
        }
    }

    @Test
    void singleRowFile() throws IOException {
        Table table = createTableWithData("db", "single", 1);
        IcebergSplit split = firstSplit(table);
        List<ColumnHandle> allColumns = allColumnHandles();

        List<Page> pages = drainPages("db", "single", table, split, allColumns);

        long totalRows = pages.stream().mapToLong(Page::getPositionCount).sum();
        assertThat(totalRows).isEqualTo(1);
    }

    @Test
    void pageSourceIsFinishedAfterDrain() throws IOException {
        Table table = createTableWithData("db", "finished", 1);
        IcebergSplit split = firstSplit(table);
        List<ColumnHandle> allColumns = allColumnHandles();
        IcebergTableHandle handle = IcebergTableHandleFactory.fromTable("db", "finished", table);

        ConnectorPageSource source = provider.createPageSource(
                TX, SESSION, split, handle, allColumns, NO_FILTER);

        while (!source.isFinished()) {
            source.getNextPage();
        }
        assertThat(source.isFinished()).isTrue();
        source.close();
    }

    @Test
    void nativePageContainsCorrectRowData() throws IOException {
        Table table = createTableWithData("db", "native_page", 3);
        IcebergSplit split = firstSplit(table);
        List<ColumnHandle> allColumns = allColumnHandles();
        IcebergTableHandle handle = IcebergTableHandleFactory.fromTable("db", "native_page", table);

        ConnectorPageSource source = provider.createPageSource(
                TX, SESSION, split, handle, allColumns, NO_FILTER);

        List<NativePage> nativePages = new ArrayList<>();
        while (!source.isFinished()) {
            NativePage page = source.getNextNativePage();
            if (page != null) {
                nativePages.add(page);
            }
        }
        source.close();

        assertThat(nativePages).isNotEmpty();
        NativePage firstPage = nativePages.get(0);
        assertThat(firstPage.format()).isEqualTo(BatchFormat.CUSTOM_BINARY);
        assertThat(firstPage.serializedBatch()).isNotEmpty();
        assertThat(firstPage.serializedBatch().length).isGreaterThan(0);

        Page deserialized = ConnectorBinaryPageCodec.toPage(firstPage);
        assertThat(deserialized.getPositionCount()).isGreaterThan(0);
        assertThat(deserialized.columns()).containsExactly("id", "name", "amount");

        List<TypedRow> allRows = nativePages.stream()
                .map(ConnectorBinaryPageCodec::toPage)
                .flatMap(p -> p.rows().stream())
                .toList();
        assertThat(allRows).hasSize(3);
        assertThat(allRows.get(0).getRaw("id")).isEqualTo(0L);
        assertThat(allRows.get(0).getRaw("name")).isEqualTo("row_0");
        assertThat(allRows.get(0).getRaw("amount")).isEqualTo(0.0);
        assertThat(allRows.get(1).getRaw("id")).isEqualTo(1L);
        assertThat(allRows.get(2).getRaw("id")).isEqualTo(2L);
    }

    @Test
    void equalityDeleteFailsClosedInsteadOfReturningDeletedRows() throws IOException {
        Table table = createTableWithData("db", "equality_delete", 3);
        FileScanTask dataTask = table.newScan().planFiles().iterator().next();

        Schema deleteSchema = new Schema(table.schema().findField("id"));
        GenericRecord deletedRow = GenericRecord.create(deleteSchema);
        deletedRow.setField("id", 1L);
        DeleteFile equalityDelete = IcebergDeleteWriter.buildEqualityDeleteFile(
                table,
                new int[] {table.schema().findField("id").fieldId()},
                deleteSchema,
                List.of(deletedRow));
        table.newRowDelta().addDeletes(equalityDelete).commit();
        table.refresh();

        DeleteFile committedDelete = table.newScan().planFiles().iterator().next()
                .deletes().get(0);
        IcebergDeleteFile descriptor = new IcebergDeleteFile(
                committedDelete.path().toString(),
                "EQUALITY",
                List.of("id"),
                committedDelete.recordCount(),
                committedDelete.dataSequenceNumber(), "", List.of());
        IcebergSplit split = IcebergSplit.builder(
                        dataTask.file().path().toString(),
                        dataTask.start(),
                        dataTask.length(),
                        "PARQUET")
                .tableName("db.equality_delete")
                .snapshotId(table.currentSnapshot().snapshotId())
                .deleteFiles(List.of(descriptor))
                .build();
        IcebergTableHandle handle =
                IcebergTableHandleFactory.fromTable("db", "equality_delete", table);

        assertThatThrownBy(() -> provider.createPageSource(
                TX, SESSION, split, handle, allColumnHandles(), NO_FILTER))
                .isInstanceOfSatisfying(ConnectorException.class, error -> {
                    assertThat(error.getErrorCode())
                            .isEqualTo(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION);
                    assertThat(error.getMessage())
                            .contains("equality deletes")
                            .contains("db.equality_delete")
                            .contains(descriptor.filePath());
                });
    }

    // -- helpers --

    private List<Page> drainPages(String namespace, String tableName, Table table, IcebergSplit split, List<ColumnHandle> columns) {
        IcebergTableHandle handle = IcebergTableHandleFactory.fromTable(namespace, tableName, table);
        ConnectorPageSource source = provider.createPageSource(
                TX, SESSION, split, handle, columns, NO_FILTER);
        List<Page> pages = new ArrayList<>();
        while (!source.isFinished()) {
            Page page = source.getNextPage();
            if (page != null) {
                pages.add(page);
            }
        }
        source.close();
        return pages;
    }

    private List<TypedRow> flattenRows(List<Page> pages) {
        return pages.stream()
                .flatMap(p -> p.rows().stream())
                .toList();
    }

    private Table createTableWithData(String ns, String tableName, int rowCount)
            throws IOException {
        createNamespace(ns);
        TableIdentifier id = TableIdentifier.of(ns, tableName);
        Table table = catalog.createTable(id, TEST_SCHEMA);
        if (rowCount > 0) {
            writeParquetData(table, rowCount);
        }
        return table;
    }

    private void writeParquetData(Table table, int rowCount) throws IOException {
        String dataPath = table.location() + "/data/test-data.parquet";
        OutputFile outputFile = table.io().newOutputFile(dataPath);

        DataWriter<Record> writer = Parquet.writeData(outputFile)
                .schema(TEST_SCHEMA)
                .createWriterFunc(GenericParquetWriter::create)
                .overwrite()
                .withSpec(org.apache.iceberg.PartitionSpec.unpartitioned())
                .build();

        try (writer) {
            for (int i = 0; i < rowCount; i++) {
                GenericRecord record = GenericRecord.create(TEST_SCHEMA);
                record.setField("id", (long) i);
                record.setField("name", "row_" + i);
                record.setField("amount", (double) i);
                writer.write(record);
            }
        }

        DataFile dataFile = writer.toDataFile();
        table.newAppend().appendFile(dataFile).commit();
    }

    private IcebergSplit firstSplit(Table table) {
        FileScanTask task = table.newScan().planFiles().iterator().next();
        return IcebergSplit.builder(
                        task.file().path().toString(),
                        task.start(),
                        task.length(),
                        task.file().format().name())
                .build();
    }

    private List<ColumnHandle> allColumnHandles() {
        return List.of(
                new IcebergColumnHandle(1, "id", PangrovaType.BIGINT),
                new IcebergColumnHandle(2, "name", PangrovaType.VARCHAR),
                new IcebergColumnHandle(3, "amount", PangrovaType.DOUBLE));
    }

    private Catalog createHadoopCatalog() {
        Map<String, String> props = Map.of(
                "type", "hadoop",
                "warehouse", warehouse.toString());
        return org.apache.iceberg.CatalogUtil.buildIcebergCatalog(
                "test", props, new org.apache.hadoop.conf.Configuration());
    }

    private void createNamespace(String name) {
        if (catalog instanceof SupportsNamespaces nsCatalog) {
            try {
                nsCatalog.createNamespace(Namespace.of(name));
            } catch (org.apache.iceberg.exceptions.AlreadyExistsException ignored) {
            }
        }
    }
}
