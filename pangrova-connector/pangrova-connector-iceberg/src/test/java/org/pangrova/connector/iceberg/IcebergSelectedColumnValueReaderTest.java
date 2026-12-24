package org.pangrova.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Schema;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.index.ColumnValueReader.RowCursor;
import org.pangrova.connector.iceberg.fs.IcebergSnapshotColumnValueReader;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergSelectedColumnValueReaderTest {
    @TempDir Path warehouse;

    @Test
    void selectedReaderDoesNotEnumerateTablesWhenReadingTargetFile() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        Namespace namespace = Namespace.of("db");
        TableIdentifier vanished = TableIdentifier.of(namespace, "retired");
        TableIdentifier shorter = TableIdentifier.of(namespace, "orders");
        TableIdentifier target = TableIdentifier.of(namespace, "orders_archive");
        Schema unrelated = new Schema(Types.NestedField.required(1, "different_column", Types.LongType.get()));
        Schema targetSchema = new Schema(Types.NestedField.required(3, "id", Types.LongType.get()));

        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString()) {
            @Override
            public List<TableIdentifier> listTables(Namespace listedNamespace) {
                throw new AssertionError("Selected scalar reads must not enumerate catalog tables");
            }
        }) {
            catalog.createNamespace(namespace);
            catalog.createTable(vanished, unrelated);
            catalog.createTable(shorter, unrelated);
            var table = catalog.createTable(target, targetSchema);
            Schema schema = table.schema();
            assertThat(catalog.dropTable(vanished, false)).isTrue();
            String path = table.location() + "/data/orders.parquet";
            try (var appender = Parquet.write(table.io().newOutputFile(path))
                    .schema(schema).createWriterFunc(GenericParquetWriter::create).build()) {
                GenericRecord record = GenericRecord.create(schema);
                record.setField("id", 17L);
                appender.add(record);
            }

            var file = DataFiles.builder(table.spec()).withPath(path).withFormat("parquet")
                    .withRecordCount(1).withFileSizeInBytes(table.io().newInputFile(path).getLength()).build();
            table.newAppend().appendFile(file).commit();
            var metadata = new IcebergMetadata(catalog, "cat");
            var source = metadata.bindRead(null, metadata.getPhysicalTableHandle(null,
                    new SchemaTableName("db", "orders_archive")));
            var support = metadata.getScopedIndexSupport(IcebergIndexTestSessions.scoped("cat", "db")).orElseThrow();
            assertThat(support.selectedScalarFiles(source)).hasValue(List.of(facts(file)));
            assertThatThrownBy(() -> metadata.getScopedIndexSupport(null)).isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> metadata.getScopedIndexSupport(IcebergIndexTestSessions.scoped("other", "db")))
                    .isInstanceOf(SecurityException.class);
            var otherSchema = metadata.getScopedIndexSupport(IcebergIndexTestSessions.scoped("cat", "other"))
                    .orElseThrow();
            assertThatThrownBy(() -> otherSchema.selectedScalarFiles(source)).isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> support.getSnapshotAwareMetadata("other", "orders_archive"))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> support.listDataFiles("other", "db", "orders_archive"))
                    .isInstanceOf(SecurityException.class);
            verifyScopedPin(support, source);
            try (var reader = support.getColumnValueReader(source, List.of(facts(file))).orElseThrow();
                    var rows = reader.readColumns(path, List.of("id"))) {
                assertThat(rows.next()).containsExactly(17L);
                assertThat(rows.hasNext()).isFalse();
            }
        }
    }

    private static void verifyScopedPin(org.pangrova.connector.api.metadata.ConnectorIndexCapabilities support,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection source) {
        var pins = support.getSnapshotPinProvider().orElseThrow();
        String snapshot = Long.toString(source.snapshotId().orElseThrow());
        String table = "orders_archive";
        var owner = new org.pangrova.connector.api.index.SnapshotPinOwner("scoped-index", 0, "attempt");
        assertThatThrownBy(() -> pins.pinSnapshot("other", "db", table, snapshot, owner))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> pins.pinSnapshot("cat", "other", table, snapshot, owner))
                .isInstanceOf(SecurityException.class);
        assertThat(pins.getSnapshotPinsForIndex("cat", "db", table, owner.indexId())).isEmpty();
        pins.pinSnapshot("cat", "db", table, snapshot, owner);
        try {
            pins.validateSnapshotPin("cat", "db", table, snapshot, owner);
            assertThatThrownBy(() -> pins.unpinSnapshot("other", "db", table, snapshot, owner))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> pins.validateSnapshotPin("cat", "other", table, snapshot, owner))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> pins.getPinnedSnapshots("other", "db", table))
                    .isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> pins.getSnapshotPinsForIndex("cat", "other", table, owner.indexId()))
                    .isInstanceOf(SecurityException.class);
            pins.validateSnapshotPin("cat", "db", table, snapshot, owner);
        } finally {
            pins.unpinSnapshot("cat", "db", table, snapshot, owner);
        }
    }

    @Test
    void projectsCompositeScalarKeysInDeclaredOrderIncludingNestedNulls() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        Namespace namespace = Namespace.of("db");
        var nested = Types.StructType.of(Types.NestedField.optional(4, "rank", Types.IntegerType.get()));
        var definition = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "category", Types.StringType.get()),
                Types.NestedField.optional(3, "detail", nested));
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(namespace);
            var table = catalog.createTable(TableIdentifier.of(namespace, "items"), definition);
            var schema = table.schema();
            String path = table.location() + "/data/items.parquet";
            try (var appender = Parquet.write(table.io().newOutputFile(path))
                    .schema(schema).createWriterFunc(GenericParquetWriter::create).build()) {
                var row = GenericRecord.create(schema);
                row.setField("id", 17L);
                row.setField("category", "west");
                appender.add(row);
                var rank = GenericRecord.create(schema.findType("detail").asStructType());
                rank.setField("rank", 5);
                row.setField("detail", rank);
                appender.add(row);
            }
            var file = DataFiles.builder(table.spec()).withPath(path).withFormat("parquet")
                    .withRecordCount(2).withFileSizeInBytes(table.io().newInputFile(path).getLength()).build();
            table.newAppend().appendFile(file).commit();
            var metadata = new IcebergMetadata(catalog, "cat");
            var source = metadata.bindRead(null, metadata.getPhysicalTableHandle(null,
                    new SchemaTableName("db", "items")));
            var support = metadata.getScopedIndexSupport(IcebergIndexTestSessions.scoped("cat", "db")).orElseThrow();
            assertThat(support.selectedScalarFiles(source)).hasValue(List.of(facts(file)));
            try (var reader = support.getColumnValueReader(source, List.of(facts(file))).orElseThrow()) {
                try (var rows = reader.readColumns(path, List.of("category", "detail.rank", "id"))) {
                    assertThat(rows.next()).containsExactly("west", null, 17L);
                    assertThat(rows.next()).containsExactly("west", 5, 17L);
                    assertThat(rows.hasNext()).isFalse();
                }
                org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> reader.readColumns(path, List.of("id", "missing")))
                        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("missing");
            }
        }
    }

    @Test
    void selectedReaderUsesHistoricalFieldIdsAndRejectsFilesOutsideItsManifest() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        Namespace namespace = Namespace.of("db");
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(namespace);
            var table = catalog.createTable(TableIdentifier.of(namespace, "history"), new Schema(
                    Types.NestedField.required(1, "id", Types.IntegerType.get()),
                    Types.NestedField.optional(2, "value", Types.IntegerType.get())));
            var oldFile = historyFile(table, "old", 17);
            table.newAppend().appendFile(oldFile).commit();
            String oldSnapshot = Long.toString(table.currentSnapshot().snapshotId());
            var metadata = new IcebergMetadata(catalog, "cat");
            var name = new SchemaTableName("db", "history");
            var oldSelection = metadata.bindRead(null, metadata.getPhysicalTableHandle(null, name));
            int oldField = table.schema().findField("value").fieldId();
            table.updateSchema().deleteColumn("value").commit();
            table.updateSchema().addColumn("value", Types.IntegerType.get()).commit();
            assertThat(table.schema().findField("value").fieldId()).isNotEqualTo(oldField);
            var currentFile = historyFile(table, "current", 42);
            var sibling = historyFile(table, "sibling", 43);
            table.newOverwrite().deleteFile(oldFile).addFile(currentFile).addFile(sibling).commit();
            // A physically valid Parquet object under the table directory is not
            // sufficient evidence: only the selected manifest may authorize it.
            var unselected = historyFile(table, "unselected", 99);

            var current = metadata.getPhysicalTableHandle(null, name);
            var historical = metadata.bindRead(null, current.withTimeTravelSnapshot(oldSnapshot));
            var latest = metadata.bindRead(null, current);
            var support = metadata.getScopedIndexSupport(IcebergIndexTestSessions.scoped("cat", "db")).orElseThrow();
            assertThat(historical.schemaIdentity()).isPresent();
            try (var selected = support.getColumnValueReader(historical, List.of(facts(oldFile))).orElseThrow();
                 var captured = support.getColumnValueReader(oldSelection, List.of(facts(oldFile))).orElseThrow();
                 var latestReader = support.getColumnValueReader(latest, List.of(facts(currentFile))).orElseThrow()) {
                assertThat(values(selected.readColumns(oldFile.location(), List.of("value", "id"))))
                        .containsExactly(List.of(17, 17));
                assertThat(values(captured.readColumns(oldFile.location(), List.of("value"))))
                        .containsExactly(List.of(17));
                assertThat(values(latestReader.readColumns(currentFile.location(), List.of("value"))))
                        .containsExactly(List.of(42));
                assertThatThrownBy(() -> selected.readColumns(currentFile.location(), List.of("value")))
                        .isInstanceOf(IOException.class);
                assertThatThrownBy(() -> latestReader.readColumns(oldFile.location(), List.of("value")))
                        .isInstanceOf(IOException.class);
                assertThatThrownBy(() -> latestReader.readColumns(unselected.location(), List.of("value")))
                        .isInstanceOf(IOException.class);
                assertThatThrownBy(() -> latestReader.readColumns(sibling.location(), List.of("value")))
                        .isInstanceOf(IOException.class);
            }
            assertThatThrownBy(() -> support.getColumnValueReader(latest, List.of(facts(oldFile))))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> support.getColumnValueReader(latest, List.of(facts(currentFile), facts(currentFile))))
                    .isInstanceOf(IllegalStateException.class);
            var wrong = new SnapshotDataFile(currentFile.location(), currentFile.recordCount() + 1,
                    currentFile.fileSizeInBytes(), "parquet");
            assertThatThrownBy(() -> support.getColumnValueReader(latest, List.of(wrong)))
                    .isInstanceOf(IllegalArgumentException.class);
            // Exact file facts alone cannot admit a physically present object
            // that the selected manifest never published.
            assertThatThrownBy(() -> support.getColumnValueReader(latest, List.of(facts(unselected))))
                    .isInstanceOf(IllegalArgumentException.class);
            // Empty requested subsets also cannot read files from the selected manifest.
            try (var empty = support.getColumnValueReader(latest, List.of()).orElseThrow()) {
                assertThatThrownBy(() -> empty.readColumns(currentFile.location(), List.of("value")))
                        .isInstanceOf(IOException.class);
            }
        }
    }

    @Test
    void partialCursorCloseReleasesActualParquetStreamsAndAllowsAnotherSelectedRead() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "cursor_rows"),
                    new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
            String path = table.location() + "/data/cursor_rows.parquet";
            try (var appender = Parquet.write(table.io().newOutputFile(path)).schema(table.schema())
                    .set(TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES, "1")
                    .set(TableProperties.PARQUET_ROW_GROUP_CHECK_MIN_RECORD_COUNT, "1")
                    .set(TableProperties.PARQUET_ROW_GROUP_CHECK_MAX_RECORD_COUNT, "1")
                    .createWriterFunc(GenericParquetWriter::create).build()) {
                for (long i = 0; i < 128; i++) {
                    var row = GenericRecord.create(table.schema());
                    row.setField("id", i);
                    appender.add(row);
                }
            }
            try (var physical = org.apache.parquet.hadoop.ParquetFileReader.open(
                    org.apache.parquet.hadoop.util.HadoopInputFile.fromPath(
                            new org.apache.hadoop.fs.Path(path), new Configuration()))) {
                assertThat(physical.getFooter().getBlocks()).hasSizeGreaterThan(1);
            }
            var file = DataFiles.builder(table.spec()).withPath(path).withFormat("parquet")
                    .withRecordCount(128).withFileSizeInBytes(table.io().newInputFile(path).getLength()).build();
            table.newAppend().appendFile(file).commit();
            var metadata = new IcebergMetadata(catalog, "cat");
            var selected = metadata.bindRead(null, metadata.getPhysicalTableHandle(null,
                    new SchemaTableName("db", "cursor_rows")));
            assertThat(metadata
                    .getScopedIndexSupport(IcebergIndexTestSessions.scoped("cat", "db"))
                    .orElseThrow().selectedScalarFiles(selected))
                    .hasValue(List.of(facts(file)));
            var io = new TrackingFileIO(table.io());
            try (var reader = new IcebergSnapshotColumnValueReader(io, table.schema(), Map.of(path, facts(file)))) {
                try (var rows = reader.readColumns(path, List.of("id"))) {
                    assertThat(rows.next()).containsExactly(0L);
                    // The pinned SDK may have already closed its underlying stream
                    // while retaining the iterable/decoder. Observe real I/O,
                    // not a required file-descriptor implementation detail.
                    assertThat(io.open.get()).isPositive();
                    assertThat(rows.isDrained()).isFalse();
                    rows.close();
                    assertThat(rows.isDrained()).isTrue();
                    assertThat(io.closed.get()).isEqualTo(io.open.get());
                    assertThat(rows.hasNext()).isFalse();
                    assertThatThrownBy(rows::next).isInstanceOf(java.util.NoSuchElementException.class);
                }
                assertThat(io.closed.get()).isEqualTo(io.open.get());
                int firstRead = io.open.get();
                assertThat(values(reader.readColumns(path, List.of("id"))))
                        .containsExactlyElementsOf(LongStream.range(0, 128)
                                .mapToObj(i -> List.<Comparable<?>>of(i)).toList());
                assertThat(io.open.get()).isGreaterThan(firstRead);
                assertThat(io.closed.get()).isEqualTo(io.open.get());
            }
        }
    }

    /** Observes actual SDK input stream ownership while preserving all reads and seeks. */
    private static final class TrackingFileIO implements FileIO {
        private final FileIO delegate;
        private final AtomicInteger open = new AtomicInteger();
        private final AtomicInteger closed = new AtomicInteger();

        TrackingFileIO(FileIO delegate) { this.delegate = delegate; }

        @Override public InputFile newInputFile(String path) {
            var file = delegate.newInputFile(path);
            return new InputFile() {
                @Override public long getLength() { return file.getLength(); }
                @Override public String location() { return file.location(); }
                @Override public boolean exists() { return file.exists(); }
                @Override public SeekableInputStream newStream() {
                    var stream = file.newStream();
                    open.incrementAndGet();
                    return new SeekableInputStream() {
                        private boolean released;
                        @Override public long getPos() throws IOException { return stream.getPos(); }
                        @Override public void seek(long position) throws IOException { stream.seek(position); }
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
            };
        }

        @Override public OutputFile newOutputFile(String path) {
            throw new UnsupportedOperationException("Read-only fixture");
        }
        @Override public void deleteFile(String path) {
            throw new UnsupportedOperationException("Read-only fixture");
        }
    }

    private static SnapshotDataFile facts(DataFile file) {
        return new SnapshotDataFile(file.location(), file.recordCount(), file.fileSizeInBytes(), "parquet");
    }

    private static List<List<Comparable<?>>> values(RowCursor rows) throws IOException {
        try (rows) {
            var values = new java.util.ArrayList<List<Comparable<?>>>();
            rows.forEachRemaining(values::add);
            return values;
        }
    }

    private static DataFile historyFile(Table table, String name, int value) throws IOException {
        var path = table.location() + "/data/" + name + ".parquet";
        var row = GenericRecord.create(table.schema());
        row.setField("id", value);
        row.setField("value", value);
        try (var writer = Parquet.write(table.io().newOutputFile(path)).schema(table.schema())
                .createWriterFunc(GenericParquetWriter::create).build()) {
            writer.add(row);
        }
        return DataFiles.builder(table.spec()).withPath(path).withFormat("parquet").withRecordCount(1)
                .withFileSizeInBytes(table.io().newInputFile(path).getLength()).build();
    }
}
