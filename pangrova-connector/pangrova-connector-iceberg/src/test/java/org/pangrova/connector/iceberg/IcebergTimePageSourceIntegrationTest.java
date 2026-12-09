package org.pangrova.connector.iceberg;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.batch.api.page.Page;
import org.pangrova.batch.arrow.ColumnarBatch;
import org.pangrova.connector.api.data.ColumnarPageSink;
import org.pangrova.connector.api.enums.PageOutputFormat;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.iceberg.read.IcebergExpressionToSubstrait;
import org.pangrova.connector.iceberg.write.IcebergPageSinkProvider;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.value.ColumnValue;
import org.pangrova.types.value.TypedRow;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.LocalTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Executes the ordinary selected Iceberg SDK PageSource, not a hand-built scalar conversion fixture. */
class IcebergTimePageSourceIntegrationTest {
    private static final TableIdentifier TABLE = TableIdentifier.of("db", "typed_time");
    private static final SchemaTableName NAME = new SchemaTableName("db", "typed_time");
    private static final Schema INITIAL = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    private static final LocalTime DEFAULT = LocalTime.of(23, 59, 59, 123_456_000);
    private static final LocalTime ROW_TIME = LocalTime.of(4, 5, 6, 456_789_000);
    private static final LocalTime ARROW_TIME = LocalTime.of(0, 0, 0, 123_456_000);
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("metadata"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
    };

    @TempDir Path warehouse;

    @Test
    void ordinaryPageSourceReadsTimeDefaultsAndPhysicalArrowAndRowValues() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        var configuration = new Configuration();
        configuration.set("fs.file.impl", org.apache.hadoop.fs.RawLocalFileSystem.class.getName());
        verify(() -> new HadoopCatalog(configuration, warehouse.toString()));
    }

    static <C extends Catalog & SupportsNamespaces & AutoCloseable> void verify(Supplier<C> catalogs)
            throws Exception {
        try (var catalog = catalogs.get()) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TABLE, INITIAL, PartitionSpec.unpartitioned(), Map.of("format-version", "3"));
            var metadata = new IcebergMetadata(catalog, "metadata");
            var initial = metadata.beginInsert(SESSION, metadata.getTableHandle(SESSION, NAME));
            try (var sink = new IcebergPageSinkProvider(catalog).createPageSink(null, SESSION, initial)) {
                sink.appendPage(new Page(List.of("id"), List.of(TypedRow.builder().putLong("id", 1L).build())));
                commit(table, sink.finishWithMetadata());
            }
            metadata.addColumn(SESSION, metadata.getTableHandle(SESSION, NAME),
                    new ConnectorTableMetadata.Column("event_time", PangrovaType.TIME), Map.of(), DEFAULT);
        }
        try (var catalog = catalogs.get()) {
            var table = catalog.loadTable(TABLE);
            var metadata = new IcebergMetadata(catalog, "metadata");
            var output = metadata.beginInsert(SESSION, metadata.getTableHandle(SESSION, NAME));
            try (var sink = new IcebergPageSinkProvider(catalog).createPageSink(null, SESSION, output);
                    var allocator = new RootAllocator()) {
                sink.appendPage(new Page(List.of("id", "event_time"), List.of(
                        TypedRow.builder().putLong("id", 2L).putRaw("event_time", ROW_TIME).build(),
                        TypedRow.builder().putLong("id", 3L).putRaw("event_time", null).build())));
                try (var batch = arrowBatch(allocator)) {
                    ((ColumnarPageSink) sink).appendColumnarBatch(batch);
                }
                assertThat(allocator.getAllocatedMemory()).isZero();
                sink.appendPage(new Page(List.of("id"), List.of(TypedRow.builder().putLong("id", 5L).build())));
                commit(table, sink.finishWithMetadata());
            }
        }
        try (var catalog = catalogs.get()) {
            var metadata = new IcebergMetadata(catalog, "metadata");
            var selection = metadata.bindRead(SESSION, metadata.getTableHandle(SESSION, NAME));
            var columns = metadata.getColumnHandles(SESSION, selection.handle());
            var manager = new IcebergSplitManager("metadata", catalog, new IcebergExpressionToSubstrait());
            var provider = new IcebergPageSourceProvider(catalog);
            var tx = ConnectorTransactionHandle.empty();
            var splits = manager.getSplits(tx, SESSION, selection.handle(), DynamicFilter.ALL, Constraint.EMPTY);
            var actual = new HashMap<Long, TypedRow>();
            try {
                while (!splits.isFinished()) {
                    for (var split : splits.getNextBatch(8)) {
                        var source = provider.createPageSource(tx, SESSION, split, selection.handle(),
                                List.of(columns.get("event_time"), columns.get("id")), DynamicFilter.ALL);
                        try {
                            assertThat(source.preferredFormat()).isEqualTo(PageOutputFormat.ROW);
                            assertThat(source.getNextNativePage()).isNull();
                            while (!source.isFinished()) {
                                var page = source.getNextPage();
                                if (page != null) {
                                    for (var row : page.rows()) {
                                        assertThat(actual.put(row.getLong("id"), row)).isNull();
                                    }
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
            assertThat(actual.keySet()).containsExactlyInAnyOrder(1L, 2L, 3L, 4L, 5L);
            assertThat(actual.get(1L).getTime("event_time")).isEqualTo(DEFAULT);
            assertThat(actual.get(2L).getTime("event_time")).isEqualTo(ROW_TIME);
            assertThat(actual.get(3L).getTime("event_time")).isNull();
            assertThat(actual.get(4L).getTime("event_time")).isEqualTo(ARROW_TIME);
            assertThat(actual.get(5L).getTime("event_time")).isEqualTo(DEFAULT);
            assertThat(actual.get(1L).get("event_time")).isInstanceOf(ColumnValue.TimeValue.class);
        }
    }

    private static ColumnarBatch arrowBatch(RootAllocator allocator) throws Exception {
        var bytes = new ByteArrayOutputStream();
        try (var ids = new BigIntVector("id", allocator);
                var times = new TimeMicroVector("event_time", allocator);
                var root = VectorSchemaRoot.of(ids, times);
                var writer = new ArrowStreamWriter(root, null, bytes)) {
            ids.allocateNew(1);
            times.allocateNew(1);
            ids.setSafe(0, 4L);
            times.setSafe(0, ARROW_TIME.toNanoOfDay() / 1_000);
            root.setRowCount(1);
            writer.start();
            writer.writeBatch();
            writer.end();
        }
        return ColumnarBatch.open(ByteBuffer.wrap(bytes.toByteArray()), allocator, 1, 2);
    }

    private static void commit(Table table, byte[] metadata) throws Exception {
        var files = new ObjectMapper().readTree(metadata);
        assertThat(files.isArray()).isTrue();
        var append = table.newAppend();
        for (var file : files) append.appendFile((DataFile) ContentFileParser.fromJson(file, table.spec()));
        append.commit();
        table.refresh();
    }
}
