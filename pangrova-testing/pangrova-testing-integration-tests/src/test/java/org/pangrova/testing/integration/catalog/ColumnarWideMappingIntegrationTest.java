package org.pangrova.testing.integration.catalog;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.types.Types;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.batch.arrow.ColumnarBatch;
import org.pangrova.connector.api.data.ColumnarPageSink;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;
import org.pangrova.connector.iceberg.write.IcebergPageSinkProvider;
import org.pangrova.connector.paimon.handle.PaimonTableHandleFactory;
import org.pangrova.connector.paimon.write.PaimonPageSinkProvider;
import org.pangrova.connector.paimon.write.PaimonSdkWriteFragment;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.postgresql.ds.PGSimpleDataSource;

import javax.sql.DataSource;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual caller-owned wide Arrow batches written and read back through both official SDKs. */
class ColumnarWideMappingIntegrationTest {
    private static final int WIDTH = 128;
    private static final int MISSING = 64;
    private static final int DUPLICATE = 17;
    private static final TableIdentifier ICEBERG = TableIdentifier.of("db", "items");
    private static final Identifier PAIMON = Identifier.create("db", "items");
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override
        public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return Optional.empty();
        }

        @Override
        public String getUser() { return "fixture"; }

        @Override
        public Optional<String> getCatalog() { return Optional.of("wide"); }

        @Override
        public Optional<String> getSchema() { return Optional.of("db"); }

        @Override
        public Map<String, String> getProperties() { return Map.of(); }
    };

    @TempDir Path directory;

    @Test
    @Timeout(180)
    void icebergWritesWideReorderedArrowWithOriginalMissingAndFirstDuplicateSemantics() throws Exception {
        verifyIceberg(MigratedPostgres.create(), directory);
    }

    @Test
    @Timeout(180)
    void paimonWritesWideReorderedArrowWithOriginalMissingAndFirstDuplicateSemantics() throws Exception {
        verifyPaimon(MigratedPostgres.create(), directory);
    }

    static void verifyIceberg(DataSource db, Path directory) throws Exception {
        var fields = new ArrayList<Types.NestedField>();
        fields.add(Types.NestedField.required(1, "id", Types.LongType.get()));
        for (int index = 0; index < WIDTH; index++) {
            fields.add(Types.NestedField.optional(index + 2, name(index), Types.LongType.get()));
        }
        var schema = new org.apache.iceberg.Schema(fields);
        long snapshot;
        try (var catalog = iceberg(db, directory.resolve("iceberg"))) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(ICEBERG, schema, PartitionSpec.unpartitioned());
            var output = IcebergTableHandleFactory.outputFromTable("db", "items", table, schema);
            byte[] fragment;
            try (var sink = new IcebergPageSinkProvider(catalog)
                    .createPageSink(ConnectorTransactionHandle.empty(), SESSION, output);
                    var allocator = new RootAllocator()) {
                writeWide((ColumnarPageSink) sink, allocator);
                fragment = sink.finishWithMetadata();
            }
            var append = table.newAppend();
            var files = new ObjectMapper().readTree(fragment);
            for (var file : files) {
                append.appendFile((DataFile) ContentFileParser.fromJson(file, table.specs()));
            }
            append.commit();
            snapshot = table.currentSnapshot().snapshotId();
        }
        try (var catalog = iceberg(db, directory.resolve("iceberg"))) {
            var table = catalog.loadTable(ICEBERG);
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshot);
            try (var rows = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
                int count = 0;
                for (var row : rows) {
                    long id = (Long) row.getField("id");
                    for (int index = 0; index < WIDTH; index++) {
                        assertThat(row.getField(name(index))).isEqualTo(expected(id, index));
                    }
                    count++;
                }
                assertThat(count).isEqualTo(2);
            }
        }
    }

    static void verifyPaimon(DataSource db, Path directory) throws Exception {
        var schema = org.apache.paimon.schema.Schema.newBuilder().column("id", DataTypes.BIGINT().notNull());
        for (int index = 0; index < WIDTH; index++) {
            schema.column(name(index), DataTypes.BIGINT());
        }
        long snapshot;
        try (var catalog = paimon(db, directory.resolve("paimon"))) {
            catalog.createDatabase("db", false);
            catalog.createTable(PAIMON, schema.option("bucket", "-1").option("file.format", "parquet").build(), false);
            var table = (FileStoreTable) catalog.getTable(PAIMON);
            var output = PaimonTableHandleFactory.outputFromTable("db", "items", table, "INSERT");
            byte[] fragment;
            try (var sink = new PaimonPageSinkProvider(catalog, directory.resolve("spill").toString())
                    .createPageSink(ConnectorTransactionHandle.empty(), SESSION, output);
                    var allocator = new RootAllocator()) {
                writeWide((ColumnarPageSink) sink, allocator);
                fragment = sink.finishWithMetadata();
            }
            var decoded = PaimonSdkWriteFragment.decode(fragment, output);
            try (var commit = table.newBatchWriteBuilder().newCommit()) {
                commit.commit(decoded.messages());
            }
            snapshot = table.snapshotManager().latestSnapshot().id();
        }
        try (var catalog = paimon(db, directory.resolve("paimon"))) {
            var table = (FileStoreTable) catalog.getTable(PAIMON);
            assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(snapshot);
            var read = table.copy(Map.of("scan.snapshot-id", Long.toString(snapshot))).newReadBuilder();
            try (var rows = read.newRead().createReader(read.newScan().plan()).toCloseableIterator()) {
                int count = 0;
                while (rows.hasNext()) {
                    var row = rows.next();
                    long id = row.getLong(0);
                    for (int index = 0; index < WIDTH; index++) {
                        if (index == MISSING) assertThat(row.isNullAt(index + 1)).isTrue();
                        else assertThat(row.getLong(index + 1)).isEqualTo(expected(id, index));
                    }
                    count++;
                }
                assertThat(count).isEqualTo(2);
            }
        }
    }

    private static Long expected(long id, int index) {
        return index == MISSING ? null : id * 10_000L + index;
    }

    private static String name(int index) { return "column_" + index; }

    private static void writeWide(ColumnarPageSink sink, RootAllocator allocator) throws Exception {
        try (var physical = arrowBatch(allocator)) {
            List<String> names = new ArrayList<>(physical.columns());
            int duplicate = names.size() - 1;
            names.set(duplicate, name(DUPLICATE));
            int[] ordinals = java.util.stream.IntStream.range(0, names.size()).toArray();
            int[] absent = new int[names.size()];
            Arrays.fill(absent, -1);
            try (var view = physical.project(names, ordinals, absent)) {
                assertThat(view.columns().stream().filter(name(DUPLICATE)::equals)).hasSize(2);
                assertThat(view.columns()).doesNotContain(name(MISSING));
                sink.appendColumnarBatch(view);
            }
            assertThat(physical.value(0, duplicate)).isEqualTo(-999L);
        }
        assertThat(allocator.getAllocatedMemory()).isZero();
    }

    private static ColumnarBatch arrowBatch(BufferAllocator allocator) throws Exception {
        var fields = new ArrayList<Field>();
        var sources = new ArrayList<Integer>();
        for (int index = WIDTH - 1; index >= 0; index--) {
            if (index == MISSING) continue;
            fields.add(field(name(index)));
            sources.add(index);
        }
        fields.add(field("id"));
        sources.add(-1);
        fields.add(field("second_alias"));
        sources.add(-2);
        byte[] bytes;
        try (var root = VectorSchemaRoot.create(new org.apache.arrow.vector.types.pojo.Schema(fields), allocator);
                var output = new ByteArrayOutputStream()) {
            root.allocateNew();
            for (int column = 0; column < sources.size(); column++) {
                var vector = (BigIntVector) root.getFieldVectors().get(column);
                int source = sources.get(column);
                for (int row = 0; row < 2; row++) {
                    long id = row + 1;
                    vector.setSafe(row, source == -1 ? id : source == -2 ? -999L : expected(id, source));
                }
            }
            root.setRowCount(2);
            try (var writer = new ArrowStreamWriter(root, null, output)) {
                writer.start();
                writer.writeBatch();
                writer.end();
            }
            bytes = output.toByteArray();
        }
        return ColumnarBatch.open(ByteBuffer.wrap(bytes), allocator, 2, fields.size());
    }

    private static Field field(String name) {
        return new Field(name, FieldType.nullable(new ArrowType.Int(64, true)), List.of());
    }

    private static JdbcCatalog iceberg(DataSource db, Path warehouse) throws Exception {
        var conf = new Configuration();
        conf.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
        conf.setBoolean("fs.file.impl.disable.cache", true);
        try (var c = db.getConnection()) {
            return (JdbcCatalog) CatalogUtil.buildIcebergCatalog("wide", Map.of("type", "jdbc",
                    "uri", c.getMetaData().getURL(), "warehouse", warehouse.toUri().toString(),
                    "jdbc.user", c.getMetaData().getUserName(), "jdbc.password", password(db),
                    "jdbc.schema-version", "V1"), conf);
        }
    }

    private static Catalog paimon(DataSource db, Path warehouse) throws Exception {
        var options = new Options();
        options.setString("warehouse", warehouse.toUri().toString());
        options.setString("metastore", "jdbc");
        try (var c = db.getConnection()) {
            options.setString("uri", c.getMetaData().getURL());
            options.setString("jdbc.user", c.getMetaData().getUserName());
        }
        options.setString("jdbc.password", password(db));
        return CatalogFactory.createCatalog(CatalogContext.create(options));
    }

    private static String password(DataSource db) {
        return db instanceof PGSimpleDataSource pg && pg.getPassword() != null ? pg.getPassword() : "";
    }
}
