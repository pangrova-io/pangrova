package org.pangrova.testing.integration.catalog;

import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.IcebergConnectorFactory;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.postgresql.ds.PGSimpleDataSource;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/** Official ordinary scoped JDBC and object SDK COMPACT; no retained-publication or Native admission. */
@Isolated
class IcebergOrdinarySdkCompactionWireTest {
    private static final TableIdentifier TABLE = TableIdentifier.of("db", "ordinary");
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override
        public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return Optional.empty();
        }

        @Override
        public String getUser() { return "fixture"; }

        @Override
        public Optional<String> getCatalog() { return Optional.of("lake"); }

        @Override
        public Optional<String> getSchema() { return Optional.of("db"); }

        @Override
        public Map<String, String> getProperties() { return Map.of(); }
    };

    @TempDir Path directory;

    @Test
    @Timeout(180)
    void ordinaryS3CompactionPreservesHistoricalRowsAcrossIndependentCatalogReopen() throws Exception {
        exerciseS3(MigratedPostgres.create(), directory);
    }

    @Test
    @Timeout(180)
    void ordinaryOssV1CompactionPreservesHistoricalRowsAcrossIndependentCatalogReopen() throws Exception {
        exerciseOss(MigratedPostgres.create(), directory);
    }

    static void exerciseS3(DataSource db, Path directory) throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", fixture -> {
            fixture.wire().allowOrdinaryCurrentReads("warehouse/db/ordinary/");
            exercise(config(db, fixture.wire().endpoint(), "s3", "us-west-1"));
            assertThat(fixture.wire().requests().stream().filter(request ->
                    request.path().contains("/warehouse/db/ordinary/data/")))
                    .isNotEmpty().allSatisfy(request ->
                            assertThat(request.authorization()).startsWith("AWS4-HMAC-SHA256 "));
        });
    }

    static void exerciseOss(DataSource db, Path directory) throws Exception {
        IcebergOrdinaryOssV1WireFixture.exercise(directory, "/fixture-bucket/warehouse/db/ordinary/", fixture -> {
            exercise(config(db, fixture.endpoint(), "oss", "cn-hangzhou"));
            assertThat(fixture.requests()).isNotEmpty().allSatisfy(request ->
                    assertThat(request.authorization()).startsWith("OSS4-HMAC-SHA256"));
            assertThat(fixture.requests()).anyMatch(request ->
                    "HEAD".equals(request.method()) && "objectMeta".equals(request.query()));
            assertThat(fixture.requests().stream()
                    .filter(request -> request.path().contains("/warehouse/db/ordinary/data/")))
                    .extracting(IcebergOrdinaryOssV1WireFixture.Request::method).contains("PUT", "GET");
        });
    }

    private static void exercise(Map<String, String> properties) throws Exception {
        long original;
        long compacted;
        List<String> originalFiles;
        var connector = new IcebergConnectorFactory().create("lake", properties, Optional::empty);
        try {
            var metadata = (IcebergMetadata) connector.getMetadata(SESSION);
            metadata.createSchema(SESSION, "db", Map.of());
            var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                    Types.NestedField.required(2, "region", Types.StringType.get()));
            var table = metadata.catalog().createTable(TABLE, schema,
                    PartitionSpec.builderFor(schema).identity("region").build(),
                    Map.of(TableProperties.FORMAT_VERSION, "2",
                            TableProperties.WRITE_TARGET_FILE_SIZE_BYTES, "1048576"));
            // The official BinPack planner requires five small files per ordinary group.
            for (long i = 1; i <= 10; i++) append(table, i);
            original = table.currentSnapshot().snapshotId();
            originalFiles = dataFiles(table, original);
            assertThat(originalFiles).hasSize(10);
            assertThat(rows(table, original)).containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L);

            var handle = metadata.getTableHandle(SESSION, new org.pangrova.connector.api.metadata.table.SchemaTableName(
                    TABLE.namespace().toString(), TABLE.name()));
            assertThat(metadata.supportsQualifiedWorkerCompaction(SESSION, handle)).isFalse();
            assertThat(metadata.requiresQualifiedWorkerCompaction(SESSION, handle)).isFalse();
            var result = metadata.executeProcedure(SESSION, "compact", Map.of("arg0", TABLE.toString()));
            assertThat(result).singleElement().satisfies(row -> {
                assertThat(row.getString("result")).isEqualTo("compact succeeded");
                assertThat(row.getLong("files_compacted")).isEqualTo(10L);
                assertThat(row.getLong("files_produced")).isEqualTo(2L);
            });
            table.refresh();
            compacted = table.currentSnapshot().snapshotId();
            assertThat(table.currentSnapshot().parentId()).isEqualTo(original);
            assertThat(dataFiles(table, compacted)).hasSize(2).doesNotContainAnyElementsOf(originalFiles);
            assertThat(rows(table, compacted)).containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L);
        } finally {
            connector.shutdown();
        }

        var reopened = new IcebergConnectorFactory().create("lake", properties, Optional::empty);
        try {
            var table = ((IcebergMetadata) reopened.getMetadata(SESSION)).catalog().loadTable(TABLE);
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(compacted);
            assertThat(dataFiles(table, original)).isEqualTo(originalFiles);
            assertThat(rows(table, original)).containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L);
            assertThat(rows(table, compacted)).containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L);
        } finally {
            reopened.shutdown();
        }
    }

    private static Map<String, String> config(DataSource db, String endpoint, String scheme, String region)
            throws Exception {
        String prefix = "native.storage." + scheme + ".";
        var properties = new HashMap<>(Map.ofEntries(
                Map.entry("type", "jdbc"), Map.entry("warehouse", scheme + "://fixture-bucket/warehouse"),
                Map.entry(prefix + "endpoint", endpoint),
                Map.entry(prefix + "region", region),
                Map.entry(prefix + "path-style-access", "true"),
                Map.entry(prefix + "tls-enabled", "true"),
                Map.entry(prefix + "access-key", "fixture"),
                Map.entry(prefix + "secret-key", "fixture")));
        try (var connection = db.getConnection()) {
            properties.put("uri", connection.getMetaData().getURL().split("\\?", 2)[0]);
            properties.put("jdbc.user", connection.getMetaData().getUserName());
            properties.put("jdbc.schema-version", "V1");
            properties.put("jdbc.currentSchema", connection.getSchema());
            if (db instanceof PGSimpleDataSource pg && pg.getPassword() != null) {
                properties.put("jdbc.password", pg.getPassword());
            }
        }
        return properties;
    }

    private static void append(Table table, long id) throws Exception {
        var row = GenericRecord.create(table.schema());
        row.setField("id", id);
        row.setField("region", id % 2 == 0 ? "east" : "west");
        var partition = new PartitionKey(table.spec(), table.schema());
        partition.partition(row);
        var writer = Parquet.writeData(table.io().newOutputFile(table.location() + "/data/input-" + id + ".parquet"))
                .schema(table.schema()).withSpec(table.spec()).withPartition(partition)
                .createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private static List<String> dataFiles(Table table, long snapshot) throws Exception {
        var files = new ArrayList<String>();
        try (var plan = table.newScan().useSnapshot(snapshot).planFiles()) {
            for (var task : plan) files.add(task.file().path().toString());
        }
        return files.stream().sorted().toList();
    }

    private static List<Long> rows(Table table, long snapshot) throws Exception {
        var values = new ArrayList<Long>();
        try (var rows = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            for (var row : rows) values.add((Long) row.getField("id"));
        }
        return values.stream().sorted().toList();
    }
}
